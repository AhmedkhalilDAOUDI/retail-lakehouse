"""Publish validated local batches into versioned Delta Lake tables."""
import argparse
import fcntl
import json
import os
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from .generate import parse_day
from .gold import PRODUCT_SQL, STORE_SQL, totals, verified_input
from .ingest import BatchConflict
from .dashboard import TABLES, normalize

TABLE_PATHS = {
    "sales": "silver/sales",
    "quarantine": "silver/quarantine",
    "stores": "gold/daily_store_sales",
    "products": "gold/daily_product_sales",
}


def load_publication(root):
    path = Path(root) / "publication.json"
    if not path.exists():
        return {"batches": {}, "versions": {}}
    return json.loads(path.read_text())


def same_rows(left, right):
    """Compare multisets with the same named columns, including duplicates."""
    if set(left.columns) != set(right.columns):
        return False
    a, b = left.select(*right.columns), right
    return not a.exceptAll(b).limit(1).count() and not b.exceptAll(a).limit(1).count()


def version(spark, table):
    # Paths are escaped for the Spark SQL identifier.
    ident = str(table.resolve()).replace("`", "``")
    return int(spark.sql(f"DESCRIBE HISTORY delta.`{ident}` LIMIT 1").first().version)


def write_batch(spark, table, frame, day, prior_days):
    expected = frame.withColumn("batch_date", F.lit(day))
    if (table / "_delta_log").is_dir():
        current = spark.read.format("delta").load(str(table))
        prior = current.where(F.col("batch_date") != day)
        # Fail closed if an earlier unfinished publication or external write exists.
        if prior.where(~F.col("batch_date").isin(list(prior_days)) |
                       F.col("batch_date").isNull()).limit(1).count():
            raise BatchConflict(f"Unpublished batch exists in {table}; finish it first.")
        existing = current.where(F.col("batch_date") == day)
        if same_rows(existing, expected):
            return version(spark, table)
        if existing.limit(1).count():
            raise BatchConflict(f"Conflicting Delta records for {day} in {table}.")
        expected.write.format("delta").mode("append").save(str(table))
    else:
        if table.exists():
            raise BatchConflict(f"Non-Delta path already exists: {table}")
        expected.write.format("delta").mode("errorifexists").partitionBy("batch_date").save(str(table))
    return version(spark, table)


def publish(spark, silver_root, gold_root, delta_root, day):
    day = parse_day(day)
    root = Path(delta_root).resolve()
    for source_root in (Path(silver_root).resolve(), Path(gold_root).resolve()):
        if root == source_root or root in source_root.parents or source_root in root.parents:
            raise ValueError("Delta output must be separate from source tables.")
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".publish.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _publish(spark, silver_root, gold_root, root, day)


def _publish(spark, silver_root, gold_root, root, day):
    source, silver_summary, fingerprint = verified_input(silver_root, day)
    original = Path(gold_root) / f"date={day}"
    summary = json.loads((original / "summary.json").read_text())
    if summary["batch_date"] != day or summary["silver_sha256"] != fingerprint:
        raise BatchConflict("Gold provenance does not match the Silver input.")
    state = load_publication(root)
    prior_days = set(state["batches"])
    if day in prior_days:
        if state["batches"][day] != summary:
            raise BatchConflict("Published batch differs from its original source.")
        # Never claim success if a version was removed or made unreadable.
        for key, path in TABLE_PATHS.items():
            spark.read.format("delta").option("versionAsOf", state["versions"][key]).load(
                str(root / path)).schema
        return "unchanged", state

    quarantine_path = source.parent / "quarantine"
    if not (quarantine_path / "_SUCCESS").is_file():
        raise BatchConflict("Incomplete Silver quarantine.")
    sales = spark.read.parquet(str(source)).cache()
    quarantine = spark.read.parquet(str(quarantine_path)).cache()
    try:
        baseline = totals(sales)
        if (baseline[0] != silver_summary["accepted_rows"]
                or quarantine.count() != silver_summary["quarantined_rows"]
                or sales.select("transaction_id").distinct().count() != baseline[0]
                or sales.where(F.col("sale_date").isNull() |
                               (F.col("sale_date") != F.lit(day).cast("date"))).limit(1).count()):
            raise BatchConflict("Silver does not reconcile before Delta publication.")
        expected = (summary["transactions"], summary["units_sold"], summary["revenue_mad"])
        if (baseline[0], baseline[1], format(baseline[2], ".2f")) != expected:
            raise BatchConflict("Gold totals do not match Silver.")
        versions = {
            "sales": write_batch(spark, root / TABLE_PATHS["sales"], sales, day, prior_days),
            "quarantine": write_batch(spark, root / TABLE_PATHS["quarantine"], quarantine, day, prior_days),
        }
        # Compute the business metrics directly from a consistent Silver Delta snapshot.
        delta_sales = (spark.read.format("delta").option("versionAsOf", versions["sales"])
                       .load(str(root / TABLE_PATHS["sales"]))
                       .where(F.col("batch_date") == day).drop("batch_date"))
        delta_sales.createOrReplaceTempView("silver_sales")
        for key, sql in (("stores", STORE_SQL), ("products", PRODUCT_SQL)):
            table, dimensions = TABLES[key]
            original_table = original / table
            if not (original_table / "_SUCCESS").is_file():
                raise BatchConflict("Incomplete Gold reference table.")
            metrics = spark.sql(sql).cache()
            try:
                normalize(metrics.collect(), day, dimensions, summary,
                          "store_groups" if key == "stores" else "product_groups")
                if not same_rows(metrics, spark.read.parquet(str(original_table))):
                    raise BatchConflict(f"Delta SQL results differ from reference Gold {key}.")
                versions[key] = write_batch(spark, root / TABLE_PATHS[key], metrics, day, prior_days)
            finally:
                metrics.unpersist()
        if verified_input(silver_root, day)[2] != fingerprint:
            raise BatchConflict("Silver changed during publish.")
        # Single atomic local publication pointer fixes a consistent set of table versions.
        # Delta's individual table commits are ACID; this pointer is a local single-writer
        # coordination mechanism, not a multi-table Delta transaction.
        state["batches"][day] = summary
        state["versions"] = versions
        with tempfile.NamedTemporaryFile("w", dir=root, delete=False, encoding="utf-8") as handle:
            json.dump(state, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
            staged = Path(handle.name)
        staged.replace(root / "publication.json")
        return "published", state
    finally:
        sales.unpersist()
        quarantine.unpersist()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", required=True)
    p.add_argument("--silver", type=Path, default=Path("data/silver"))
    p.add_argument("--gold", type=Path, default=Path("data/gold"))
    p.add_argument("--delta", type=Path, default=Path("data/delta"))
    a = p.parse_args()
    spark = (SparkSession.builder.appName("Retail Delta Publication")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        status, state = publish(spark, a.silver, a.gold, a.delta, a.date)
        print(f"Delta {status}: {json.dumps(state['versions'], sort_keys=True)}; "
              f"published dates={sorted(state['batches'])}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
