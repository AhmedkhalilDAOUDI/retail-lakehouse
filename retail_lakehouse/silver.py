"""Clean a verified Bronze batch using PySpark; publish typed Silver data."""
import argparse
import hashlib
import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .generate import FIELDS, STORES, parse_day
from .ingest import BatchConflict, files_in, hash_file

SCHEMA = StructType([StructField(name, StringType(), True) for name in FIELDS])
POLICY_VERSION = 1


def verified_input(bronze_root, day):
    source = Path(bronze_root) / f"date={day}"
    manifest_bytes = (source / "manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    files = files_in(source)
    if manifest["batch_date"] != day or [hash_file(f) for f in files] != manifest["files"]:
        raise BatchConflict("Bronze does not match its source manifest.")
    return files, hashlib.sha256(manifest_bytes).hexdigest()


def clean(spark, files, day):
    raw = (spark.read.schema(SCHEMA).option("header", True)
           .option("enforceSchema", False).option("mode", "FAILFAST")
           .csv([str(f) for f in files])).cache()
    # Count exact repeated rows separately; one record remains for validation.
    distinct = raw.dropDuplicates(list(FIELDS)).withColumn("_key", F.trim("transaction_id")).cache()
    conflicts = (distinct.where(F.col("_key").isNotNull() & (F.col("_key") != ""))
                 .groupBy("_key").count().where(F.col("count") > 1)
                 .select("_key").withColumn("_conflict", F.lit(True)))
    typed = (distinct.join(conflicts, "_key", "left")
             .withColumn("_date", F.expr("try_cast(sale_date as date)"))
             .withColumn("_quantity", F.expr("try_cast(quantity as int)"))
             .withColumn("_price", F.expr("try_cast(unit_price_mad as decimal(12,2))")))
    store_map = F.create_map(*[F.lit(x) for pair in STORES.items() for x in pair])
    def invalid(c):
        return F.col(c).isNull() | (F.trim(c) == "")
    reasons = F.concat_ws("|",
        F.when(invalid("transaction_id"), "missing_transaction_id"),
        F.when(F.coalesce(F.col("_conflict"), F.lit(False)), "conflicting_transaction_id"),
        F.when(F.col("_date").isNull() | (F.col("sale_date") != day) |
               (F.col("_date") != F.lit(day).cast("date")), "invalid_sale_date"),
        F.when(invalid("store_id") | store_map[F.trim("store_id")].isNull() |
               invalid("city") | (store_map[F.trim("store_id")] != F.trim("city")), "invalid_store_city"),
        F.when(invalid("product_id") | invalid("product_name"), "missing_product"),
        F.when(F.col("_quantity").isNull() | (F.col("_quantity") <= 0) |
               ~F.coalesce(F.col("quantity").rlike(r"^[0-9]+$"), F.lit(False)), "invalid_quantity"),
        F.when(F.col("_price").isNull() | (F.col("_price") < 0) |
               ~F.coalesce(F.col("unit_price_mad").rlike(r"^[0-9]+(\.[0-9]{1,2})?$"), F.lit(False)),
               "invalid_price"))
    classified = typed.withColumn("rejection_reason", reasons).cache()
    accepted = classified.where(F.col("rejection_reason") == "").select(
        F.col("_key").alias("transaction_id"), F.col("_date").alias("sale_date"),
        F.trim("store_id").alias("store_id"), F.trim("city").alias("city"),
        F.trim("product_id").alias("product_id"), F.trim("product_name").alias("product_name"),
        F.col("_quantity").alias("quantity"), F.col("_price").alias("unit_price_mad"))
    rejected = classified.where(F.col("rejection_reason") != "").select(*FIELDS, "rejection_reason")
    count_in = raw.count()
    duplicate_count = count_in - distinct.count()
    accepted_count, rejected_count = accepted.count(), rejected.count()
    if count_in != duplicate_count + accepted_count + rejected_count:
        raise RuntimeError("Input-to-output reconciliation failed.")
    metrics = dict(input_rows=count_in, duplicates_removed=duplicate_count,
                   accepted_rows=accepted_count, quarantined_rows=rejected_count)
    return accepted, rejected, metrics, (raw, distinct, classified)


def run(spark, bronze_root, silver_root, day):
    day = parse_day(day)
    files, fingerprint = verified_input(bronze_root, day)
    destination = Path(silver_root) / f"date={day}"
    if destination.resolve() == files[0].parent.resolve():
        raise ValueError("Bronze and Silver must be separate.")
    provenance = dict(batch_date=day, bronze_manifest_sha256=fingerprint, policy_version=POLICY_VERSION)
    if destination.exists():
        summary = json.loads((destination / "summary.json").read_text())
        if not all(summary.get(k) == v for k, v in provenance.items()):
            raise BatchConflict("Existing Silver batch uses different inputs or policy; no overwrite.")
        if not (destination / "sales" / "_SUCCESS").exists() or not (destination / "quarantine" / "_SUCCESS").exists():
            raise BatchConflict("Existing Silver batch is incomplete; no overwrite.")
        return "unchanged", summary
    destination.parent.mkdir(parents=True, exist_ok=True)
    accepted, rejected, metrics, cache = clean(spark, files, day)
    try:
        with tempfile.TemporaryDirectory(prefix=".silver-", dir=destination.parent) as temporary:
            stage = Path(temporary) / "batch"
            stage.mkdir()
            accepted.write.mode("errorifexists").parquet(str(stage / "sales"))
            rejected.write.mode("errorifexists").parquet(str(stage / "quarantine"))
            summary = dict(**provenance, **metrics)
            # Check source bytes again after Spark has finished reading them.
            if verified_input(bronze_root, day)[1] != fingerprint:
                raise BatchConflict("Bronze changed while processing; Silver not published.")
            (stage / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            if destination.exists():
                raise BatchConflict("Another process already published Silver; retry.")
            stage.rename(destination)
    finally:
        for frame in cache:
            frame.unpersist()
    return "processed", summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bronze", type=Path, default=Path("data/bronze"))
    p.add_argument("--silver", type=Path, default=Path("data/silver"))
    p.add_argument("--date", required=True)
    args = p.parse_args()
    spark = (SparkSession.builder.appName("Retail Silver")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        status, summary = run(spark, args.bronze, args.silver, args.date)
        print(f"Silver {status}: {json.dumps(summary, sort_keys=True)}")
    finally:
        spark.stop()
