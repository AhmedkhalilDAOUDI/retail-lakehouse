"""Build daily business metrics from validated Silver sales using Spark SQL."""
import argparse
import hashlib
import json
import tempfile
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from .generate import parse_day
from .ingest import BatchConflict, hash_file

POLICY_VERSION = 1

STORE_SQL = """
SELECT sale_date, store_id, city,
       COUNT(*) AS transaction_count,
       SUM(quantity) AS units_sold,
       SUM(quantity * unit_price_mad) AS revenue_mad
FROM silver_sales
GROUP BY sale_date, store_id, city
"""
PRODUCT_SQL = """
SELECT sale_date, product_id, product_name,
       COUNT(*) AS transaction_count,
       SUM(quantity) AS units_sold,
       SUM(quantity * unit_price_mad) AS revenue_mad
FROM silver_sales
GROUP BY sale_date, product_id, product_name
"""


def verified_input(silver_root, day):
    batch = Path(silver_root) / f"date={day}"
    summary = json.loads((batch / "summary.json").read_bytes())
    sales = batch / "sales"
    parts = sorted(sales.glob("part-*.parquet"))
    if summary["batch_date"] != day or not (sales / "_SUCCESS").exists() or not parts:
        raise BatchConflict("Incomplete or incorrect Silver partition.")
    fingerprint = hashlib.sha256(json.dumps(
        {"summary": summary, "parts": [hash_file(p) for p in parts]},
        sort_keys=True).encode()).hexdigest()
    return sales, summary, fingerprint


def totals(frame, aggregate=False):
    if aggregate:
        result = frame.agg(F.sum("transaction_count").alias("transactions"),
                           F.sum("units_sold").alias("units"),
                           F.sum("revenue_mad").alias("revenue")).first()
    else:
        result = frame.agg(F.count("*").alias("transactions"),
                           F.sum("quantity").alias("units"),
                           F.sum(F.col("quantity") * F.col("unit_price_mad")).alias("revenue")).first()
    return (result.transactions or 0, result.units or 0, result.revenue or Decimal("0.00"))


def run(spark, silver_root, gold_root, day):
    day = parse_day(day)
    source, silver_summary, fingerprint = verified_input(silver_root, day)
    destination = Path(gold_root) / f"date={day}"
    if destination.resolve() == source.parent.resolve():
        raise ValueError("Silver and Gold must be separate.")
    provenance = dict(batch_date=day, silver_sha256=fingerprint, policy_version=POLICY_VERSION)
    if destination.exists():
        summary = json.loads((destination / "summary.json").read_text())
        if not all(summary.get(k) == v for k, v in provenance.items()):
            raise BatchConflict("Gold uses different Silver input or policy; no overwrite.")
        if not all((destination / table / "_SUCCESS").exists()
                   for table in ("daily_store_sales", "daily_product_sales")):
            raise BatchConflict("Existing Gold batch incomplete.")
        return "unchanged", summary
    destination.parent.mkdir(parents=True, exist_ok=True)
    sales = spark.read.parquet(str(source)).cache()
    stores = products = None
    try:
        if (sales.schema["quantity"].dataType.simpleString() != "int"
                or sales.schema["unit_price_mad"].dataType.simpleString() != "decimal(12,2)"):
            raise ValueError("Unexpected Silver schema.")
        bad = sales.where(F.col("transaction_id").isNull() |
                          F.col("sale_date").isNull() |
                          (F.col("sale_date") != F.lit(day).cast("date")) |
                          F.col("quantity").isNull() | (F.col("quantity") <= 0) |
                          F.col("unit_price_mad").isNull() | (F.col("unit_price_mad") < 0))
        baseline = totals(sales)
        if (bad.limit(1).count() or baseline[0] != silver_summary["accepted_rows"]
                or sales.select("transaction_id").distinct().count() != baseline[0]):
            raise ValueError("Silver quality or count check failed.")
        sales.createOrReplaceTempView("silver_sales")
        stores = spark.sql(STORE_SQL).cache()
        products = spark.sql(PRODUCT_SQL).cache()
        if totals(stores, aggregate=True) != baseline or totals(products, aggregate=True) != baseline:
            raise RuntimeError("Gold totals failed reconciliation with Silver.")
        summary = dict(**provenance, transactions=baseline[0], units_sold=baseline[1],
                       revenue_mad=str(baseline[2].quantize(Decimal("0.01"))),
                       store_groups=stores.count(), product_groups=products.count())
        with tempfile.TemporaryDirectory(prefix=".gold-", dir=destination.parent) as temporary:
            stage = Path(temporary) / "batch"
            stage.mkdir()
            stores.write.mode("errorifexists").parquet(str(stage / "daily_store_sales"))
            products.write.mode("errorifexists").parquet(str(stage / "daily_product_sales"))
            if verified_input(silver_root, day)[2] != fingerprint:
                raise BatchConflict("Silver changed while aggregating; Gold not published.")
            (stage / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            if destination.exists():
                raise BatchConflict("Another process already published Gold; retry.")
            stage.rename(destination)
        return "processed", summary
    finally:
        for frame in (sales, stores, products):
            if frame is not None:
                frame.unpersist()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--silver", type=Path, default=Path("data/silver"))
    p.add_argument("--gold", type=Path, default=Path("data/gold"))
    p.add_argument("--date", required=True)
    args = p.parse_args()
    spark = (SparkSession.builder.appName("Retail Gold")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        status, summary = run(spark, args.silver, args.gold, args.date)
        print(f"Gold {status}: {json.dumps(summary, sort_keys=True)}")
    finally:
        spark.stop()
