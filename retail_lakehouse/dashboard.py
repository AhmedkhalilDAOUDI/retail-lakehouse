"""Render a local analytics snapshot exclusively from published Gold tables."""
import argparse
import csv
import json
import tempfile
from decimal import Decimal
from pathlib import Path

from .generate import parse_day

TABLES = {
    "stores": ("daily_store_sales", ("sale_date", "store_id", "city")),
    "products": ("daily_product_sales", ("sale_date", "product_id", "product_name")),
}
METRICS = ("transaction_count", "units_sold", "revenue_mad")
ASSETS = Path(__file__).resolve().parent.parent / "dashboard"


def normalize(rows, day, dimensions, summary, count_key):
    result = []
    seen = set()
    for row in rows:
        if str(row["sale_date"]) != day or any(not row[key] for key in dimensions):
            raise ValueError("Incorrect date or missing dimension in Gold.")
        key = tuple(str(row[key]) for key in dimensions)
        if key in seen:
            raise ValueError("Duplicate Gold group.")
        seen.add(key)
        transactions, units = (row[field] for field in METRICS[:2])
        revenue = Decimal(str(row["revenue_mad"]))
        if (not isinstance(transactions, int) or not isinstance(units, int)
                or transactions < 1 or units < transactions
                or not revenue.is_finite() or revenue < 0
                or revenue != revenue.quantize(Decimal("0.01"))):
            raise ValueError("Invalid Gold metrics.")
        result.append(dict(zip(dimensions, key), transaction_count=transactions,
                           units_sold=units, revenue_mad=format(revenue, ".2f")))
    totals = (sum(row["transaction_count"] for row in result),
              sum(row["units_sold"] for row in result),
              sum((Decimal(row["revenue_mad"]) for row in result), Decimal("0")))
    expected = (summary["transactions"], summary["units_sold"],
                Decimal(summary["revenue_mad"]))
    if totals != expected or len(result) != summary[count_key]:
        raise ValueError("Dashboard blocked: Gold metrics do not reconcile.")
    return sorted(result, key=lambda row: tuple(row[field] for field in dimensions))


def read_gold(spark, root):
    data = {key: [] for key in TABLES}
    batches = sorted(Path(root).glob("date=*"))
    if not batches:
        raise ValueError("No Gold batches. Run the Gold job first.")
    for batch in batches:
        day = parse_day(batch.name.removeprefix("date="))
        summary = json.loads((batch / "summary.json").read_text())
        if summary["batch_date"] != day:
            raise ValueError("Gold date and summary differ.")
        for key, (table, dimensions) in TABLES.items():
            path = batch / table
            if not (path / "_SUCCESS").is_file() or not list(path.glob("part-*.parquet")):
                raise ValueError(f"Incomplete Gold table: {path}")
            rows = spark.read.parquet(str(path)).select(*(dimensions + METRICS)).collect()
            data[key].extend(normalize(rows, day, dimensions, summary,
                                       "store_groups" if key == "stores" else "product_groups"))
    return data


def read_delta(spark, root):
    """Read only the published versions, never partially committed table heads."""
    from .delta_publish import TABLE_PATHS, load_publication
    root = Path(root).resolve()
    state = load_publication(root)
    if not state["batches"]:
        raise ValueError("No Delta publications. Run the Delta job first.")
    data = {key: [] for key in TABLES}
    for key, (_, dimensions) in TABLES.items():
        rows = (spark.read.format("delta").option("versionAsOf", state["versions"][key])
                .load(str(root / TABLE_PATHS[key])).select("batch_date", *(dimensions + METRICS)).collect())
        by_day = {day: [] for day in state["batches"]}
        for row in rows:
            if row.batch_date not in by_day:
                raise ValueError("Unpublished date in Delta snapshot.")
            by_day[row.batch_date].append(row)
        for day, summary in sorted(state["batches"].items()):
            data[key].extend(normalize(by_day[day], day, dimensions, summary,
                                       "store_groups" if key == "stores" else "product_groups"))
    return data


def render(data, output, source="Parquet"):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    html = (ASSETS / "index.html").read_text()
    chart = (ASSETS / "vendor/chart.umd.min.js").read_text()
    # Escaping HTML-significant characters prevents data from closing the script tag.
    payload = json.dumps(data, ensure_ascii=True).replace("<", "\\u003c")
    content = html.replace("/* __CHART_JS__ */", chart.replace("</script", "<\\/script"))
    content = content.replace("/* __GOLD_DATA__ */", payload)
    content = content.replace("__GOLD_SOURCE__", "Delta Lake" if source == "Delta Lake" else "Parquet")
    with tempfile.TemporaryDirectory(dir=output) as temporary:
        stage = Path(temporary)
        (stage / "index.html").write_text(content, encoding="utf-8")
        for key, (_, dimensions) in TABLES.items():
            with (stage / f"{key}.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=dimensions + METRICS)
                writer.writeheader()
                writer.writerows(data[key])
        for file in stage.iterdir():
            file.replace(output / file.name)
    return output / "index.html"


def main():
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold", type=Path, default=Path("data/gold"))
    parser.add_argument("--delta", type=Path, help="Read published Delta versions instead of Parquet.")
    parser.add_argument("--output", type=Path, default=Path("data/dashboard"))
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Retail Gold Dashboard").config(
        "spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        data = read_delta(spark, args.delta) if args.delta else read_gold(spark, args.gold)
        path = render(data, args.output, source="Delta Lake" if args.delta else "Parquet")
        print(f"Dashboard: {path.resolve()} ({len(data['stores'])} store/day and "
              f"{len(data['products'])} product/day groups)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
