"""Spark/Delta cloud batch: immutable daily tables and an atomic publication record.

The same code accepts file:// roots for isolated integration tests. In Azure,
Databricks resolves abfss:// paths through provisioned Unity Catalog locations.
One restricted job writes a given lake; the per-date tables are never overwritten.
"""
import hashlib
import json
from pathlib import PurePosixPath

from pyspark.sql import functions as F
from delta.tables import DeltaTable

from .cloud_ingest import storage_name
from .generate import STORES, parse_day
from .ingest import BatchConflict
from .silver import clean, POLICY_VERSION
from .gold import STORE_SQL, PRODUCT_SQL, totals
from .delta_publish import same_rows
from .dashboard import normalize, TABLES


def roots(account):
    account = storage_name(account)
    return {layer: f"abfss://{layer}@{account}.dfs.core.windows.net" for layer in ("bronze", "silver", "gold")}


def batch_path(root, table, day):
    return f"{root.rstrip('/')}/{table}/batch_date={parse_day(day)}"


def read_bytes(spark, path):
    rows = spark.read.format("binaryFile").load(path).select("content").collect()
    if len(rows) != 1:
        raise BatchConflict("Expected exactly one Bronze object.")
    return bytes(rows[0].content)


def verify_bronze(spark, root, day):
    base = f"{root.rstrip('/')}/date={day}"
    payload = read_bytes(spark, f"{base}/manifest.json")
    manifest = json.loads(payload)
    expected = {f"store-{store_id}.csv" for store_id in STORES}
    if (manifest.get("batch_date") != day or manifest.get("format") != "csv"
            or len(manifest.get("files", [])) != len(expected)
            or {f["name"] for f in manifest["files"]} != expected):
        raise BatchConflict("Invalid Bronze manifest.")
    names = {PurePosixPath(r.path).name for r in spark.read.format("binaryFile")
             .option("pathGlobFilter", "store-*.csv").load(base).select("path").collect()}
    if names != expected:
        raise BatchConflict("Unexpected or missing Bronze store files.")
    paths = []
    for record in manifest["files"]:
        path = f"{base}/{record['name']}"
        data = read_bytes(spark, path)
        if len(data) != record["bytes"] or hashlib.sha256(data).hexdigest() != record["sha256"]:
            raise BatchConflict("Bronze checksum mismatch.")
        paths.append(path)
    return paths, hashlib.sha256(payload).hexdigest()


def write_once(spark, path, frame):
    if DeltaTable.isDeltaTable(spark, path):
        stored = spark.read.format("delta").option("versionAsOf", 0).load(path)
        if not same_rows(stored, frame):
            raise BatchConflict(f"Conflicting immutable Delta partition: {path}")
        if int(DeltaTable.forPath(spark, path).history(1).first().version) != 0:
            raise BatchConflict("An immutable published table was modified.")
    else:
        frame.write.format("delta").mode("errorifexists").save(path)
    return spark.read.format("delta").option("versionAsOf", 0).load(path)


def run(spark, lake, day):
    day = parse_day(day)
    paths, fingerprint = verify_bronze(spark, lake["bronze"], day)
    accepted, rejected, metrics, cached = clean(spark, paths, day)
    frames = []
    try:
        sales = write_once(spark, batch_path(lake["silver"], "sales", day), accepted).cache()
        frames.append(sales)
        quarantine = write_once(spark, batch_path(lake["silver"], "quarantine", day), rejected)
        baseline = totals(sales)
        if (baseline[0] != metrics["accepted_rows"] or quarantine.count() != metrics["quarantined_rows"]
                or sales.select("transaction_id").distinct().count() != baseline[0]):
            raise BatchConflict("Silver counts or transaction uniqueness failed.")
        sales.createOrReplaceTempView("silver_sales")
        summary = dict(batch_date=day, bronze_manifest_sha256=fingerprint, policy_version=POLICY_VERSION,
                       **metrics, transactions=baseline[0], units_sold=baseline[1],
                       revenue_mad=format(baseline[2], ".2f"))
        data = {}
        for key, sql in (("stores", STORE_SQL), ("products", PRODUCT_SQL)):
            name, dims = TABLES[key]
            frame = spark.sql(sql).cache()
            frames.append(frame)
            stored = write_once(spark, batch_path(lake["gold"], name, day), frame)
            count_key = "store_groups" if key == "stores" else "product_groups"
            summary[count_key] = stored.count()
            if totals(stored, aggregate=True) != baseline:
                raise BatchConflict("Gold metric reconciliation failed.")
            data[key] = normalize(stored.collect(), day, dims, summary, count_key)
        if verify_bronze(spark, lake["bronze"], day)[1] != fingerprint:
            raise BatchConflict("Bronze changed before publication.")
        # A single immutable Delta record is the commit marker. Readers only
        # consume days with this marker and version zero of each immutable table.
        marker = spark.createDataFrame([(day, json.dumps(summary, sort_keys=True),
                                        json.dumps(data, sort_keys=True))],
                                       "batch_date string, summary_json string, dashboard_json string")
        write_once(spark, batch_path(lake["gold"], "publications", day), marker)
        return summary, data
    finally:
        for frame in (*cached, *frames):
            frame.unpersist()


def read_published(spark, lake, days):
    """Read only committed dates; verify Gold against each publication record."""
    if not days:
        raise ValueError("No published Gold dates.")
    result = {key: [] for key in TABLES}
    for day in sorted(set(days)):
        marker = batch_path(lake["gold"], "publications", day)
        rows = spark.read.format("delta").option("versionAsOf", 0).load(marker).collect()
        if len(rows) != 1 or rows[0].batch_date != day:
            raise BatchConflict("Invalid publication marker.")
        summary = json.loads(rows[0].summary_json)
        published = json.loads(rows[0].dashboard_json)
        for key, (table, dims) in TABLES.items():
            frame = spark.read.format("delta").option("versionAsOf", 0).load(batch_path(lake["gold"], table, day))
            data = normalize(frame.collect(), day, dims, summary,
                             "store_groups" if key == "stores" else "product_groups")
            if data != published[key]:
                raise BatchConflict("Published Gold data differs from marker.")
            result[key].extend(data)
    return result
