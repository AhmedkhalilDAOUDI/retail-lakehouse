"""Databricks Spark Python task (Delta runtime included)."""
import argparse
import hashlib
import json
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession
from retail_lakehouse.cloud_pipeline import roots, run, read_published, batch_path
from retail_lakehouse.dashboard import render
from retail_lakehouse.generate import parse_day


def put_text_once(fs, uri, body):
    try:
        if not fs.put(uri, body, False):
            raise RuntimeError("Dashboard write returned false")
    except Exception:
        # A retry may find an already-complete immutable object, never replace it.
        if fs.head(uri, len(body.encode('utf-8')) + 1) != body:
            raise
    if fs.head(uri, len(body.encode('utf-8')) + 1) != body:
        raise RuntimeError("Dashboard object verification failed")


def export_dashboard(spark, lake, fs=None):
    if fs is None:
        from pyspark.dbutils import DBUtils
        fs = DBUtils(spark).fs
    days = []
    for entry in fs.ls(lake['gold'] + '/publications'):
        name = entry.name.rstrip('/')
        if name.startswith('batch_date='):
            day = parse_day(name.split('=', 1)[1])
            # Incomplete marker writes are not published dates.
            from delta.tables import DeltaTable
            if DeltaTable.isDeltaTable(spark, batch_path(lake["gold"], "publications", day)):
                days.append(day)
    data = read_published(spark, lake, days)
    snapshot = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:20]
    remote = lake['gold'] + '/dashboard/' + snapshot
    with tempfile.TemporaryDirectory() as output:
        render(data, output, source='Delta Lake')
        fs.mkdirs(remote)
        for name in ('stores.csv', 'products.csv', 'index.html'):
            body = (Path(output) / name).read_text(encoding='utf-8')
            uri = remote + '/' + name
            put_text_once(fs, uri, body)
        marker = json.dumps({'dates': sorted(days), 'snapshot': snapshot}, sort_keys=True)
        put_text_once(fs, remote + '/publication.json', marker)
    return remote


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-account", required=True)
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Retail Azure Lakehouse").getOrCreate()
    lake = roots(args.storage_account)
    result, _ = run(spark, lake, args.date)
    print(json.dumps(result, sort_keys=True))
    print('Dashboard snapshot:', export_dashboard(spark, lake))
