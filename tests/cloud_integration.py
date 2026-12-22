"""Run real Spark/Delta on an isolated filesystem using the cloud code path."""
import tempfile
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse, unquote
from cloud_job import export_dashboard
from pyspark.sql import SparkSession
from retail_lakehouse.cloud_pipeline import run, batch_path, read_published
from retail_lakehouse.generate import generate
from retail_lakehouse.ingest import ingest, BatchConflict
from retail_lakehouse.dashboard import render


class LocalFS:
    """Test Databricks-style filesystem calls without a live workspace."""
    def path(self, uri):
        return Path(unquote(urlparse(uri).path))

    def ls(self, uri):
        return [SimpleNamespace(name=p.name, path=p.as_uri()) for p in self.path(uri).iterdir()]

    def mkdirs(self, uri):
        self.path(uri).mkdir(parents=True, exist_ok=True)
        return True

    def put(self, uri, body, overwrite):
        assert not overwrite
        with self.path(uri).open('x', encoding='utf-8') as f:
            f.write(body)
        return True

    def head(self, uri, maximum):
        return self.path(uri).read_bytes()[:maximum].decode('utf-8')


def main():
    spark = (SparkSession.builder.appName("Retail cloud pipeline integration")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            lake = {x: (path / x).as_uri() for x in ("bronze", "silver", "gold")}
            day = "2026-12-21"
            generate(path / "source", day)
            ingest(path / "source", path / "bronze", day)
            summary, data = run(spark, lake, day)
            assert summary["input_rows"] == 404
            assert summary["duplicates_removed"] == 4
            assert summary["quarantined_rows"] == 8
            assert summary["accepted_rows"] == 392 == summary["transactions"]
            assert (summary["units_sold"], summary["revenue_mad"]) == (1157, "30450.00")
            assert sum(r["transaction_count"] for r in data["stores"]) == 392
            assert sum(r["transaction_count"] for r in data["products"]) == 392
            assert read_published(spark, lake, [day]) == data
            assert render(data, path / "dashboard", source="Delta Lake").is_file()
            fs = LocalFS()
            uri = export_dashboard(spark, lake, fs)
            assert fs.path(uri + '/publication.json').is_file()
            assert export_dashboard(spark, lake, fs) == uri
            # Real Delta transaction and replay with the same immutable versions.
            replay, replay_data = run(spark, lake, day)
            assert replay == summary and replay_data == data
            from delta.tables import DeltaTable
            marker = batch_path(lake["gold"], "publications", day)
            assert DeltaTable.forPath(spark, marker).history().count() == 1
            assert spark.read.format("delta").load(marker).count() == 1
            # A changed raw file must not publish another version.
            file = next((path / "bronze" / f"date={day}").glob("store-*.csv"))
            file.write_bytes(file.read_bytes() + b"\n")
            try:
                run(spark, lake, day)
                raise AssertionError("Tampered Bronze accepted")
            except BatchConflict:
                pass
            assert DeltaTable.forPath(spark, marker).history().count() == 1
            assert read_published(spark, lake, [day]) == data
            bad_day = "2026-12-22"
            generate(path / "source", bad_day)
            ingest(path / "source", path / "bronze", bad_day)
            bad_file = next((path / "bronze" / f"date={bad_day}").glob("store-*.csv"))
            bad_file.write_bytes(bad_file.read_bytes() + b"bad")
            try:
                run(spark, lake, bad_day)
                raise AssertionError("Unverified new date published")
            except BatchConflict:
                pass
            assert not DeltaTable.isDeltaTable(spark, batch_path(lake["gold"], "publications", bad_day))
            assert read_published(spark, lake, [day]) == data
            assert export_dashboard(spark, lake, fs) == uri
            print("Cloud integration passed: real Delta, 404 raw, 392 accepted, 8 rejected, 4 duplicates, replay + tamper rejection + dashboard")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
