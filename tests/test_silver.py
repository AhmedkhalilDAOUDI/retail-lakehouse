import csv
from decimal import Decimal
import importlib.util
from pathlib import Path
import tempfile
import unittest

from retail_lakehouse.generate import generate
from retail_lakehouse.ingest import BatchConflict, ingest

DAY = "2026-12-21"


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not available in this Python environment")
class SilverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("Retail Silver tests")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.source, self.bronze, self.silver = (root / name for name in ("source", "bronze", "silver"))
        self.partition = f"date={DAY}"

    def test_expected_quality_and_typed_output(self):
        from retail_lakehouse.silver import run
        generate(self.source, DAY, 10)
        ingest(self.source, self.bronze, DAY)
        status, m = run(self.spark, self.bronze, self.silver, DAY)
        self.assertEqual(status, "processed")
        self.assertEqual([m[k] for k in ("input_rows", "duplicates_removed", "accepted_rows", "quarantined_rows")],
                         [44, 4, 32, 8])
        accepted = self.spark.read.parquet(str(self.silver / self.partition / "sales"))
        self.assertEqual(accepted.select("transaction_id").distinct().count(), 32)
        self.assertEqual(accepted.schema["quantity"].dataType.simpleString(), "int")
        self.assertEqual(accepted.schema["unit_price_mad"].dataType.simpleString(), "decimal(12,2)")
        self.assertTrue(all(isinstance(r.unit_price_mad, Decimal) for r in accepted.collect()))
        rejected = self.spark.read.parquet(str(self.silver / self.partition / "quarantine"))
        counts = {r.rejection_reason:r["count"] for r in rejected.groupBy("rejection_reason").count().collect()}
        self.assertEqual(counts, {"invalid_price": 4, "invalid_quantity": 4})
        self.assertEqual(run(self.spark, self.bronze, self.silver, DAY)[0], "unchanged")

    def test_conflicting_ids_quarantined_without_guessing(self):
        from retail_lakehouse.silver import run
        generate(self.source, DAY, 10)
        path = self.source / self.partition / "store-CAS01.csv"
        with path.open(newline="") as f:
            rows = list(csv.reader(f))
        changed = rows[1].copy()
        changed[-1] = "999.99"
        with path.open("a", newline="") as f:
            csv.writer(f).writerow(changed)
        ingest(self.source, self.bronze, DAY)
        _, m = run(self.spark, self.bronze, self.silver, DAY)
        self.assertEqual([m[k] for k in ("input_rows", "duplicates_removed", "accepted_rows", "quarantined_rows")],
                         [45, 4, 31, 10])
        bad = self.spark.read.parquet(str(self.silver / self.partition / "quarantine"))
        self.assertEqual(bad.where("rejection_reason = 'conflicting_transaction_id'").count(), 2)

    def test_bronze_tampering_rejected(self):
        from retail_lakehouse.silver import run
        generate(self.source, DAY, 10)
        ingest(self.source, self.bronze, DAY)
        (self.bronze / self.partition / "store-CAS01.csv").write_bytes(b"changed")
        with self.assertRaises(BatchConflict):
            run(self.spark, self.bronze, self.silver, DAY)
        self.assertFalse((self.silver / self.partition).exists())


if __name__ == "__main__":
    unittest.main()
