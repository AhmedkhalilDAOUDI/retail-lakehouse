from datetime import date
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

DAY = "2026-12-21"


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not available")
class GoldTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("Retail Gold tests")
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
        self.silver, self.gold = root / "silver", root / "gold"
        self.partition = f"date={DAY}"

    def write_sales(self, duplicate=False):
        d = date.fromisoformat(DAY)
        rows = [("A", d, "CAS01", "Casablanca", "P1", "Milk", 2, Decimal("8.25")),
                ("B", d, "CAS01", "Casablanca", "P2", "Bread", 3, Decimal("4.00")),
                ("C", d, "RAB01", "Rabat", "P1", "Milk", 1, Decimal("8.25"))]
        if duplicate:
            rows.append(rows[0])
        schema = ("transaction_id string, sale_date date, store_id string, city string, "
                  "product_id string, product_name string, quantity int, unit_price_mad decimal(12,2)")
        path = self.silver / self.partition
        self.spark.createDataFrame(rows, schema).write.parquet(str(path / "sales"))
        (path / "summary.json").write_text(json.dumps({"batch_date": DAY, "accepted_rows": len(rows)}))

    def test_aggregates_and_reconciles_exact_revenue(self):
        from retail_lakehouse.gold import run
        self.write_sales()
        status, summary = run(self.spark, self.silver, self.gold, DAY)
        self.assertEqual(status, "processed")
        self.assertEqual((summary["transactions"], summary["units_sold"], summary["revenue_mad"]), (3, 6, "36.75"))
        groups = self.spark.read.parquet(str(self.gold / self.partition / "daily_store_sales"))
        by_store = {r.store_id: (r.transaction_count, r.units_sold, r.revenue_mad) for r in groups.collect()}
        self.assertEqual(by_store, {"CAS01": (2, 5, Decimal("28.50")), "RAB01": (1, 1, Decimal("8.25"))})
        self.assertEqual(run(self.spark, self.silver, self.gold, DAY)[0], "unchanged")

    def test_duplicate_silver_fails_closed(self):
        from retail_lakehouse.gold import run
        self.write_sales(duplicate=True)
        with self.assertRaises(ValueError):
            run(self.spark, self.silver, self.gold, DAY)
        self.assertFalse((self.gold / self.partition).exists())

    def test_missing_silver_rejected(self):
        from retail_lakehouse.gold import run
        with self.assertRaises(FileNotFoundError):
            run(self.spark, self.silver, self.gold, DAY)
        self.assertFalse((self.gold / self.partition).exists())


if __name__ == "__main__":
    unittest.main()
