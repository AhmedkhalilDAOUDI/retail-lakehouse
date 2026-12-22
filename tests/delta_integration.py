"""Run with sh delta-submit.sh tests/delta_integration.py (real Delta connector)."""
import sys
import tempfile
import unittest
from pathlib import Path

# Spark submit runs this file from tests/, not the project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession
from retail_lakehouse.delta_publish import write_batch, version
from retail_lakehouse.ingest import BatchConflict


class DeltaIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("Retail Delta integration tests").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_incremental_replay_conflict_time_travel(self):
        s = self.spark
        with tempfile.TemporaryDirectory() as directory:
            table = Path(directory) / "sales"
            first = s.createDataFrame([(1, "first")], ["id", "value"])
            second = s.createDataFrame([(2, "second")], ["id", "value"])
            self.assertEqual(write_batch(s, table, first, "2026-12-20", set()), 0)
            self.assertEqual(write_batch(s, table, second, "2026-12-21", {"2026-12-20"}), 1)
            # A retry of an already-written batch must not create a new commit.
            self.assertEqual(write_batch(s, table, second, "2026-12-21", {"2026-12-20"}), 1)
            with self.assertRaises(BatchConflict):
                write_batch(s, table, first, "2026-12-21", {"2026-12-20"})
            with self.assertRaises(BatchConflict):
                write_batch(s, table, first, "2026-12-22", {"2026-12-20"})
            self.assertEqual(version(s, table), 1)
            self.assertEqual(s.read.format("delta").option("versionAsOf", 0).load(str(table)).count(), 1)
            self.assertEqual(s.read.format("delta").load(str(table)).count(), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
