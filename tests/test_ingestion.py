import csv
import json
import tempfile
import unittest
from pathlib import Path

from retail_lakehouse.generate import FIELDS, generate
from retail_lakehouse.ingest import BatchConflict, ingest

DAY = "2026-12-21"


class IngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.source = root / "source"
        self.bronze = root / "bronze"
        self.source_batch = self.source / f"date={DAY}"
        self.bronze_batch = self.bronze / f"date={DAY}"

    def test_generator_is_reproducible_and_contains_raw_quality_issues(self):
        self.assertEqual(generate(self.source, DAY, 10), 44)
        first = {p.name: p.read_bytes() for p in self.source_batch.glob("*.csv")}
        generate(self.source, DAY, 10)
        self.assertEqual(first, {p.name: p.read_bytes() for p in self.source_batch.glob("*.csv")})
        with (self.source_batch / "store-CAS01.csv").open(newline="") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(tuple(rows[0]), FIELDS)
        self.assertEqual(rows[0], rows[-1])
        self.assertEqual(rows[1]["unit_price_mad"], "")
        self.assertEqual(rows[2]["quantity"], "-1")

    def test_bronze_preserves_exact_bytes_and_manifest(self):
        generate(self.source, DAY, 10)
        status, manifest = ingest(self.source, self.bronze, DAY)
        self.assertEqual(status, "ingested")
        self.assertEqual(len(manifest["files"]), 4)
        for source in self.source_batch.glob("*.csv"):
            self.assertEqual(source.read_bytes(), (self.bronze_batch / source.name).read_bytes())
        self.assertEqual(json.loads((self.bronze_batch / "manifest.json").read_text()), manifest)

    def test_replaying_same_batch_does_not_write_again(self):
        generate(self.source, DAY, 10)
        ingest(self.source, self.bronze, DAY)
        marker = self.bronze_batch / "manifest.json"
        timestamp = marker.stat().st_mtime_ns
        self.assertEqual(ingest(self.source, self.bronze, DAY)[0], "unchanged")
        self.assertEqual(marker.stat().st_mtime_ns, timestamp)

    def test_conflicting_source_preserves_existing_batch(self):
        generate(self.source, DAY, 10)
        ingest(self.source, self.bronze, DAY)
        target = self.bronze_batch / "store-CAS01.csv"
        saved = target.read_bytes()
        (self.source_batch / target.name).write_bytes(b"changed")
        with self.assertRaises(BatchConflict):
            ingest(self.source, self.bronze, DAY)
        self.assertEqual(target.read_bytes(), saved)

    def test_detects_bronze_tampering(self):
        generate(self.source, DAY, 10)
        ingest(self.source, self.bronze, DAY)
        (self.bronze_batch / "store-CAS01.csv").write_bytes(b"tampered")
        with self.assertRaises(BatchConflict):
            ingest(self.source, self.bronze, DAY)

    def test_missing_input_does_not_publish_batch(self):
        with self.assertRaises(ValueError):
            ingest(self.source, self.bronze, DAY)
        self.assertFalse(self.bronze_batch.exists())

    def test_rejects_invalid_partition(self):
        with self.assertRaises(ValueError):
            ingest(self.source, self.bronze, "../outside")


if __name__ == "__main__":
    unittest.main()
