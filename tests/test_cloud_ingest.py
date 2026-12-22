import tempfile
import unittest
from pathlib import Path
from retail_lakehouse.cloud_ingest import upload
from retail_lakehouse.generate import generate
from retail_lakehouse.ingest import BatchConflict


class Store:
    def __init__(self):
        self.objects = {}
        self.writes = []

    def names(self, prefix):
        return {key for key in self.objects if key.startswith(prefix)}

    def read(self, key):
        return self.objects[key]

    def put_once(self, key, data):
        if key in self.objects:
            if self.objects[key] != data:
                raise BatchConflict("Conflict")
        else:
            self.objects[key] = data
            self.writes.append(key)


class CloudIngestTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.day = "2026-12-20"
        self.root = Path(self.tmp.name)
        generate(self.root, self.day)
        self.store = Store()

    def test_manifest_last_and_replay(self):
        status, manifest = upload(self.store, self.root, self.day)
        self.assertEqual(status, "published")
        self.assertEqual(len(manifest["files"]), 4)
        self.assertTrue(self.store.writes[-1].endswith("manifest.json"))
        prior = dict(self.store.objects)
        self.assertEqual(upload(self.store, self.root, self.day)[0], "unchanged")
        self.assertEqual(self.store.objects, prior)
        self.assertEqual(len(self.store.writes), 5)

    def test_partial_retry(self):
        path = next((self.root / f"date={self.day}").glob("store-*.csv"))
        self.store.objects[f"date={self.day}/{path.name}"] = path.read_bytes()
        self.assertEqual(upload(self.store, self.root, self.day)[0], "published")
        self.assertEqual(len(self.store.objects), 5)

    def test_conflict(self):
        path = next((self.root / f"date={self.day}").glob("store-*.csv"))
        self.store.objects[f"date={self.day}/{path.name}"] = b"other"
        with self.assertRaises(BatchConflict):
            upload(self.store, self.root, self.day)
        self.assertFalse(any(k.endswith("manifest.json") for k in self.store.objects))

    def test_tampered_published_batch(self):
        upload(self.store, self.root, self.day)
        key = next(k for k in self.store.objects if k.endswith(".csv"))
        self.store.objects[key] = b"tampered"
        with self.assertRaises(BatchConflict):
            upload(self.store, self.root, self.day)


if __name__ == "__main__":
    unittest.main()
