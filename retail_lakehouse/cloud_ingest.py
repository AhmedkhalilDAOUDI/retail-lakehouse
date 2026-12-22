"""Publish a verified daily POS batch to ADLS Gen2 using Entra authentication."""
import argparse
import json
import re
from pathlib import Path

from .generate import STORES, generate, parse_day
from .ingest import BatchConflict, files_in, hash_file


def storage_name(value):
    if not re.fullmatch(r"[a-z0-9]{3,24}", value):
        raise ValueError("Invalid Azure storage account name.")
    return value


def upload(store, source, day):
    """The store implements put_once, read and names. Publish manifest last."""
    day = parse_day(day)
    files = files_in(Path(source) / f"date={day}")
    expected = {f"store-{store_id}.csv" for store_id in STORES}
    if {f.name for f in files} != expected:
        raise BatchConflict("Expected one nonempty export for each of the four stores.")
    prefix = f"date={day}/"
    manifest = dict(batch_date=day, format="csv", files=[hash_file(f) for f in files])
    payload = (json.dumps(manifest, indent=2) + "\n").encode()
    marker = prefix + "manifest.json"
    existing = store.names(prefix)
    allowed = {prefix + f.name for f in files} | {marker}
    if not existing <= allowed:
        raise BatchConflict("Unexpected object in Bronze partition.")
    if marker in existing:
        if existing != allowed or store.read(marker) != payload:
            raise BatchConflict("Published Bronze partition differs or is incomplete.")
    for f in files:
        key = prefix + f.name
        data = f.read_bytes()
        if key in existing and store.read(key) != data:
            raise BatchConflict(f"Conflicting Bronze object: {f.name}")
        if marker not in existing:
            store.put_once(key, data)
        if store.read(key) != data or hash_file(f) not in manifest["files"]:
            raise BatchConflict("Source or Bronze changed while uploading.")
    store.put_once(marker, payload)
    if store.names(prefix) != allowed or store.read(marker) != payload:
        raise BatchConflict("Published Bronze partition is incomplete.")
    return "unchanged" if marker in existing else "published", manifest


class AzureBronzeStore:
    def __init__(self, account):
        from azure.identity import AzureCliCredential
        from azure.storage.blob import ContainerClient
        self.client = ContainerClient(f"https://{storage_name(account)}.blob.core.windows.net",
                                      "bronze", credential=AzureCliCredential())

    def names(self, prefix):
        # HNS directory entries may be returned by the Blob listing API.
        return {b.name for b in self.client.list_blobs(name_starts_with=prefix)
                if b.name.rstrip("/") != prefix.rstrip("/")}

    def read(self, name):
        return self.client.download_blob(name).readall()

    def put_once(self, name, data):
        from azure.core.exceptions import ResourceExistsError
        try:
            self.client.get_blob_client(name).upload_blob(data, overwrite=False)
        except ResourceExistsError:
            if self.read(name) != data:
                raise BatchConflict("Existing Bronze object differs; not overwritten.")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", required=True)
    p.add_argument("--storage-account", required=True)
    p.add_argument("--source", default="data/source")
    args = p.parse_args()
    generate(args.source, args.date)
    status, manifest = upload(AzureBronzeStore(args.storage_account), args.source, args.date)
    print(f"Bronze {status}: {len(manifest['files'])} store exports")


if __name__ == "__main__":
    main()
