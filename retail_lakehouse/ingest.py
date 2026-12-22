"""Land immutable daily CSV batches in local Bronze without changing their bytes."""
import argparse
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

from .generate import parse_day


class BatchConflict(RuntimeError):
    """An existing Bronze batch differs; never overwrite it."""


def hash_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return {"name": path.name, "bytes": path.stat().st_size, "sha256": digest.hexdigest()}


def files_in(directory):
    files = sorted(directory.glob("store-*.csv"))
    if not files or any(not file.is_file() or file.is_symlink() or file.stat().st_size == 0 for file in files):
        raise ValueError(f"Expected nonempty store CSV exports in {directory}")
    return files


def ingest(source_root, bronze_root, day):
    day = parse_day(day)
    source = Path(source_root) / f"date={day}"
    destination = Path(bronze_root) / f"date={day}"
    if source.resolve() == destination.resolve():
        raise ValueError("Source and Bronze must be different directories.")
    files = files_in(source)
    manifest = {"batch_date": day, "format": "csv", "files": [hash_file(f) for f in files]}
    if destination.exists():
        try:
            existing = json.loads((destination / "manifest.json").read_text(encoding="utf-8"))
            actual = [hash_file(f) for f in files_in(destination)]
        except (OSError, ValueError) as exc:
            raise BatchConflict("Bronze batch is incomplete or invalid; no changes made.") from exc
        if existing != manifest or actual != manifest["files"]:
            raise BatchConflict("Source or Bronze bytes changed; no changes made.")
        return "unchanged", manifest
    destination.parent.mkdir(parents=True, exist_ok=True)
    # Stage everything together, verify the copied bytes, and publish only a complete batch.
    with tempfile.TemporaryDirectory(prefix=".ingest-", dir=destination.parent) as temporary:
        stage = Path(temporary) / "batch"
        stage.mkdir()
        for file in files:
            shutil.copyfile(file, stage / file.name)
        if [hash_file(f) for f in files_in(stage)] != manifest["files"]:
            raise BatchConflict("Source changed while copying; batch not published.")
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        # On a shared local filesystem an existing nonempty batch cannot be replaced.
        if destination.exists():
            raise BatchConflict("Another process published this batch; retry safely.")
        stage.rename(destination)
    return "ingested", manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=Path("data/source"))
    p.add_argument("--bronze", type=Path, default=Path("data/bronze"))
    p.add_argument("--date", required=True)
    args = p.parse_args()
    try:
        status, manifest = ingest(args.source, args.bronze, args.date)
    except (BatchConflict, ValueError, OSError) as exc:
        p.exit(1, f"Ingestion failed: {exc}\n")
    print(f"Batch {status}: {len(manifest['files'])} files, "
          f"{sum(f['bytes'] for f in manifest['files'])} bytes.")


if __name__ == "__main__":
    main()
