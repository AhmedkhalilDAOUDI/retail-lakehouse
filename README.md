# Retail Lakehouse

A data engineering portfolio project for a fictional Moroccan supermarket chain. The goal is a reproducible batch data platform that turns point-of-sale exports into trustworthy business metrics.

## Architecture

```text
Point-of-sale CSV exports
        |
        v  Python ingestion (implemented)
Bronze: immutable raw batches + manifest
        |
        v  PySpark cleaning and validation (planned)
Silver: validated transaction tables
        |
        v  Spark SQL aggregation (planned)
Gold: revenue, units sold and daily store performance
        |
        v  analytics dashboard (planned)

Airflow: schedule and coordinate these jobs (planned)
Delta Lake / Azure Databricks: lakehouse table and cloud layer (planned)
```

**Current milestone: Bronze ingestion.** No cloud services are provisioned. Raw CSV is a local learning-stage landing format, not yet a production Delta Lake table.

## Run the first milestone

Python 3.10+ only; no external libraries or credentials needed.

```bash
python3 -m retail_lakehouse.generate --date 2026-12-21 --rows-per-store 100
python3 -m retail_lakehouse.ingest --date 2026-12-21
python3 -m unittest discover -s tests -v
```

The generator exports 404 synthetic transaction rows from four stores (Casablanca, Rabat, Tangier, Marrakech). The fictional batches intentionally contain duplicate transactions, missing prices and invalid quantities; Bronze preserves them exactly so Silver will have realistic quality problems to handle.

```text
data/source/date=2026-12-21/store-CAS01.csv
data/bronze/date=2026-12-21/store-CAS01.csv
data/bronze/date=2026-12-21/manifest.json
```

The manifest records each input filename, byte length and SHA-256 checksum for traceability. Ingestion stages and verifies files before publishing the daily batch. Running the same ingestion command again prints `unchanged` rather than creating duplicates. Changed source data or a corrupt existing batch is rejected instead of overwritten.

## Next milestone

Add a Silver job with PySpark: enforce the transaction schema, remove duplicate transaction IDs, quarantine invalid quantities and missing prices, and reconcile input, accepted and rejected counts. Then aggregate per store and date into Gold. The cloud and orchestration layers follow only after the local pipeline works.

All data is synthetic, generated deterministically. No real customer or retailer data is included. Generated files are ignored by Git.
