# Retail Lakehouse

A data engineering portfolio project for a fictional Moroccan supermarket chain. The goal is a reproducible batch data platform that turns point-of-sale exports into trustworthy business metrics.

## Architecture

```text
Point-of-sale CSV exports
        |
        v  Python ingestion (implemented)
Bronze: immutable raw batches + manifest
        |
        v  PySpark cleaning and validation (implemented)
Silver: validated transaction tables
        |
        v  Spark SQL aggregation (implemented)
Gold: revenue, units sold and daily store performance
        |
        v  analytics dashboard (planned)

Airflow: schedule and coordinate these jobs (planned)
Delta Lake / Azure Databricks: lakehouse table and cloud layer (planned)
```

**Current milestone: complete local Bronze → Silver → Gold data flow.** No cloud services are provisioned. Raw CSV is a local learning-stage landing format, not yet a production Delta Lake table.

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

## Silver: PySpark cleaning

The second milestone reads the verified Bronze batch and runs Apache Spark locally. Spark is the processing engine; the Python code describes the transformations.

Run with an installed Spark 4.1.x distribution and Java 17/21. The Mac verification used Spark 4.1.1, OpenJDK 17 and Python 3.11:

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export SPARK_HOME=/opt/homebrew/opt/apache-spark/libexec
export PYSPARK_PYTHON="$HOME/.local/bin/python3.11"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export SPARK_LOCAL_IP=127.0.0.1
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 1g silver_job.py --date 2026-12-21
```

The paths above match the test machine; adjust them for your installation. On another machine, use a compatible Spark and Python installation.

| Outcome | Rows |
| --- | ---: |
| Raw input | 404 |
| Exact duplicates removed | 4 |
| Quarantined invalid rows | 8 |
| Accepted Silver sales | 392 |

Silver writes typed Parquet tables to `data/silver/date=2026-12-21/sales/` and `quarantine/`. Quarantined records retain their original fields and rejection reasons. Quantity is an integer; price is a fixed-precision decimal to avoid floating-point currency errors. The policy rejects invalid or missing fields, and quarantines conflicting transaction IDs rather than arbitrarily choosing one. Exact duplicates are excluded from the accepted and quarantine tables, counted separately in the quality summary, and remain available in Bronze.

The JSON `summary.json` reconciles raw input = accepted + quarantined + duplicates, records the Bronze manifest fingerprint and policy version, and is published alongside the two Parquet datasets. Replaying the same batch returns unchanged; altered Bronze or a different cleaning policy fails closed. This is a local file pipeline, not yet a transactional Delta Lake deployment.

Run the Spark integration tests with PySpark available to the Python interpreter:

```bash
export PYTHONPATH="$SPARK_HOME/python/lib/pyspark.zip:$SPARK_HOME/python/lib/py4j-0.10.9.9-src.zip"
"$PYSPARK_PYTHON" -B -m unittest discover -s tests -v
```

The seven Bronze tests and six Spark integration tests passed.

## Gold: business metrics with Spark SQL

With Silver already materialized and the same Spark environment configured:

```bash
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 1g gold_job.py --date 2026-12-21
```

Spark SQL uses `GROUP BY` and `SUM(quantity * unit_price_mad)` to compute revenue by store/date and product/date. Both views also provide transaction counts and quantities sold. Gold reconciles the totals from each view against Silver before publishing the results.

The verified sample run produced:

| Metric | Value |
| --- | ---: |
| Clean sales | 392 |
| Units sold | 1,157 |
| Revenue (synthetic MAD) | 30,450.00 |
| Store/day groups | 4 |
| Product/day groups | 5 |

The output consists of Parquet datasets under `data/gold/date=2026-12-21/daily_store_sales/` and `daily_product_sales/`, plus a JSON summary with a fingerprint of the Silver input. Re-running the same batch returns unchanged. Tests include exact decimal revenue on a controlled fixture and rejection of duplicate Silver transaction IDs. All 13 tests passed.

## Next milestone

Add Airflow orchestration for the Bronze → Silver → Gold jobs, then create the analytics dashboard. Delta Lake and cloud deployment follow after the local pipeline works.

All data is synthetic, generated deterministically. No real customer or retailer data is included. Generated files are ignored by Git.
