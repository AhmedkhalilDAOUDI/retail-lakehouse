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
        v  Delta Lake publication (implemented)
Silver and Gold: date-partitioned transactional Delta tables
        |
        v  analytics dashboard and CSV exports (implemented)

Airflow: schedule and coordinate these jobs (implemented)
Azure infrastructure: Terraform blueprint; live deployment not performed
```

**Current milestone: local Bronze → Silver → Gold workflow, transactional Delta Lake publication and an offline analytics dashboard orchestrated by Airflow.** No cloud services are provisioned. Raw Bronze CSV stays immutable; validated Silver and Gold are published into separate Delta Lake tables.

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

The JSON `summary.json` reconciles raw input = accepted + quarantined + duplicates, records the Bronze manifest fingerprint and policy version, and is published alongside the two Parquet datasets. Replaying the same batch returns unchanged; altered Bronze or a different cleaning policy fails closed. This local validated Parquet stage is preserved as a reproducible input to the downstream Delta publication.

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

## Orchestration: Apache Airflow

The daily DAG (`dags/retail_daily_lakehouse.py`) coordinates the existing jobs, rather than reimplementing their transformations:

```text
generate_source → bronze_ingestion → silver_cleaning → gold_aggregation → delta_publication → dashboard_snapshot
```

The generation stage simulates an upstream point-of-sale export; it would be replaced by real source ingestion in a production system. Airflow schedules midnight Africa/Casablanca runs for the previous local calendar day, disables historical catchup, allows one active run, retries each task twice after two minutes, and requires all upstream tasks to succeed. A date override allows reproducible historical replay.

### Local setup and test

Install to a separate Python 3.11 environment using the [official Airflow constraints](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html). Spark and Java must already be available as described above.

```bash
uv venv --python 3.11 .venv-airflow
uv pip install --python .venv-airflow/bin/python -r requirements-airflow.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt

export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export RETAIL_PYTHON="$PWD/.venv-airflow/bin/python"
export RETAIL_SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"

.venv-airflow/bin/python -B -m unittest discover -s tests -p test_dag.py -v
.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/airflow dags test retail_daily_lakehouse '2026-12-21T00:00:00+01:00' \
  -c '{"batch_date":"2026-12-20"}'
```

This starts a single local test run, not a permanent scheduler. The schedule is defined in code but automatic execution requires an Airflow scheduler to be running. No cloud resources were provisioned.

**Initial four-stage verification on Airflow 3.4.1:** all four original tasks succeeded in 24.65 seconds on a new synthetic date (2026-12-20). Input 404 rows, 4 exact duplicates removed, 8 quarantined and 392 accepted; Gold reconciled 1,196 units and 27,654.00 MAD. The DAG structure/retry test passed in the Airflow environment; thirteen prior Spark/Python tests passed in their respective environment. A real induced failure/retry run has not yet been exercised.

## Analytics: Gold-only dashboard

The dashboard reads version-pinned Gold Delta tables (or the reference Parquet tables), validates date, group uniqueness,
and exact decimal reconciliation against each batch's summary, then produces a
self-contained HTML snapshot and two CSV files suitable for BI imports.

With the Spark environment configured above:

```bash
sh delta-submit.sh dashboard_job.py --delta data/delta
open data/dashboard/index.html
# Reference Parquet mode remains available:
# "$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 1g dashboard_job.py
```

Open the generated HTML in any modern browser (no server or internet necessary).
Choose a reporting date, inspect sales revenue, transaction count, units sold,
average transaction value, revenue by city and product, sort the store/product
breakdown, or export a filtered CSV. The two output CSVs retain daily grain:
`data/dashboard/stores.csv` and `data/dashboard/products.csv`.
Do not join or sum the two aggregate tables together: they represent the same
transactions at different grains.

The two available synthetic Gold days reconcile to **58,104 MAD** revenue,
**784 transactions** and **2,353 units**. The dashboard is a point-in-time snapshot;
Airflow refreshes it after each successful Delta publication; rerun manually if needed. It does not start the Airflow
scheduler or query a live external database. Chart.js 4.5.1 is vendored under MIT
license in `dashboard/vendor/` and embedded in the generated page for offline use.
Five dashboard tests cover validation and safe rendering; Chrome verified date
filtering, product view, chart updates, sorting and CSV export.

## Delta Lake: transactional tables and time travel

Delta Lake stores regular Parquet data files with a transaction log (`_delta_log`)
that records each atomic table commit. The connector is pinned to Delta Spark
**4.1.0** for the installed Spark 4.1.x / Scala 2.13 runtime
([official release notes](https://github.com/delta-io/delta/releases/tag/v4.1.0)).
The first execution resolves Maven dependencies; no separate database server or
paid infrastructure is required.

The existing verified Parquet batches remain immutable reference inputs. This
local, single-writer publication job reads Silver, validates counts and source
fingerprints, appends the date's records into partitioned Silver Delta tables,
recomputes Gold SQL directly from the resulting Silver Delta version, and
reconciles both aggregate tables row-for-row against the original Gold outputs.
It publishes a local atomic JSON pointer containing the selected table versions
and per-date provenance only after every table succeeds.

```text
data/delta/silver/sales/_delta_log/
data/delta/silver/quarantine/_delta_log/
data/delta/gold/daily_store_sales/_delta_log/
data/delta/gold/daily_product_sales/_delta_log/
data/delta/publication.json
```

```bash
export RETAIL_SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
sh delta-submit.sh delta_job.py --date 2026-12-20
sh delta-submit.sh delta_job.py --date 2026-12-21
sh delta-submit.sh delta_job.py --date 2026-12-21  # unchanged
sh delta-submit.sh dashboard_job.py --delta data/delta
sh delta-submit.sh tests/delta_integration.py
```

Two initial backfilled batches demonstrated actual time travel: version 0 of
Silver sales has 392 records, version 1 has 784 records. Replaying the second
batch retains version 1 with no duplicates. Both Gold views matched the original
Parquet metrics exactly (58,104 MAD across the two days). A fresh six-task Airflow test on 2026-12-19 succeeded in 177.06 seconds,
advancing all four tables to version 2 and refreshing the dashboard.
The three-day snapshot reconciles to 1,176 transactions, 3,512 units and
87,545 MAD in both Gold views. The isolated Delta integration regression passed
(replay, conflicting batch rejection, unpublished-date rejection and time travel),
as did the updated DAG topology and all five dashboard unit tests.

Historical versions are readable using Spark:

```python
old = spark.read.format("delta").option("versionAsOf", 0).load("data/delta/silver/sales")
print(old.count())
```

The dashboard reads the published table versions rather than potentially
partially advanced table heads. A local file lock serializes publication, and
an interrupted retry reuses identical already-written rows but rejects conflicts
and unrelated unpublished dates. Delta provides atomicity **within each table**,
not across these four tables: the publication pointer is a local application-level
coordination mechanism. This prototype assumes one writer, immutable reference
batches, no other table modifications and retained Delta versions. External
edits, multi-writer cloud coordination, catalog governance and retention policies
require a production design; do not delete underlying history files or run VACUUM
without considering readers of old snapshots.

## Cloud infrastructure

The [Azure Terraform blueprint](infrastructure/azure/README.md) defines ADLS
Gen2 storage, private Bronze/Silver/Gold containers and an optional Databricks
workspace with managed identity and container-scoped permissions. The local
pipeline remains the verified runnable implementation. The Azure architecture
and mock infrastructure tests do not constitute cloud deployment. The separate cloud implementation is provided in `cloud_job.py`,
`retail_lakehouse/cloud_ingest.py`, `retail_lakehouse/cloud_pipeline.py`,
`databricks.yml`, and `dags/retail_azure_lakehouse.py`; live credential setup,
cloud integration verification and billing approval remain separate steps. The signed-in
Azure preflight and ten-resource Terraform plan succeeded on 2026-12-22; all five
required providers are registered. West Europe has six regional vCPUs and four
DSv3-family vCPUs available. No Azure resource groups or compute have been created.
See the [cloud execution runbook](infrastructure/azure/cloud-runbook.md) and the [readiness checkpoint](infrastructure/azure/README.md#live-azure-readiness-checkpoint-2026-12-22)
for the remaining capacity and deployment conditions.

All data is synthetic, generated deterministically. No real customer or retailer data is included. Generated files are ignored by Git.
