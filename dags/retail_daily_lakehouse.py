"""Daily retail lakehouse workflow. Airflow coordinates; Spark does the processing."""
import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

ROOT = Path(os.environ.get("RETAIL_PROJECT_ROOT", Path(__file__).resolve().parents[1]))
PYTHON = os.environ.get("RETAIL_PYTHON", sys.executable)
SPARK_SUBMIT = os.environ.get("RETAIL_SPARK_SUBMIT", "spark-submit")

# A midnight run handles the previous Casablanca calendar day.
# The optional date override makes testing and explicit historical replay reproducible.
BATCH_DATE = "{{ params.batch_date or (data_interval_end.in_timezone('Africa/Casablanca') - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"
ENV = {"BATCH_DATE": BATCH_DATE, "RETAIL_PYTHON": PYTHON, "RETAIL_SPARK_SUBMIT": SPARK_SUBMIT}

with DAG(
    dag_id="retail_daily_lakehouse",
    description="Generate, ingest, clean, aggregate, publish Delta and refresh dashboard",
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Casablanca"),
    schedule="0 0 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(minutes=20)},
    params={"batch_date": Param(None, type=["null", "string"], format="date")},
    tags=["retail", "batch", "lakehouse"],
) as dag:
    def job(task_id, bash_command):
        return BashOperator(task_id=task_id, bash_command=bash_command, env=ENV,
                            append_env=True, cwd=str(ROOT), do_xcom_push=False)

    generate = job("generate_source", '"$RETAIL_PYTHON" -B -m retail_lakehouse.generate --date "$BATCH_DATE"')
    bronze = job("bronze_ingestion", '"$RETAIL_PYTHON" -B -m retail_lakehouse.ingest --date "$BATCH_DATE"')
    silver = job("silver_cleaning",
                 '"$RETAIL_SPARK_SUBMIT" --master local[2] --driver-memory 1g silver_job.py --date "$BATCH_DATE"')
    gold = job("gold_aggregation",
               '"$RETAIL_SPARK_SUBMIT" --master local[2] --driver-memory 1g gold_job.py --date "$BATCH_DATE"')

    delta = job("delta_publication", 'sh delta-submit.sh delta_job.py --date "$BATCH_DATE"')
    dashboard = job("dashboard_snapshot", 'sh delta-submit.sh dashboard_job.py --delta data/delta')

    generate >> bronze >> silver >> gold >> delta >> dashboard
