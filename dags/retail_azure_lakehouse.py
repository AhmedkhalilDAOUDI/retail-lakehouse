"""Cloud mode: Airflow submits a bounded, ephemeral Databricks job after ingestion.

Manual schedule by default; opt in to daily processing with RETAIL_AZURE_DAILY=1.
Do not start the cloud DAG before budget and deployed job configuration are approved.
"""
import os
import sys
from datetime import timedelta
from pathlib import Path
import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

ROOT = Path(os.environ.get('RETAIL_PROJECT_ROOT', Path(__file__).resolve().parents[1]))
DATE = "{{ params.batch_date or (data_interval_end.in_timezone('Africa/Casablanca') - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}"
ENV = {'BATCH_DATE': DATE, 'RETAIL_PYTHON': os.environ.get('RETAIL_PYTHON', sys.executable)}
with DAG(
    dag_id='retail_azure_lakehouse',
    description='Ingest to private ADLS and run bounded Spark/Delta job on Databricks',
    start_date=pendulum.datetime(2026, 12, 1, tz='Africa/Casablanca'),
    schedule='0 0 * * *' if os.environ.get('RETAIL_AZURE_DAILY') == '1' else None,
    catchup=False, max_active_runs=1,
    default_args={'retries': 0, 'execution_timeout': timedelta(minutes=40)},
    params={'batch_date': Param(None, type=['null', 'string'], format='date')},
    tags=['retail', 'azure', 'lakehouse'],
) as dag:
    bronze = BashOperator(task_id='bronze_ingestion', cwd=str(ROOT), env=ENV, append_env=True,
        bash_command='test -n "$RETAIL_STORAGE_ACCOUNT" && "$RETAIL_PYTHON" -m retail_lakehouse.cloud_ingest --date "$BATCH_DATE" --storage-account "$RETAIL_STORAGE_ACCOUNT"',
        do_xcom_push=False)
    publish = BashOperator(task_id='databricks_publish', cwd=str(ROOT), env=ENV, append_env=True,
        bash_command='databricks bundle run -t dev --params "batch_date=$BATCH_DATE" retail_cloud',
        do_xcom_push=False)
    bronze >> publish
