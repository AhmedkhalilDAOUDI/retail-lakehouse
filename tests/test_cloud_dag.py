import importlib.util
import os
from pathlib import Path
import unittest
from unittest.mock import patch


@unittest.skipUnless(importlib.util.find_spec('airflow'), 'Airflow not installed')
class CloudDagTests(unittest.TestCase):
    def test_manual_default_and_bounded_job(self):
        import yaml
        root = Path(__file__).resolve().parents[1]
        spec = importlib.util.spec_from_file_location('retail_azure_lakehouse', root / 'dags/retail_azure_lakehouse.py')
        module = importlib.util.module_from_spec(spec)
        with patch.dict(os.environ, {'RETAIL_AZURE_DAILY': '0'}):
            spec.loader.exec_module(module)
        dag = module.dag
        self.assertEqual(set(dag.task_ids), {'bronze_ingestion', 'databricks_publish'})
        self.assertEqual(dag.get_task('databricks_publish').upstream_task_ids, {'bronze_ingestion'})
        self.assertEqual(dag.max_active_runs, 1)
        self.assertFalse(dag.catchup)
        self.assertFalse(dag.timetable.can_be_scheduled)
        self.assertEqual(dag.get_task('databricks_publish').retries, 0)
        bundle = yaml.safe_load((root / 'databricks.yml').read_text())
        job = bundle['resources']['jobs']['retail_cloud']
        self.assertEqual(job['max_concurrent_runs'], 1)
        self.assertEqual(job['timeout_seconds'], 1800)
        self.assertEqual(job['tasks'][0]['new_cluster']['num_workers'], 0)
        self.assertEqual(job['tasks'][0]['max_retries'], 0)
