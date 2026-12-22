import importlib.util
from pathlib import Path
import unittest

@unittest.skipUnless(importlib.util.find_spec("airflow"), "Airflow is not installed in this environment")
class DagTests(unittest.TestCase):
    def test_topology_and_failure_policy(self):
        path = Path(__file__).resolve().parents[1] / "dags" / "retail_daily_lakehouse.py"
        spec = importlib.util.spec_from_file_location("retail_daily_lakehouse", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        dag = module.dag
        self.assertEqual(set(dag.task_ids), {"generate_source", "bronze_ingestion", "silver_cleaning", "gold_aggregation", "delta_publication", "dashboard_snapshot"})
        order = ["generate_source", "bronze_ingestion", "silver_cleaning", "gold_aggregation", "delta_publication", "dashboard_snapshot"]
        for i, task_id in enumerate(order):
            task = dag.get_task(task_id)
            self.assertEqual(task.upstream_task_ids, {order[i-1]} if i else set())
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.trigger_rule, "all_success")
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)

if __name__ == "__main__":
    unittest.main()
