import unittest
from datetime import timedelta
from pathlib import Path

from airflow.models import DagBag

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ETL_TASKS = [
    "start",
    "validate_environment",
    "bronze_ingestion",
    "silver_transformation",
    "gold_analytics",
    "validate_publication",
    "validate_storage",
    "validate_freshness",
    "validate_lineage",
    "end",
]

SMOKE_TASKS = [
    "start",
    "validate_environment",
    "end",
]


class TestDAGValidation(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(PROJECT_ROOT / "dags"),
            include_examples=False,
        )

    def test_no_import_errors(self):
        self.assertEqual(
            self.dagbag.import_errors,
            {},
            self.dagbag.import_errors,
        )

    def test_etl_dag_exists(self):
        self.assertIn(
            "olist_etl_pipeline",
            self.dagbag.dags,
        )

    def test_smoke_dag_exists(self):
        self.assertIn(
            "platform_smoke_test",
            self.dagbag.dags,
        )

    def test_etl_tasks(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]
        self.assertEqual(
            set(dag.task_ids),
            set(ETL_TASKS),
        )

    def test_smoke_tasks(self):
        dag = self.dagbag.dags["platform_smoke_test"]
        self.assertEqual(
            set(dag.task_ids),
            set(SMOKE_TASKS),
        )

    def test_etl_dependencies(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]

        for index, task_id in enumerate(ETL_TASKS):
            expected = set(ETL_TASKS[index + 1:index + 2])
            self.assertEqual(
                dag.get_task(task_id).downstream_task_ids,
                expected,
                f"Invalid dependency for {task_id}",
            )

    def test_smoke_dependencies(self):
        dag = self.dagbag.dags["platform_smoke_test"]

        for index, task_id in enumerate(SMOKE_TASKS):
            expected = set(SMOKE_TASKS[index + 1:index + 2])
            self.assertEqual(
                dag.get_task(task_id).downstream_task_ids,
                expected,
            )

    def test_etl_schedule(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]
        self.assertEqual(dag.schedule, "0 2 * * *")

    def test_smoke_schedule(self):
        dag = self.dagbag.dags["platform_smoke_test"]
        self.assertIsNone(dag.schedule)

    def test_catchup_disabled(self):
        for dag_id in (
            "olist_etl_pipeline",
            "platform_smoke_test",
        ):
            self.assertFalse(
                self.dagbag.dags[dag_id].catchup
            )

    def test_max_active_runs(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]
        self.assertEqual(dag.max_active_runs, 1)

    def test_max_active_tasks(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]
        self.assertEqual(dag.max_active_tasks, 1)

    def test_retry_configuration(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]

        for task in dag.tasks:
            self.assertEqual(task.retries, 2)
            self.assertEqual(
                task.retry_delay,
                timedelta(minutes=5),
            )

    def test_execution_timeout(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]

        for task in dag.tasks:
            self.assertEqual(
                task.execution_timeout,
                timedelta(hours=1),
            )

    def test_timezone(self):
        dag = self.dagbag.dags["olist_etl_pipeline"]
        self.assertEqual(
            dag.timezone.name,
            "Asia/Kolkata",
        )


if __name__ == "__main__":
    unittest.main()
