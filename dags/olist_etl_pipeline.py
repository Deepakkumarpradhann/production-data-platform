from datetime import timedelta
from pathlib import Path
import shlex

import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator


PROJECT_ROOT = Path(__file__).resolve().parents[1]

ETL_PYTHON = PROJECT_ROOT / ".venv/bin/python"


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}


def pipeline_task(task_id, script):
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"{shlex.quote(str(ETL_PYTHON))} "
            f"{shlex.quote(script)}"
        ),
        cwd=str(PROJECT_ROOT),
        env={
            "PYTHONPATH": str(PROJECT_ROOT),
            "PYSPARK_PYTHON": str(ETL_PYTHON),
            "PYSPARK_DRIVER_PYTHON": str(ETL_PYTHON),
        },
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
    )


with DAG(
    dag_id="olist_etl_pipeline",
    description="Olist Medallion Architecture ETL Pipeline",
    default_args=DEFAULT_ARGS,
    start_date=pendulum.datetime(
        2026, 12, 26, tz="Asia/Kolkata"
    ),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["olist", "etl", "medallion", "pyspark"],
) as dag:

    start = EmptyOperator(task_id="start")

    validate_environment = BashOperator(
        task_id="validate_environment",
        bash_command="bash scripts/validate_environment.sh ",
        cwd=str(PROJECT_ROOT),
        skip_on_exit_code=None,
        do_xcom_push=False,
    )

    bronze = pipeline_task(
        "bronze_ingestion",
        "scripts/run_bronze.py",
    )

    silver = pipeline_task(
        "silver_transformation",
        "scripts/run_silver.py",
    )

    gold = pipeline_task(
        "gold_analytics",
        "scripts/run_gold.py",
    )

    validate_publication = pipeline_task(
        "validate_publication",
        "scripts/validate_gold_publication.py",
    )

    validate_storage = BashOperator(
        task_id="validate_storage",
        bash_command=f"{shlex.quote(str(ETL_PYTHON))} scripts/validate_gold_storage.py",
        cwd=str(PROJECT_ROOT),
        skip_on_exit_code=None,
        do_xcom_push=False,
    )

    validate_freshness = BashOperator(
        task_id="validate_freshness",
        bash_command=(
            f"{shlex.quote(str(ETL_PYTHON))} "
            'scripts/validate_gold_freshness.py "$DAG_STARTED_AT"'
        ),
        env={
            "DAG_STARTED_AT": "{{ dag_run.start_date.isoformat() }}",
        },
        append_env=True,
        cwd=str(PROJECT_ROOT),
        skip_on_exit_code=None,
        do_xcom_push=False,
    )

    validate_lineage = BashOperator(
        task_id="validate_lineage",
        bash_command=(
            f"{shlex.quote(str(ETL_PYTHON))} "
            'scripts/validate_gold_lineage.py "$DAG_STARTED_AT"'
        ),
        env={
            "DAG_STARTED_AT": "{{ dag_run.start_date.isoformat() }}",
            "PYTHONPATH": str(PROJECT_ROOT),
        },
        append_env=True,
        cwd=str(PROJECT_ROOT),
        skip_on_exit_code=None,
        do_xcom_push=False,
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> validate_environment
        >> bronze
        >> silver
        >> gold
        >> validate_publication
        >> validate_storage
        >> validate_freshness
        >> validate_lineage
        >> end
    )
