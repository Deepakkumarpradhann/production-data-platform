import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator


with DAG(
    dag_id="platform_smoke_test",
    description="Validate Airflow orchestration environment",
    start_date=pendulum.datetime(
        2026, 12, 26, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["smoke-test", "platform", "dev"],
) as dag:

    start = EmptyOperator(task_id="start")

    validate_environment = EmptyOperator(
        task_id="validate_environment"
    )

    end = EmptyOperator(task_id="end")

    start >> validate_environment >> end
