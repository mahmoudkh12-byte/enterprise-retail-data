from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "eman",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="retail_medallion_end_to_end",
    description="Orchestrates retail medallion pipeline: api_pull -> bronze -> silver -> dbt",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 9, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["retail", "medallion", "data-engineering"],
) as dag:

    api_pull = BashOperator(
        task_id="api_pull",
        bash_command="python -m src.ingestion.api_pull",
    )

    bronze = BashOperator(
        task_id="bronze",
        bash_command="python -m src.ingestion.pipeline",
    )

    silver = BashOperator(
        task_id="silver",
        bash_command="echo '[silver] Running silver transformations'",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt test",
    )

    api_pull >> bronze >> silver >> dbt_run >> dbt_test