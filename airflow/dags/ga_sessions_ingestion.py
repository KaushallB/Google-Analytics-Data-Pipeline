import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag

DBT_PROJECT_PATH = Path("/opt/airflow/dbt/ga_analytics")
DBT_EXECUTABLE_PATH = "/home/airflow/.local/dbt-venv/bin/dbt"
SNOWFLAKE_ACCOUNT = os.environ["SNOWFLAKE_ACCOUNT"]
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "ETL_DB")
BRONZE_ASSET = Asset(
    f"snowflake://{SNOWFLAKE_ACCOUNT}/{SNOWFLAKE_DATABASE}/BRONZE/GA_SESSIONS_RAW"
)


def log_task_failure(context) -> None:
    logging.getLogger(__name__).error(
        "DAG %s task %s failed for run %s: %s",
        context["dag"].dag_id,
        context["task"].task_id,
        context["run_id"],
        context.get("exception"),
    )


@dag(
    dag_id="ga_sessions_ingestion",
    description="Load one logical session date from MinIO into Snowflake Bronze.",
    start_date=datetime(2016, 11, 1, tzinfo=timezone.utc),
    end_date=datetime(2017, 2, 28, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": log_task_failure,
    },
    tags=["ga", "minio", "snowflake", "bronze"],
)

def ga_sessions_ingestion():
    load_bronze = BashOperator(
        task_id="load_minio_to_bronze",
        bash_command=(
            "python /opt/airflow/scripts/ingest_bronze.py "
            "--load-date '{{ ds }}' "
            "--run-started-at '{{ dag_run.start_date.isoformat() }}' "
            "--run-id '{{ run_id }}'"
        ),
        pool="snowflake_writers",
    )

    check_bronze = BashOperator(
        task_id="check_bronze_freshness",
        bash_command=(
            f"{DBT_EXECUTABLE_PATH} source freshness "
            f"--project-dir {DBT_PROJECT_PATH} "
            f"--profiles-dir {DBT_PROJECT_PATH}"
        ),
        outlets=[BRONZE_ASSET],
        pool="snowflake_writers",
    )

    load_bronze >> check_bronze


ga_sessions_ingestion()
