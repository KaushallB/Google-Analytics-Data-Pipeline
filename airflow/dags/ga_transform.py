import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)
from cosmos.constants import LoadMode

DBT_PROJECT_PATH = Path("/opt/airflow/dbt/ga_analytics")


def log_task_failure(context) -> None:
    logging.getLogger(__name__).error(
        "DAG %s task %s failed for run %s: %s",
        context["dag"].dag_id,
        context["task"].task_id,
        context["run_id"],
        context.get("exception"),
    )


@dag(
    dag_id="ga_transform",
    description="Build and test all Snowflake Silver and Gold models after ingestion.",
    start_date=datetime(2016, 11, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
        "on_failure_callback": log_task_failure,
    },
    tags=["ga", "dbt", "snowflake", "silver", "gold"],
)
def ga_transform():
    DbtTaskGroup(
        group_id="dbt_build",
        project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_PATH),
        profile_config=ProfileConfig(
            profile_name="ga_analytics",
            target_name="dev",
            profiles_yml_filepath=DBT_PROJECT_PATH / "profiles.yml",
        ),
        execution_config=ExecutionConfig(
            dbt_executable_path="/home/airflow/.local/dbt-venv/bin/dbt"
        ),
        render_config=RenderConfig(load_method=LoadMode.DBT_LS),
        operator_args={"pool": "snowflake_writers"},
    )


ga_transform()
