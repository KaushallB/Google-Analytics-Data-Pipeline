from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="ga_sessions_ingestion",
    description="Extract GA sessions data from Snowflake and load them into Iceberg Bronze",
    start_date=datetime(2016, 8, 1),
    end_date=datetime(2017, 8, 2),
    schedule="@daily",
    catchup=True,
    tags=["ga", "snowflake", "iceberg", "bronze"],
) as dag:

    ingest_sessions = BashOperator(
        task_id="ingest_sessions",
        bash_command=("python /opt/airflow/scripts/ingest_ga_sessions.py "
            "--load-date '{{ ds }}'"
        ),
    )