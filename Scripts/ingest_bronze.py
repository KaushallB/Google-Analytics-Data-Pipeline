import argparse
import os
import re
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import snowflake.connector
from minio import Minio


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Required environment variable {name} is not set.")
    return value


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load one logical session date from MinIO into Snowflake Bronze."
    )
    parser.add_argument("--load-date", required=True, type=date.fromisoformat)
    parser.add_argument("--run-started-at", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    run_started_at = datetime.fromisoformat(
        args.run_started_at.replace("Z", "+00:00")
    )
    if run_started_at.tzinfo is None:
        raise ValueError("--run-started-at must include a timezone.")
    args.run_started_at = run_started_at.astimezone(timezone.utc).replace(tzinfo=None)
    return args


def connect_minio() -> Minio:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    parsed_endpoint = urlsplit(
        endpoint if "://" in endpoint else f"http://{endpoint}"
    )
    return Minio(
        parsed_endpoint.netloc,
        access_key=required_env("MINIO_ROOT_USER"),
        secret_key=required_env("MINIO_ROOT_PASSWORD"),
        secure=parsed_endpoint.scheme == "https",
    )


def connect_snowflake():
    return snowflake.connector.connect(
        account=required_env("SNOWFLAKE_ACCOUNT"),
        user=required_env("SNOWFLAKE_USER"),
        password=required_env("SNOWFLAKE_PASSWORD"),
        role=os.getenv("SNOWFLAKE_ROLE") or None,
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ETL_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ETL_DB"),
        schema="BRONZE",
    )


def ensure_file_staged(cursor, database: str, bucket: str, object_name: str) -> None:
    stage = f"@{database}.BRONZE.GA_BRONZE_STAGE"
    cursor.execute(f"LIST {stage}")
    if any(
        str(row[0]).casefold().endswith(f"/{object_name}".casefold())
        for row in cursor.fetchall()
    ):
        return

    with tempfile.TemporaryDirectory() as temp_dir:
        local_file = Path(temp_dir) / object_name
        connect_minio().fget_object(bucket, object_name, str(local_file))
        cursor.execute(
            f"PUT '{local_file.as_uri()}' {stage} "
            "AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
        )


def run(args: argparse.Namespace) -> None:
    database = os.getenv("SNOWFLAKE_DATABASE", "ETL_DB").upper()
    object_name = os.getenv("SOURCE_OBJECT", "ga_sessions.parquet")
    bucket = os.getenv("SOURCE_BUCKET", "ga-source")
    if not re.fullmatch(r"[A-Z_][A-Z0-9_$]*", database):
        raise ValueError("SNOWFLAKE_DATABASE must be a valid Snowflake identifier.")
    if object_name in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.-]+", object_name):
        raise ValueError("SOURCE_OBJECT must be a simple file name.")

    connection = connect_snowflake()
    try:
        with connection.cursor() as cursor:
            ensure_file_staged(cursor, database, bucket, object_name)
            cursor.execute("CREATE TEMPORARY TABLE GA_SESSIONS_LOAD (RAW_DATA VARIANT)")
            cursor.execute(
                f"""
                INSERT INTO GA_SESSIONS_LOAD (RAW_DATA)
                SELECT $1
                FROM @{database}.BRONZE.GA_BRONZE_STAGE/{object_name}
                    (FILE_FORMAT => '{database}.BRONZE.GA_PARQUET_FORMAT')
                WHERE TRY_TO_DATE($1:date::VARCHAR, 'YYYYMMDD') = %s
                """,
                (args.load_date,),
            )
            cursor.execute("SELECT COUNT(*) FROM GA_SESSIONS_LOAD")
            source_count = cursor.fetchone()[0]
            if source_count == 0:
                raise RuntimeError(
                    f"No sessions found for {args.load_date} in "
                    f"{bucket}/{object_name}."
                )

            cursor.execute("BEGIN")
            try:
                cursor.execute(
                    f"""
                    DELETE FROM {database}.BRONZE.GA_SESSIONS_RAW
                    WHERE SESSION_DATE = %s
                    """,
                    (args.load_date,),
                )
                cursor.execute(
                    f"""
                    INSERT INTO {database}.BRONZE.GA_SESSIONS_RAW
                        (RAW_DATA, SESSION_DATE, _INGESTED_AT, _SOURCE_FILE, _BATCH_ID)
                    SELECT RAW_DATA, %s, %s, %s, %s
                    FROM GA_SESSIONS_LOAD
                    """,
                    (
                        args.load_date,
                        args.run_started_at,
                        object_name,
                        args.run_id,
                    ),
                )
                cursor.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {database}.BRONZE.GA_SESSIONS_RAW
                    WHERE SESSION_DATE = %s
                    """,
                    (args.load_date,),
                )
                loaded_count = cursor.fetchone()[0]
                if source_count != loaded_count:
                    raise RuntimeError(
                        f"Row count mismatch for {args.load_date}: "
                        f"source={source_count}, loaded={loaded_count}."
                    )

                cursor.execute(
                    f"DELETE FROM {database}.BRONZE.GA_INGEST_AUDIT "
                    "WHERE RUN_ID = %s",
                    (args.run_id,),
                )
                cursor.execute(
                    f"""
                    INSERT INTO {database}.BRONZE.GA_INGEST_AUDIT
                        (BATCH_ID, RUN_ID, LOAD_DATE, RUN_STARTED_AT, SOURCE_FILE,
                         SOURCE_ROW_COUNT, LOADED_ROW_COUNT, STATUS)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'SUCCESS')
                    """,
                    (
                        args.run_id,
                        args.run_id,
                        args.load_date,
                        args.run_started_at,
                        object_name,
                        source_count,
                        loaded_count,
                    ),
                )
                connection.commit()
            except Exception:
                connection.rollback()
                raise
    finally:
        connection.close()

    print(
        f"Loaded {loaded_count} rows for {args.load_date} "
        f"from {bucket}/{object_name} (run_id={args.run_id})."
    )


if __name__ == "__main__":
    run(parse_args())
