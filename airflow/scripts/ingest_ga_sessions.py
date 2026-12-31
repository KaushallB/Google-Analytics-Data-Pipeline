import argparse
import os
from datetime import date

import argparse
import os
import uuid
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.fs as pafs
import snowflake.connector
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import DateType, NestedField, StringType, TimestampType

from lakehouse_catalog import load_iceberg_catalog

TABLE_IDENTIFIER = "ga_analytics.ga_sessions_bronze"
SOURCE_TABLE = "ETL_DB.BRONZE.ETL_RAW"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Copy one Snowflake session date to Iceberg.")
    parser.add_argument("--load-date", required=True, type=date.fromisoformat)
    return parser.parse_args()


def connect_snowflake():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE") or None,
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "ETL_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "ETL_DB"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "BRONZE"),
    )


def make_bronze_table(catalog):
    schema = Schema(
        NestedField(1, "RAW_DATA", StringType(), required=False),
        NestedField(2, "_INGESTED_AT", TimestampType(), required=False),
        NestedField(3, "_SOURCE_TABLE", StringType(), required=False),
        NestedField(4, "_BATCH_ID", StringType(), required=False),
        NestedField(5, "SESSION_DATE", DateType(), required=False),
    )
    partition_spec = PartitionSpec(
        PartitionField(
            source_id=5,
            field_id=1000,
            transform=MonthTransform(),
            name="SESSION_MONTH",
        )
    )

    if ("ga_analytics",) not in catalog.list_namespaces():
        catalog.create_namespace("ga_analytics")

    if catalog.table_exists(TABLE_IDENTIFIER):
        return catalog.load_table(TABLE_IDENTIFIER)
    return catalog.create_table(
        identifier=TABLE_IDENTIFIER,
        schema=schema,
        partition_spec=partition_spec,
    )
def ensure_warehouse_bucket() -> None:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    scheme, _, host = endpoint.partition("://")
    filesystem = pafs.S3FileSystem(
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        endpoint_override=host,
        scheme=scheme or "http",
        region="us-east-1",
    )
    if filesystem.get_file_info("warehouse").type == pafs.FileType.NotFound:
        filesystem.create_dir("warehouse")


def record_audit(connection, load_date, batch_id, source_count, loaded_count, status):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS ETL_DB.BRONZE.ETL_INGEST_AUDIT (
                BATCH_ID VARCHAR NOT NULL,
                LOAD_DATE DATE NOT NULL,
                SOURCE_TABLE VARCHAR NOT NULL,
                SOURCE_ROW_COUNT NUMBER NOT NULL,
                LOADED_ROW_COUNT NUMBER NOT NULL,
                STATUS VARCHAR NOT NULL,
                AUDITED_AT TIMESTAMP_NTZ NOT NULL
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO ETL_DB.BRONZE.ETL_INGEST_AUDIT
                (BATCH_ID, LOAD_DATE, SOURCE_TABLE, SOURCE_ROW_COUNT,
                 LOADED_ROW_COUNT, STATUS, AUDITED_AT)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                batch_id,
                load_date,
                SOURCE_TABLE,
                source_count,
                loaded_count,
                status,
                datetime.now(timezone.utc).replace(tzinfo=None),
            ),
        )

def run(load_date: date) -> None:
    batch_id = str(uuid.uuid4())
    snowflake = connect_snowflake()

    try:
        with snowflake.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT
                    RAW_DATA::STRING AS RAW_DATA,
                    TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') AS SESSION_DATE
                FROM {SOURCE_TABLE}
                WHERE TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') = %s
                """,
                (load_date,),
            )
            source = cursor.fetch_arrow_all()

        source_count = source.num_rows
        loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
        arrow_table = pa.table(
            {
                "RAW_DATA": source.column("RAW_DATA"),
                "_INGESTED_AT": pa.array(
                    [loaded_at] * source_count,
                    type=pa.timestamp("us"),
                ),
                "_SOURCE_TABLE": pa.array([SOURCE_TABLE] * source_count, type=pa.string()),
                "_BATCH_ID": pa.array([batch_id] * source_count, type=pa.string()),
                "SESSION_DATE": source.column("SESSION_DATE"),
            }
        )

        ensure_warehouse_bucket()
        catalog = load_iceberg_catalog()
        table = make_bronze_table(catalog)
        date_filter = EqualTo("SESSION_DATE", load_date)
        table.overwrite(arrow_table, overwrite_filter=date_filter)

        loaded_count = table.scan(row_filter=date_filter).to_arrow().num_rows
        status = "success" if source_count == loaded_count else "failed"
        record_audit(
            snowflake,
            load_date,
            batch_id,
            source_count,
            loaded_count,
            status,
        )

        print(
            f"{status}: date={load_date} source_rows={source_count} "
            f"iceberg_rows={loaded_count} batch_id={batch_id}"
        )
        if source_count != loaded_count:
            raise RuntimeError(
                f"Row-count mismatch for {load_date}: "
                f"Snowflake={source_count}, Iceberg={loaded_count}"
            )
    finally:
        snowflake.close()


if __name__ == "__main__":
    run(parse_args().load_date)
