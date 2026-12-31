import argparse
import os
from datetime import date

import snowflake.connector

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField,
    StringType,
    DateType,
    TimestampType,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform
from pyiceberg.expressions import EqualTo


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = date.fromisoformat(args.load_date)
table_identifier = "ga_analytics.ga_sessions_bronze"

# --------------------------------------------------
# 2. Extract one day from Snowflake
# --------------------------------------------------

connection = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    password=os.environ["SNOWFLAKE_PASSWORD"],
    warehouse="ETL_WH",
    database="ETL_DB",
    schema="BRONZE",
    role=os.getenv("SNOWFLAKE_ROLE"),
)

try:
    cursor = connection.cursor()

    query = """
        SELECT
            RAW_DATA::STRING AS RAW_DATA,
            _INGESTED_AT::TIMESTAMP_NTZ(6) AS _INGESTED_AT,
            _SOURCE_TABLE,
            _BATCH_ID,
            TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') AS SESSION_DATE
        FROM ETL_DB.BRONZE.ETL_RAW
        WHERE TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') = %s
    """

    cursor.execute(query, (load_date,))
    arrow_table = cursor.fetch_arrow_all()
    cursor.close()

finally:
    connection.close()

source_count = arrow_table.num_rows

print(f"Extracted {source_count} sessions for {load_date}")


# --------------------------------------------------
# 3. Connect to Iceberg REST catalog
# --------------------------------------------------

catalog = load_catalog(
    "default",
    **{
        "type": "rest",
        "uri": "http://iceberg-rest:8181",
        "warehouse": "s3://warehouse/",
        "s3.endpoint": "http://minio:9000",
        "s3.access-key-id": os.environ["MINIO_ROOT_USER"],
        "s3.secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
    },
)


# --------------------------------------------------
# 4. Create Bronze Iceberg table if necessary
# --------------------------------------------------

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

if catalog.table_exists(table_identifier):
    table = catalog.load_table(table_identifier)
    print("Existing Bronze table found.")
else:
    table = catalog.create_table(
        identifier=table_identifier,
        schema=schema,
        partition_spec=partition_spec,
    )
    print("Bronze Iceberg table created.")


# --------------------------------------------------
# 5. Replace only the requested date
# --------------------------------------------------

if source_count > 0:
    table.overwrite(
        arrow_table,
        overwrite_filter=EqualTo("SESSION_DATE", load_date),
    )


# --------------------------------------------------
# 6. Validate loaded data
# --------------------------------------------------

loaded_count = table.scan(
    row_filter=EqualTo("SESSION_DATE", load_date)
).to_arrow().num_rows

print("Source rows:", source_count)
print("Iceberg rows:", loaded_count)

if source_count != loaded_count:
    raise RuntimeError("Source and Iceberg row counts do not match!")

print("Bronze ingestion successful!")
