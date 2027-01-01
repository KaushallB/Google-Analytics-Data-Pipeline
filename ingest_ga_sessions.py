
from pathlib import Path
from datetime import date
import yaml
import snowflake.connector
import pyarrow as pa

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, DateType, TimestampType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform
from pyiceberg.expressions import EqualTo


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

load_date = "2016-08-01"
table_identifier = "ga_analytics.ga_sessions_bronze"

# Read Snowflake credentials from existing dbt profile
profile_path = Path.home() / ".dbt" / "profiles.yml"

with open(profile_path, "r") as file:
    profiles = yaml.safe_load(file)

config = profiles["ga_analytics"]["outputs"]["dev"]


# --------------------------------------------------
# 2. Extract one day from Snowflake
# --------------------------------------------------

connection = snowflake.connector.connect(
    account=config["account"],
    user=config["user"],
    password=config["password"],
    warehouse=config["warehouse"],
    database=config["database"],
    schema=config["schema"],
    role=config.get("role"),
)

try:
    cursor = connection.cursor()

    query = """
            SELECT RAW_DATA::STRING AS RAW_DATA, _INGESTED_AT::TIMESTAMP_NTZ(6) AS _INGESTED_AT, _SOURCE_TABLE, \
                   _BATCH_ID, \
                   TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') AS SESSION_DATE
            FROM ETL_DB.BRONZE.ETL_RAW
            WHERE TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') = TO_DATE(%s) \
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
        "uri": "http://localhost:8181",
        "warehouse": "s3://warehouse/",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": __import__("os").environ["MINIO_ROOT_USER"],
        "s3.secret-access-key": __import__("os").environ["MINIO_ROOT_PASSWORD"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
    },
)


# --------------------------------------------------
# 4. Create Bronze Iceberg table if it doesn't exist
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
        overwrite_filter=EqualTo(
            "SESSION_DATE",
            date.fromisoformat(load_date),
        ),
    )

# --------------------------------------------------
# 6. Validate loaded data
# --------------------------------------------------

loaded_count = table.scan(
    row_filter=EqualTo(
        "SESSION_DATE",
        date.fromisoformat(load_date),
    )
).to_arrow().num_rows

print("Source rows:", source_count)
print("Iceberg rows:", loaded_count)

if source_count != loaded_count:
    raise RuntimeError("Source and Iceberg row counts do not match!")

print("Bronze ingestion successful!")
