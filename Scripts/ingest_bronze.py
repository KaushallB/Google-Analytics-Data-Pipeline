
import os
import uuid
from pathlib import Path


import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

# Source file
PARQUET_FILE = Path(os.getenv("SOURCE_FILE_PATH"))

# Snowflake configuration
DATABASE = "ETL_DB"
SCHEMA = "BRONZE"
WAREHOUSE = "ETL_WH"
STAGE = "GA_BRONZE_STAGE"
TABLE = "ETL_RAW"

# Generate a unique ID for this ingestion run
BATCH_ID = str(uuid.uuid4())


def main():
    if not PARQUET_FILE.exists():
        raise FileNotFoundError(f"File not found: {PARQUET_FILE}")

    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=WAREHOUSE,
        database=DATABASE,
        schema=SCHEMA,
    )

    try:
        cursor = conn.cursor()

        # Step 1: Upload Parquet file to Snowflake stage
        put_sql = f"""
            PUT file://{PARQUET_FILE.as_posix()}
            @{STAGE}
            AUTO_COMPRESS = FALSE
            OVERWRITE = TRUE
        """

        print("Uploading Parquet file...")
        cursor.execute(put_sql)

        for result in cursor.fetchall():
            print(result)

        # Step 2: Load Parquet records into Bronze table
        copy_sql = f"""
            COPY INTO {TABLE}
            (
                RAW_DATA,
                _INGESTED_AT,
                _SOURCE_TABLE,
                _BATCH_ID
            )
            FROM (
                SELECT
                    $1,
                    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ,
                    'GA_SESSIONS',
                    '{BATCH_ID}'
                FROM @{STAGE}/ga_sessions.parquet
            )
            FILE_FORMAT = (
                TYPE = PARQUET
                USE_LOGICAL_TYPE = TRUE
            )
            MATCH_BY_COLUMN_NAME = NONE
            ON_ERROR = ABORT_STATEMENT
        """

        print("Loading data into Bronze...")
        cursor.execute(copy_sql)

        for result in cursor.fetchall():
            print(result)

        # Step 3: Verify loaded records
        cursor.execute(f"""
            SELECT COUNT(*)
            FROM {TABLE}
            WHERE _BATCH_ID = '{BATCH_ID}'
        """)

        count = cursor.fetchone()[0]
        print(f"Records loaded in this batch: {count}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
