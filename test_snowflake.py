
from pathlib import Path
import yaml
import snowflake.connector

# Read the existing dbt profile
profile_path = Path.home() / ".dbt" / "profiles.yml"

with open(profile_path, "r") as file:
    profiles = yaml.safe_load(file)

# Get the GA Analytics development connection
config = profiles["ga_analytics"]["outputs"]["dev"]

# Connect to Snowflake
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

    cursor.execute("""
        SELECT
            COUNT(*) AS TOTAL_ROWS,
            MIN(TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD')) AS MIN_DATE,
            MAX(TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD')) AS MAX_DATE
        FROM ETL_DB.BRONZE.ETL_RAW
    """)

    result = cursor.fetchone()

    print("Snowflake connection successful!")
    print("Total rows:", result[0])
    print("Minimum date:", result[1])
    print("Maximum date:", result[2])

    cursor.close()

finally:
    connection.close()
