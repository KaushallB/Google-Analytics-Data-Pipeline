
from pathlib import Path
import yaml
import snowflake.connector

# Load existing dbt Snowflake credentials
profile_path = Path.home() / ".dbt" / "profiles.yml"

with open(profile_path, "r") as file:
    profiles = yaml.safe_load(file)

config = profiles["ga_analytics"]["outputs"]["dev"]

# Date to ingest (Airflow logical date will replace this later)
load_date = "2016-08-01"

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
        SELECT
            RAW_DATA::STRING AS RAW_DATA,
            TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') AS SESSION_DATE
        FROM ETL_DB.BRONZE.ETL_RAW
        WHERE TRY_TO_DATE(RAW_DATA:date::STRING, 'YYYYMMDD') = TO_DATE(%s)
    """

    cursor.execute(query, (load_date,))

    # Fetch results directly as a PyArrow table
    arrow_table = cursor.fetch_arrow_all()

    print("Extraction successful!")
    print("Requested date:", load_date)
    print("Rows extracted:", arrow_table.num_rows)
    print("Arrow schema:")
    print(arrow_table.schema)

    if arrow_table.num_rows > 0:
        print("First record:")
        print(arrow_table.slice(0, 1).to_pylist())

    cursor.close()

finally:
    connection.close()
