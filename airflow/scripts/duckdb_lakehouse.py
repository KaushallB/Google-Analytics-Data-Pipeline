import os
from urllib.parse import urlsplit

import duckdb

from postgres_config import postgres_user

DUCKLAKE_DATA_PATH = "s3://warehouse/ga_analytics/silver_gold/"


def connect_ducklake() -> duckdb.DuckDBPyConnection:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    parsed_endpoint = urlsplit(endpoint)
    connection = duckdb.connect(
        ":memory:",
        config={
            "s3_region": "us-east-1",
            "s3_endpoint": parsed_endpoint.netloc,
            "s3_use_ssl": parsed_endpoint.scheme == "https",
            "s3_url_style": "path",
            "s3_access_key_id": os.environ["MINIO_ROOT_USER"],
            "s3_secret_access_key": os.environ["MINIO_ROOT_PASSWORD"],
        },
    )
    for extension in ("httpfs", "ducklake", "postgres"):
        connection.execute(f"INSTALL {extension}")
        connection.execute(f"LOAD {extension}")
    connection.execute(
        "ATTACH 'ducklake:postgres:dbname=ducklake host=postgres "
        f"user={postgres_user()}' AS silver_gold "
        f"(DATA_PATH '{DUCKLAKE_DATA_PATH}')"
    )
    return connection


def attach_serving_database(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    connection.execute(
        f"ATTACH 'dbname=serving host=postgres user={postgres_user()}' "
        "AS serving (TYPE postgres)"
    )
