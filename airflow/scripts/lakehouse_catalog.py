import os

from pyiceberg.catalog import load_catalog

from postgres_config import postgres_user


def load_iceberg_catalog():
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    return load_catalog(
        "default",
        **{
            "type": "rest",
            "uri": os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
            "warehouse": "s3://warehouse/",
            "s3.endpoint": endpoint,
            "s3.access-key-id": os.environ["MINIO_ROOT_USER"],
            "s3.secret-access-key": os.environ["MINIO_ROOT_PASSWORD"],
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )
