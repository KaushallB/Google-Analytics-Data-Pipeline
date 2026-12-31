import argparse
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import load_dotenv
from minio import Minio

load_dotenv()


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload the GA Parquet file to MinIO.")
    parser.add_argument(
        "file",
        nargs="?",
        default=os.getenv("SOURCE_FILE_PATH", "Data/ga_sessions.parquet"),
        type=Path,
    )
    args = parser.parse_args()
    if not args.file.is_file():
        raise FileNotFoundError(f"Source Parquet file does not exist: {args.file}")

    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    parsed_endpoint = urlsplit(
        endpoint if "://" in endpoint else f"http://{endpoint}"
    )
    client = Minio(
        parsed_endpoint.netloc,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=parsed_endpoint.scheme == "https",
    )

    bucket = os.getenv("SOURCE_BUCKET", "ga-source")
    object_name = os.getenv("SOURCE_OBJECT", "ga_sessions.parquet")
    if object_name in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.-]+", object_name):
        raise ValueError("SOURCE_OBJECT must be a simple file name.")
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    result = client.fput_object(
        bucket,
        object_name,
        str(args.file.resolve()),
        content_type="application/vnd.apache.parquet",
    )
    print(f"Uploaded {args.file} to {bucket}/{object_name} ({result.etag})")


if __name__ == "__main__":
    main()
