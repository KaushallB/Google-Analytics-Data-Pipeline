import argparse
from datetime import datetime

from duckdb_lakehouse import connect_ducklake as connect_lakehouse
from lakehouse_catalog import load_iceberg_catalog

BRONZE_TABLE = "ga_analytics.ga_sessions_bronze"


def parse_cutoff(value: str) -> datetime:
    cutoff = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if cutoff.tzinfo is None:
        raise argparse.ArgumentTypeError("The cutoff must include a timezone.")
    return cutoff


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compact DuckLake and expire old lakehouse snapshots."
    )
    parser.add_argument("--older-than", required=True, type=parse_cutoff)
    return parser.parse_args()


def maintain_ducklake(cutoff: datetime) -> None:
    connection = connect_lakehouse()
    cutoff_literal = cutoff.isoformat().replace("'", "''")
    try:
        connection.execute(
            "CALL ducklake_merge_adjacent_files('silver_gold')"
        )
        connection.execute(
            "CALL ducklake_expire_snapshots("
            f"'silver_gold', older_than => TIMESTAMPTZ '{cutoff_literal}')"
        )
        connection.execute(
            "CALL ducklake_cleanup_old_files("
            f"'silver_gold', older_than => TIMESTAMPTZ '{cutoff_literal}')"
        )
    finally:
        connection.close()


def expire_bronze_snapshots(cutoff: datetime) -> None:
    catalog = load_iceberg_catalog()
    table = catalog.load_table(BRONZE_TABLE)
    table.maintenance.expire_snapshots().older_than(cutoff).commit()


def run(cutoff: datetime) -> None:
    maintain_ducklake(cutoff)
    expire_bronze_snapshots(cutoff)
    print(f"Lakehouse maintenance completed with cutoff {cutoff.isoformat()}.")


if __name__ == "__main__":
    run(parse_args().older_than)
