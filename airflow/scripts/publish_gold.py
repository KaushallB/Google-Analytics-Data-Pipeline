import re

import duckdb

from duckdb_lakehouse import attach_serving_database, connect_ducklake

GOLD_DATABASE = "silver_gold"
GOLD_SCHEMA = "gold"
TABLE_PREFIXES = ("dim_", "fct_", "agg_")
TABLE_NAME_PATTERN = re.compile(r"(?:dim|fct|agg)_[a-z0-9_]+\Z")


def list_gold_tables(connection: duckdb.DuckDBPyConnection) -> list[str]:
    names = connection.execute(
        "SELECT table_name "
        "FROM duckdb_tables() "
        "WHERE database_name = 'silver_gold' AND schema_name = 'gold' "
        "ORDER BY table_name"
    ).fetchall()
    tables = [
        row[0]
        for row in names
        if row[0].startswith(TABLE_PREFIXES)
        and TABLE_NAME_PATTERN.fullmatch(row[0])
    ]
    if not tables:
        raise RuntimeError("No publishable Gold dimension, fact, or mart tables found.")
    return tables


def publish_table(connection: duckdb.DuckDBPyConnection, table: str) -> int:
    if not TABLE_NAME_PATTERN.fullmatch(table):
        raise ValueError(f"Unexpected Gold table name: {table}")

    staging_table = f"_{table}_staging"
    previous_table = f"_{table}_previous"
    connection.execute("CREATE SCHEMA IF NOT EXISTS serving.gold")
    connection.execute(f"DROP TABLE IF EXISTS serving.gold.{staging_table}")
    connection.execute(
        f"CREATE TABLE serving.gold.{staging_table} "
        f"AS SELECT * FROM {GOLD_DATABASE}.{GOLD_SCHEMA}.{table}"
    )

    source_count = connection.execute(
        f"SELECT COUNT(*) FROM {GOLD_DATABASE}.{GOLD_SCHEMA}.{table}"
    ).fetchone()[0]
    staged_count = connection.execute(
        f"SELECT COUNT(*) FROM serving.gold.{staging_table}"
    ).fetchone()[0]
    if source_count != staged_count:
        raise RuntimeError(
            f"Row-count mismatch for {table}: "
            f"DuckLake={source_count}, PostgreSQL staging={staged_count}"
        )

    existing_table = connection.execute(
        "SELECT 1 FROM duckdb_tables() "
        "WHERE database_name = 'serving' AND schema_name = 'gold' "
        "AND table_name = ?",
        [table],
    ).fetchone()
    connection.execute("BEGIN TRANSACTION")
    connection.execute(f"DROP TABLE IF EXISTS serving.gold.{previous_table}")
    if existing_table:
        connection.execute(
            f"ALTER TABLE serving.gold.{table} RENAME TO {previous_table}"
        )
    connection.execute(
        f"ALTER TABLE serving.gold.{staging_table} RENAME TO {table}"
    )
    connection.execute(f"DROP TABLE IF EXISTS serving.gold.{previous_table}")
    connection.execute("COMMIT")
    return source_count


def remove_stale_tables(
    connection: duckdb.DuckDBPyConnection, current_tables: set[str]
) -> None:
    published_tables = connection.execute(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = 'serving' AND schema_name = 'gold'"
    ).fetchall()
    for (table,) in published_tables:
        if TABLE_NAME_PATTERN.fullmatch(table) and table not in current_tables:
            connection.execute(f"DROP TABLE serving.gold.{table}")


def run() -> None:
    connection = connect_ducklake()
    try:
        attach_serving_database(connection)
        tables = list_gold_tables(connection)
        counts = {table: publish_table(connection, table) for table in tables}
        remove_stale_tables(connection, set(tables))
    finally:
        connection.close()

    for table, row_count in counts.items():
        print(f"Published serving.gold.{table}: {row_count} rows")


if __name__ == "__main__":
    run()
