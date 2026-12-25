"""DuckDB connection to the lake for the operational scripts (runs in the Airflow container)."""

from __future__ import annotations

import os

import duckdb

LAKE = f"s3://{os.environ.get('S3_BUCKET', 'lakehouse')}"
BRONZE = f"{LAKE}/bronze/recentchange"
SILVER = f"{LAKE}/silver/recentchange"


def connect() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("load httpfs")
    connection.execute(
        f"""
        create secret (
            type s3,
            key_id '{os.environ["S3_ACCESS_KEY"]}',
            secret '{os.environ["S3_SECRET_KEY"]}',
            region '{os.environ.get("S3_REGION", "us-east-1")}',
            endpoint '{os.environ["S3_ENDPOINT"].removeprefix("http://")}',
            url_style 'path',
            use_ssl false
        )
        """
    )
    return connection


def partitions(connection: duckdb.DuckDBPyConnection, root: str, key: str) -> dict[str, int]:
    """Partition value -> number of Parquet files, sorted by value."""
    rows = connection.execute(
        f"""
        select regexp_extract(file, '{key}=([0-9-]+)', 1) as part, count(*)
        from glob('{root}/**/*.parquet') group by 1 order by 1
        """
    ).fetchall()
    return dict(rows)
