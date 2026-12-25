"""Row count and order-independent content hash of every fact and aggregate table."""

from __future__ import annotations

import os

import duckdb


def main() -> None:
    with duckdb.connect(os.environ["WAREHOUSE_SERVING_PATH"], read_only=True) as warehouse:
        tables = warehouse.execute(
            """
            select table_name from information_schema.tables
            where table_type = 'BASE TABLE' and regexp_matches(table_name, '^(fct|agg)_')
            order by 1
            """
        ).fetchall()
        for (table,) in tables:
            rows, digest = warehouse.execute(
                f"select count(*), coalesce(bit_xor(hash(t)), 0) from {table} as t"
            ).fetchone()
            print(f"{table} rows={rows} hash={digest}")


if __name__ == "__main__":
    main()
