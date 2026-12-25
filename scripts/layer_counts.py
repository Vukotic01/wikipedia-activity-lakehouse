"""Print row counts per layer for the latest date. Part of `make status`."""

from __future__ import annotations

import os

import duckdb
from lake import BRONZE, SILVER, connect, partitions


def main() -> None:
    lake = connect()
    for name, root, key in (
        ("bronze", BRONZE, "ingest_date"),
        ("silver", SILVER, "event_date"),
    ):
        parts = partitions(lake, root, key)
        if not parts:
            print(f"{name:<7} no data yet")
            continue
        latest = max(parts)
        rows = lake.execute(
            f"select count(*) from read_parquet('{root}/{key}={latest}/**/*.parquet')"
        ).fetchone()[0]
        print(f"{name:<7} {latest}  rows={rows:,}  files={parts[latest]}")

    serving = os.environ["WAREHOUSE_SERVING_PATH"]
    if not os.path.exists(serving):
        print("gold    not published yet")
        return
    with duckdb.connect(serving, read_only=True) as warehouse:
        latest, rows = warehouse.execute(
            "select event_date, count(*) from fct_changes group by 1 order by 1 desc limit 1"
        ).fetchone() or ("-", 0)
        print(f"gold    {latest}  rows={rows:,}")


if __name__ == "__main__":
    main()
