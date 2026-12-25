"""Measure the running system and print docs/benchmarks.md. Nothing here is estimated.

Runs in the Airflow container (`make benchmark`), which can reach the lake and dbt.
"""

from __future__ import annotations

import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
from lake import BRONZE, SILVER, connect, partitions  # noqa: E402

REPEATS = 5
TBD = "TBD"


def median_seconds(action: Callable[[], object]) -> float:
    durations = []
    for _ in range(REPEATS):
        started = time.perf_counter()
        action()
        durations.append(time.perf_counter() - started)
    return statistics.median(durations)


def dbt_seconds(warehouse: str, *flags: str) -> float:
    """dbt run into a scratch database, so the real warehouse is not touched."""
    started = time.perf_counter()
    subprocess.run(
        ["/opt/venvs/dbt/bin/dbt", "run", "--target", "dev", *flags],
        cwd="/opt/dbt",
        env={**os.environ, "WAREHOUSE_PATH": warehouse, "DBT_TARGET_PATH": "/tmp/bench_target"},
        check=True,
        stdout=subprocess.DEVNULL,
    )
    return time.perf_counter() - started


def main() -> None:
    lake = connect()
    today = datetime.now(UTC).date().isoformat()
    bronze_files = partitions(lake, BRONZE, "ingest_date")
    silver_files = partitions(lake, SILVER, "event_date")
    finished = [day for day in silver_files if day < today]
    if not finished:
        raise SystemExit("Needs at least one finished day of data.")
    day = finished[-1]
    results: list[tuple[str, str]] = []

    def scalar(sql: str) -> float:
        return lake.execute(sql).fetchone()[0]

    total = scalar(f"select count(*) from read_parquet('{BRONZE}/**/*.parquet')")
    results.append(("Events in bronze", f"{total:,}"))
    results.append(("Finished days in silver", str(len(finished))))

    query = "select wiki, count(*) from read_parquet({}) where event_ts::date = '{}' group by 1"
    pruned = query.format(f"'{SILVER}/event_date={day}/*.parquet'", day)
    full = query.format(f"'{SILVER}/**/*.parquet'", day)
    partition_only = median_seconds(lambda: lake.execute(pruned).fetchall())
    all_partitions = median_seconds(lambda: lake.execute(full).fetchall())
    results.append((f"Query one day ({day}), one partition", f"{partition_only:.2f} s"))
    results.append((f"Same query, all {len(silver_files)} partitions", f"{all_partitions:.2f} s"))

    if today in silver_files:
        latency = scalar(
            f"""
            select quantile_cont(epoch(processed_at::timestamp) - epoch(event_ts::timestamp), 0.95)
            from read_parquet('{SILVER}/event_date={today}/*.parquet')
            """
        )
        results.append(("Latency event -> silver, p95 (today)", f"{latency:.0f} s"))
    else:
        results.append(("Latency event -> silver, p95 (today)", TBD))

    compacted = [d for d, n in bronze_files.items() if n <= 24 and d < today]
    small = [d for d, n in bronze_files.items() if n > 24 and d < today]
    if compacted and small:
        results.append(("Bronze files per day, before compaction", str(bronze_files[small[-1]])))
        results.append(("Bronze files per day, after compaction", str(bronze_files[compacted[-1]])))
    else:
        results.append(("Bronze files per day, before / after compaction", TBD))

    with tempfile.TemporaryDirectory() as tmp:
        warehouse = f"{tmp}/bench.duckdb"
        results.append(
            ("dbt run, full refresh", f"{dbt_seconds(warehouse, '--full-refresh'):.1f} s")
        )
        results.append(("dbt run, incremental", f"{dbt_seconds(warehouse):.1f} s"))

    print("# Benchmarks\n")
    print(f"Measured by `make benchmark` on {datetime.now(UTC):%Y-%m-%d %H:%M} UTC.")
    print(
        f"Machine: {platform.machine()}, {os.cpu_count()} CPUs. Query times: median of {REPEATS}.\n"
    )
    print("| Metric | Value |\n|---|---|")
    for name, value in results:
        print(f"| {name} | {value} |")
    print("\nStream throughput (measure with `scripts/replay_load_test.py`): TBD")


if __name__ == "__main__":
    main()
