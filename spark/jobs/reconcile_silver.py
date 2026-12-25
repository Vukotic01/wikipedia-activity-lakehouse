"""Rebuild silver partitions from bronze: full dedup, late events included, overwrite in place.

Usage: spark-submit reconcile_silver.py --date 2026-12-24 [--end-date 2026-12-26]
"""

from __future__ import annotations

import argparse
import math
import time
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lib.config import Config
from lib.io import Storage, build_session, count_and_checksum, read_bronze
from lib.logging import log
from lib.parse import parse_events, valid_events
from lib.schemas import SILVER_COLUMNS
from lib.transform import deduplicate, finalize, to_silver

SERVICE = "reconcile-silver"
CONTENT_COLUMNS = [column for column in SILVER_COLUMNS if column != "processed_at"]


def reconcile(spark: SparkSession, config: Config, day: date) -> tuple[int, int]:
    """Overwrite silver event_date=day. Returns (row count, content checksum)."""
    started = time.monotonic()
    # Late events of `day` can arrive during the next day, hence two ingest dates.
    bronze = read_bronze(spark, config.bronze_path, day, day + timedelta(days=1))
    silver = deduplicate(
        to_silver(valid_events(parse_events(bronze)), config.anon_salt).where(
            F.col("event_date") == F.lit(day)
        )
    )
    silver = finalize(silver).persist()
    try:
        rows, checksum = count_and_checksum(silver, CONTENT_COLUMNS)
        if rows == 0:
            # Overwriting with nothing would keep the old files, so say it out loud.
            log(SERVICE, "WARN", "no_bronze_rows", date=day)
            return 0, 0
        files = math.ceil(rows / config.silver_rows_per_file)
        (
            silver.repartitionByRange(files, "wiki", "event_ts")
            .sortWithinPartitions("wiki", "event_ts")
            .write.mode("overwrite")
            .partitionBy("event_date")
            .parquet(config.silver_path)
        )
    finally:
        silver.unpersist()
    log(
        SERVICE,
        "INFO",
        "partition_rebuilt",
        date=day,
        rows=rows,
        checksum=checksum,
        files=Storage(spark).count_parquet_files(f"{config.silver_path}/event_date={day}"),
        duration_seconds=round(time.monotonic() - started, 2),
    )
    return rows, checksum


def parse_args(argv: list[str] | None = None, today: date | None = None) -> list[date]:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat)
    args = parser.parse_args(argv)
    end = args.end_date or args.date
    today = today or datetime.now(UTC).date()
    if end < args.date:
        parser.error("--end-date is before --date")
    if end >= today:
        parser.error("only finished UTC days: the stream is still writing today's partition")
    return [args.date + timedelta(days=n) for n in range((end - args.date).days + 1)]


def main() -> None:
    days = parse_args()
    config = Config.from_env()
    spark = build_session("reconcile_silver", config)
    spark.sparkContext.setLogLevel("WARN")
    for day in days:
        reconcile(spark, config, day)
    spark.stop()


if __name__ == "__main__":
    main()
