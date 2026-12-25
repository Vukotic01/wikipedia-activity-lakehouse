"""Merge the many small bronze files of one ingest_date into one file per hour.

Object storage has no atomic directory rename, so the swap is made restartable:
  1. write the merged copy to a temporary prefix,
  2. compare row count and checksum with the original,
  3. put a _VERIFIED marker next to the copy,
  4. overwrite the original partition from the copy, then delete the copy.
A crash before 3 leaves the original untouched; after 3 the next run repeats step 4.

Usage: spark-submit compact_bronze.py --date 2026-12-23
"""

from __future__ import annotations

import argparse
import time
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession

from lib.config import Config
from lib.io import Storage, build_session, count_and_checksum, read_bronze
from lib.logging import log
from lib.schemas import BRONZE_SCHEMA

SERVICE = "compact-bronze"
COLUMNS = BRONZE_SCHEMA.fieldNames()


def _write_by_hour(df: DataFrame, path: str) -> None:
    (
        df.repartition(24, "ingest_hour")
        .sortWithinPartitions("ingest_hour", "kafka_partition", "kafka_offset")
        .write.mode("overwrite")
        .partitionBy("ingest_date", "ingest_hour")
        .parquet(path)
    )


def compact(spark: SparkSession, config: Config, day: date) -> None:
    started = time.monotonic()
    storage = Storage(spark)
    partition = f"{config.bronze_path}/ingest_date={day}"
    temp = f"{config.lake_root}/bronze/_compaction/{day}"
    marker = f"{temp}/_VERIFIED"
    files_before = storage.count_parquet_files(partition)

    if not storage.exists(marker):
        if files_before <= 24:
            log(SERVICE, "INFO", "nothing_to_do", date=day, files=files_before)
            return
        storage.delete(temp)
        original = read_bronze(spark, config.bronze_path, day, day)
        expected = count_and_checksum(original, COLUMNS)
        _write_by_hour(original, temp)
        actual = count_and_checksum(read_bronze(spark, temp, day, day), COLUMNS)
        if actual != expected:
            storage.delete(temp)
            raise RuntimeError(f"Compaction check failed for {day}: {expected} != {actual}")
        storage.touch(marker)

    _write_by_hour(read_bronze(spark, temp, day, day), config.bronze_path)
    storage.delete(temp)
    log(
        SERVICE,
        "INFO",
        "partition_compacted",
        date=day,
        files_before=files_before,
        files_after=storage.count_parquet_files(partition),
        duration_seconds=round(time.monotonic() - started, 2),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    day = parser.parse_args().date
    if day >= datetime.now(UTC).date():
        parser.error("only finished UTC days: the stream is still writing today's partition")
    config = Config.from_env()
    spark = build_session("compact_bronze", config)
    spark.sparkContext.setLogLevel("WARN")
    # Kafka timestamps can still land in yesterday's partition right after midnight; the DAG
    # therefore compacts D-2, never D-1.
    compact(spark, config, day)
    spark.stop()


if __name__ == "__main__":
    main()
