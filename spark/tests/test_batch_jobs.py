from __future__ import annotations

from datetime import UTC, date, datetime

import pytest
from compact_bronze import compact
from conftest import event
from reconcile_silver import parse_args, reconcile

from lib.io import Storage, count_and_checksum, read_bronze
from lib.schemas import BRONZE_SCHEMA

pytestmark = pytest.mark.spark
DAY = date(2026, 12, 20)


def append(df, config, files: int = 1) -> None:
    writer = df.repartition(files).write.mode("append").partitionBy("ingest_date", "ingest_hour")
    writer.parquet(config.bronze_path)


def silver_ids(spark, config, day: date) -> list[str]:
    df = spark.read.parquet(config.silver_path).where(f"event_date = '{day}'")
    return sorted(r["event_id"] for r in df.collect())


def test_reconcile_is_idempotent_dedups_and_captures_late_events(spark, config, bronze_df):
    append(bronze_df([event("a"), event("a"), event("b"), "broken"]), config)
    late = datetime(2026, 12, 21, 5, 0, tzinfo=UTC)
    append(
        bronze_df([event("late"), event("other", dt="2026-12-21T04:00:00Z")], late, start=10),
        config,
    )
    first = reconcile(spark, config, DAY)
    assert silver_ids(spark, config, DAY) == ["a", "b", "late"]
    assert reconcile(spark, config, DAY) == first
    assert silver_ids(spark, config, DAY) == ["a", "b", "late"]


def test_reconcile_touches_only_its_own_partition(spark, config, bronze_df):
    next_day = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
    append(bronze_df([event("a")]), config)
    append(bronze_df([event("n", dt="2026-12-21T08:00:00Z")], next_day, start=5), config)
    reconcile(spark, config, date(2026, 12, 21))
    reconcile(spark, config, DAY)
    assert silver_ids(spark, config, date(2026, 12, 21)) == ["n"]


def test_reconcile_replaces_streaming_preview(spark, config, bronze_df):
    append(bronze_df([event("a")]), config)
    reconcile(spark, config, DAY)
    preview = spark.read.parquet(config.silver_path).localCheckpoint()
    preview.write.mode("append").partitionBy("event_date").parquet(config.silver_path)
    assert silver_ids(spark, config, DAY) == ["a", "a"]
    reconcile(spark, config, DAY)
    assert silver_ids(spark, config, DAY) == ["a"]


def many_small_files(config, bronze_df) -> None:
    for n in range(30):
        append(bronze_df([event(f"e{n}")], start=n), config)


def test_compaction_reduces_files_and_keeps_content(spark, config, bronze_df):
    many_small_files(config, bronze_df)
    columns = BRONZE_SCHEMA.fieldNames()
    before = count_and_checksum(read_bronze(spark, config.bronze_path, DAY, DAY), columns)
    compact(spark, config, DAY)
    assert count_and_checksum(read_bronze(spark, config.bronze_path, DAY, DAY), columns) == before
    storage = Storage(spark)
    assert storage.count_parquet_files(config.bronze_path) == 1
    assert not storage.exists(f"{config.lake_root}/bronze/_compaction/{DAY}")


def test_compaction_resumes_after_crash_during_swap(spark, config, bronze_df):
    many_small_files(config, bronze_df)
    storage = Storage(spark)
    temp = f"{config.lake_root}/bronze/_compaction/{DAY}"
    original = read_bronze(spark, config.bronze_path, DAY, DAY)
    original.write.partitionBy("ingest_date", "ingest_hour").parquet(temp)
    storage.touch(f"{temp}/_VERIFIED")
    storage.delete(f"{config.bronze_path}/ingest_date={DAY}")  # the crash
    append(bronze_df([event("x")], datetime(2026, 12, 21, tzinfo=UTC)), config)
    compact(spark, config, DAY)
    assert read_bronze(spark, config.bronze_path, DAY, DAY).count() == 30


def test_date_range_and_unfinished_day_guard():
    days = parse_args(["--date", "2026-12-20", "--end-date", "2026-12-22"], date(2026, 12, 25))
    assert [d.day for d in days] == [20, 21, 22]
    with pytest.raises(SystemExit):
        parse_args(["--date", "2026-12-25"], date(2026, 12, 25))
