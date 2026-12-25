"""Streaming job: Kafka -> bronze + dead-letter topic, and Kafka -> silver preview.

Two independent queries, each with its own checkpoint. Both write through foreachBatch and not
through the built-in file sink, whose _spark_metadata log would make later batch overwrites of the
same directory invisible to Spark (ADR-010).
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lib.config import Config
from lib.io import build_session
from lib.logging import log
from lib.parse import dlq_messages, parse_events, valid_events
from lib.transform import finalize, to_silver

SERVICE = "spark-stream"


def read_raw(spark: SparkSession, config: Config) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic_raw)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
        .load()
        .select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def write_bronze(batch: DataFrame, config: Config) -> None:
    (
        batch.withColumn("ingested_at", F.current_timestamp())
        .withColumn("ingest_date", F.to_date("kafka_timestamp"))
        .withColumn("ingest_hour", F.hour("kafka_timestamp"))
        .coalesce(1)
        .write.mode("append")
        .partitionBy("ingest_date", "ingest_hour")
        .parquet(config.bronze_path)
    )


def write_dlq(parsed: DataFrame, config: Config) -> None:
    (
        dlq_messages(parsed)
        .write.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("topic", config.topic_dlq)
        .save()
    )


def process_bronze_batch(batch: DataFrame, batch_id: int, config: Config) -> None:
    """Bronze first: whatever happens later, the raw message is already safe."""
    started = time.monotonic()
    batch.persist()
    try:
        write_bronze(batch, config)
        parsed = parse_events(batch)
        stats = parsed.agg(
            F.count("*").alias("rows"),
            F.count("error_reason").alias("invalid"),
            F.count_if("is_canary").alias("dropped"),
            F.max("kafka_timestamp").cast("double").alias("newest"),
        ).first()
        if stats["invalid"]:
            write_dlq(parsed, config)
        log(
            SERVICE,
            "INFO",
            "bronze_batch",
            batch_id=batch_id,
            rows=stats["rows"],
            valid=stats["rows"] - stats["invalid"] - stats["dropped"],
            invalid=stats["invalid"],
            dropped=stats["dropped"],
            lag_seconds=round(time.time() - stats["newest"], 1) if stats["newest"] else None,
            duration_seconds=round(time.monotonic() - started, 2),
        )
    finally:
        batch.unpersist()


def process_silver_batch(batch: DataFrame, batch_id: int, config: Config) -> None:
    started = time.monotonic()
    batch.persist()
    try:
        rows = batch.count()
        if rows:
            (
                finalize(batch)
                .coalesce(1)
                .sortWithinPartitions("event_date", "wiki", "event_ts")
                .write.mode("append")
                .partitionBy("event_date")
                .parquet(config.silver_path)
            )
        log(
            SERVICE,
            "INFO",
            "silver_batch",
            batch_id=batch_id,
            rows=rows,
            duration_seconds=round(time.monotonic() - started, 2),
        )
    finally:
        batch.unpersist()


def silver_stream(raw: DataFrame, config: Config) -> DataFrame:
    return (
        to_silver(valid_events(parse_events(raw)), config.anon_salt)
        .withWatermark("event_ts", f"{config.watermark_minutes} minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def main() -> None:
    config = Config.from_env()
    spark = build_session("stream_recentchange", config)
    spark.sparkContext.setLogLevel("WARN")
    # State store partitions. Fixed for the lifetime of the silver checkpoint.
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    raw = read_raw(spark, config)
    trigger = f"{config.trigger_seconds} seconds"
    (
        raw.writeStream.queryName("bronze")
        .foreachBatch(lambda df, batch_id: process_bronze_batch(df, batch_id, config))
        .option("checkpointLocation", config.checkpoint_path("bronze"))
        .trigger(processingTime=trigger)
        .start()
    )
    (
        silver_stream(raw, config)
        .writeStream.queryName("silver")
        .foreachBatch(lambda df, batch_id: process_silver_batch(df, batch_id, config))
        .option("checkpointLocation", config.checkpoint_path("silver"))
        .trigger(processingTime=trigger)
        .start()
    )
    log(SERVICE, "INFO", "started", trigger=trigger, lake=config.lake_root)
    # If either query fails the process exits and Docker restarts it from the checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
