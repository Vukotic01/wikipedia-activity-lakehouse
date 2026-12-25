"""Raw Kafka message -> parsed struct + validation result. Shared by stream and batch."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lib.schemas import ALLOWED_TYPES, EVENT_SCHEMA, REQUIRED_FIELDS


def error_reason() -> Column:
    """First violated rule, or null for a valid event. Codes: DATA_CONTRACTS.md §1."""
    event_ts = F.col("event_ts")
    rules = [
        F.when(F.get_json_object("raw_value", "$").isNull(), F.lit("INVALID_JSON")),
        *[
            F.when(F.col(f"e.{path}").isNull(), F.lit(f"MISSING_FIELD:{path}"))
            for path in REQUIRED_FIELDS
        ],
        # Compared with the broker timestamp, not now(): replaying old bronze must give the
        # same verdict every time.
        F.when(
            event_ts.isNull() | (event_ts > F.col("kafka_timestamp") + F.expr("interval 1 hour")),
            F.lit("BAD_TIMESTAMP"),
        ),
        F.when(~F.col("e.type").isin(*ALLOWED_TYPES), F.lit("BAD_TYPE")),
        F.when(F.trim("e.title") == "", F.lit("EMPTY_TITLE")),
        F.when((F.col("e.length.old") < 0) | (F.col("e.length.new") < 0), F.lit("NEGATIVE_LENGTH")),
    ]
    return F.coalesce(*rules)


def parse_events(raw: DataFrame) -> DataFrame:
    """Add `e` (parsed struct), `event_ts`, `is_canary` and `error_reason` to raw messages."""
    return (
        raw.withColumn("e", F.from_json("raw_value", EVENT_SCHEMA))
        .withColumn("event_ts", F.col("e.meta.dt").cast("timestamp"))
        .withColumn("is_canary", F.col("e.meta.domain").eqNullSafe("canary"))
        .withColumn("error_reason", F.when(~F.col("is_canary"), error_reason()))
    )


def valid_events(parsed: DataFrame) -> DataFrame:
    return parsed.where(~F.col("is_canary") & F.col("error_reason").isNull())


def dlq_messages(parsed: DataFrame) -> DataFrame:
    """Invalid events as Kafka key/value pairs for the dead-letter topic."""
    return parsed.where(F.col("error_reason").isNotNull()).select(
        F.col("kafka_key").alias("key"),
        F.to_json(
            F.struct(
                "error_reason",
                "raw_value",
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                F.current_timestamp().alias("detected_at"),
            )
        ).alias("value"),
    )
