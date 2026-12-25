"""Explicit schemas and the column contract (docs/DATA_CONTRACTS.md)."""

from __future__ import annotations

from pyspark.sql import types as T

EVENT_SCHEMA = T.StructType(
    [
        T.StructField(
            "meta",
            T.StructType(
                [
                    T.StructField("id", T.StringType()),
                    T.StructField("dt", T.StringType()),
                    T.StructField("domain", T.StringType()),
                ]
            ),
        ),
        T.StructField("wiki", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("namespace", T.IntegerType()),
        T.StructField("title", T.StringType()),
        T.StructField("user", T.StringType()),
        T.StructField("bot", T.BooleanType()),
        T.StructField("minor", T.BooleanType()),
        T.StructField(
            "length",
            T.StructType(
                [T.StructField("old", T.IntegerType()), T.StructField("new", T.IntegerType())]
            ),
        ),
        T.StructField(
            "revision",
            T.StructType([T.StructField("old", T.LongType()), T.StructField("new", T.LongType())]),
        ),
        T.StructField("comment", T.StringType()),
    ]
)

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("raw_value", T.StringType()),
        T.StructField("kafka_key", T.StringType()),
        T.StructField("kafka_topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("kafka_timestamp", T.TimestampType()),
        T.StructField("ingested_at", T.TimestampType()),
        T.StructField("ingest_date", T.DateType()),
        T.StructField("ingest_hour", T.IntegerType()),
    ]
)

REQUIRED_FIELDS = (
    "meta.id",
    "meta.dt",
    "meta.domain",
    "wiki",
    "type",
    "namespace",
    "title",
    "user",
    "bot",
)

ALLOWED_TYPES = ("edit", "new", "log", "categorize")

SILVER_COLUMNS = (
    "event_id",
    "event_ts",
    "event_date",
    "event_hour",
    "wiki",
    "domain",
    "change_type",
    "namespace",
    "title",
    "user_name",
    "is_bot",
    "is_anonymous",
    "is_minor",
    "bytes_old",
    "bytes_new",
    "bytes_delta",
    "rev_old",
    "rev_new",
    "comment",
    "is_revert",
    "processed_at",
)
