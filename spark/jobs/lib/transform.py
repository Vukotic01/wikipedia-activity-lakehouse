"""Valid events -> silver. One implementation for the streaming preview and the nightly rebuild."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lib.schemas import SILVER_COLUMNS

IPV4 = r"(?:\d{1,3}\.){3}\d{1,3}"
# MediaWiki stores IPv6 users uppercase and fully expanded (8 groups).
IPV6 = r"(?:[0-9A-Fa-f]{1,4}:){7}[0-9A-Fa-f]{1,4}"
IP_ONLY = rf"^(?:{IPV4}|{IPV6})$"
IP_ANYWHERE = rf"(?<![\w.])(?:{IPV4}|{IPV6})(?![\w:])"
# Temporary accounts replaced IPs for logged-out editors: ~2026-12345-67 (ADR-008).
TEMP_ACCOUNT = r"^~\d{4}-"
REVERT = r"(?i)\b(revert(ed)?|undid|undo|rvv?|rollback)\b"
# Special, User and User talk: the namespaces where a title can be an IP address.
IP_TITLE_NAMESPACES = (-1, 2, 3)


def mask_ips(column: Column) -> Column:
    return F.regexp_replace(column, IP_ANYWHERE, "[ip]")


def to_silver(valid: DataFrame, salt: str) -> DataFrame:
    """Silver columns plus kafka_partition/kafka_offset, which `deduplicate` needs."""
    user = F.col("e.user")
    is_ip = user.rlike(IP_ONLY)
    title = F.trim("e.title")
    ip_hash = F.substring(F.sha2(F.concat(F.lit(salt), user), 256), 1, 16)
    return valid.select(
        F.col("e.meta.id").alias("event_id"),
        F.col("event_ts"),
        F.to_date("event_ts").alias("event_date"),
        F.hour("event_ts").alias("event_hour"),
        F.col("e.wiki").alias("wiki"),
        F.col("e.meta.domain").alias("domain"),
        F.col("e.type").alias("change_type"),
        F.col("e.namespace").alias("namespace"),
        F.when(F.col("e.namespace").isin(*IP_TITLE_NAMESPACES), mask_ips(title))
        .otherwise(title)
        .alias("title"),
        F.when(is_ip, F.concat(F.lit("anon:"), ip_hash)).otherwise(user).alias("user_name"),
        F.col("e.bot").alias("is_bot"),
        (is_ip | user.rlike(TEMP_ACCOUNT)).alias("is_anonymous"),
        F.col("e.minor").alias("is_minor"),
        F.col("e.length.old").alias("bytes_old"),
        F.col("e.length.new").alias("bytes_new"),
        (F.col("e.length.new") - F.coalesce("e.length.old", F.lit(0))).alias("bytes_delta"),
        F.col("e.revision.old").alias("rev_old"),
        F.col("e.revision.new").alias("rev_new"),
        mask_ips(F.col("e.comment")).alias("comment"),
        F.coalesce(F.col("e.comment").rlike(REVERT), F.lit(False)).alias("is_revert"),
        F.current_timestamp().alias("processed_at"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
    )


def deduplicate(silver: DataFrame) -> DataFrame:
    """Batch dedup: keep the copy with the smallest Kafka position, so reruns pick the same row."""
    order = Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")
    return silver.withColumn("_rn", F.row_number().over(order)).where("_rn = 1").drop("_rn")


def finalize(silver: DataFrame) -> DataFrame:
    """Drop helper columns and fix the column order."""
    return silver.select(*SILVER_COLUMNS)
