"""Settings shared by the streaming and batch jobs."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    lake_root: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    anon_salt: str
    bootstrap_servers: str
    topic_raw: str
    topic_dlq: str
    trigger_seconds: int
    watermark_minutes: int
    max_offsets_per_trigger: int
    silver_rows_per_file: int

    @property
    def bronze_path(self) -> str:
        return f"{self.lake_root}/bronze/recentchange"

    @property
    def silver_path(self) -> str:
        return f"{self.lake_root}/silver/recentchange"

    def checkpoint_path(self, query: str) -> str:
        return f"{self.lake_root}/_checkpoints/stream_recentchange/{query}"

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Config:
        required = ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY", "ANON_HASH_SALT")
        missing = [name for name in required if not env.get(name)]
        if missing:
            raise ValueError(f"Missing environment variables: {', '.join(missing)}")
        return cls(
            lake_root=env.get("LAKE_ROOT", f"s3a://{env.get('S3_BUCKET', 'lakehouse')}"),
            s3_endpoint=env["S3_ENDPOINT"],
            s3_access_key=env["S3_ACCESS_KEY"],
            s3_secret_key=env["S3_SECRET_KEY"],
            anon_salt=env["ANON_HASH_SALT"],
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic_raw=env.get("KAFKA_TOPIC_RAW", "wiki.recentchange.raw"),
            topic_dlq=env.get("KAFKA_TOPIC_DLQ", "wiki.recentchange.dlq"),
            trigger_seconds=int(env.get("SPARK_STREAM_TRIGGER_SECONDS", "60")),
            watermark_minutes=int(env.get("SPARK_WATERMARK_MINUTES", "10")),
            max_offsets_per_trigger=int(env.get("SPARK_MAX_OFFSETS_PER_TRIGGER", "200000")),
            silver_rows_per_file=int(env.get("SILVER_ROWS_PER_FILE", "1000000")),
        )
