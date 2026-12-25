"""The streaming logic with a file source instead of Kafka: same functions, no broker."""

from __future__ import annotations

import pytest
import stream_recentchange as job
from conftest import event

from lib.schemas import BRONZE_SCHEMA

pytestmark = pytest.mark.spark


def test_stream_writes_bronze_dlq_and_deduplicated_silver(
    spark, config, bronze_df, tmp_path, monkeypatch
):
    source = str(tmp_path / "source")
    bronze_df([event("a"), event("a"), event("b"), "broken"]).write.parquet(source)
    rejected: list[str] = []
    monkeypatch.setattr(
        job,
        "write_dlq",
        lambda parsed, _: rejected.extend(r["value"] for r in job.dlq_messages(parsed).collect()),
    )
    raw = (
        spark.readStream.schema(BRONZE_SCHEMA)
        .parquet(source)
        .drop("ingested_at", "ingest_date", "ingest_hour")
    )

    def run_once() -> None:
        for stream, handler, name in (
            (raw, job.process_bronze_batch, "bronze"),
            (job.silver_stream(raw, config), job.process_silver_batch, "silver"),
        ):
            query = (
                stream.writeStream.foreachBatch(lambda df, i, h=handler: h(df, i, config))
                .option("checkpointLocation", config.checkpoint_path(name))
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()

    run_once()
    run_once()  # restart from the checkpoint: nothing is processed twice
    assert spark.read.parquet(config.bronze_path).count() == 4
    silver = spark.read.parquet(config.silver_path)
    assert sorted(r["event_id"] for r in silver.collect()) == ["a", "b"]
    assert len(rejected) == 1
