from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession

from lib.config import Config
from lib.schemas import BRONZE_SCHEMA


@pytest.fixture(scope="session")
def spark():
    # Workers must run the same Python as the driver, whatever `python3` is on the PATH.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def config(tmp_path) -> Config:
    return Config.from_env(
        {
            "S3_ENDPOINT": "x",
            "S3_ACCESS_KEY": "x",
            "S3_SECRET_KEY": "x",
            "ANON_HASH_SALT": "pepper",
            "LAKE_ROOT": str(tmp_path),
        }
    )


def event(event_id: str = "id-1", dt: str = "2026-12-20T10:00:00Z", **overrides) -> dict:
    base = {
        "meta": {"id": event_id, "dt": dt, "domain": "sr.wikipedia.org"},
        "wiki": "srwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Novi Sad",
        "user": "Ana",
        "bot": False,
        "minor": True,
        "length": {"old": 100, "new": 130},
        "revision": {"old": 1, "new": 2},
        "comment": "typo",
    }
    return {**base, **overrides}


@pytest.fixture
def bronze_df(spark):
    """Build a bronze DataFrame from dicts or raw strings; offsets follow the list order."""

    def build(
        events: list, ingested: datetime = datetime(2026, 12, 20, 10, 1, tzinfo=UTC), start=0
    ):
        rows = [
            (
                e if isinstance(e, str) else json.dumps(e),
                "srwiki",
                "wiki.recentchange.raw",
                0,
                start + offset,
                ingested,
                ingested,
                ingested.date(),
                ingested.hour,
            )
            for offset, e in enumerate(events)
        ]
        return spark.createDataFrame(rows, BRONZE_SCHEMA)

    return build
