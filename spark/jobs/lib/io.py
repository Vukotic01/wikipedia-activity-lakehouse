"""Spark session, Hadoop filesystem helpers and content checksums."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from lib.config import Config
from lib.schemas import BRONZE_SCHEMA


def build_session(app_name: str, config: Config) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", config.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", config.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", config.s3_secret_key)
        .getOrCreate()
    )


class Storage:
    """Few filesystem calls through Hadoop, so they work for s3a:// and for local test paths."""

    def __init__(self, spark: SparkSession) -> None:
        self._jvm = spark._jvm
        self._conf = spark._jsc.hadoopConfiguration()

    def _resolve(self, path: str):
        jpath = self._jvm.org.apache.hadoop.fs.Path(path)
        return jpath.getFileSystem(self._conf), jpath

    def exists(self, path: str) -> bool:
        fs, jpath = self._resolve(path)
        return fs.exists(jpath)

    def delete(self, path: str) -> None:
        fs, jpath = self._resolve(path)
        fs.delete(jpath, True)

    def touch(self, path: str) -> None:
        fs, jpath = self._resolve(path)
        fs.create(jpath, True).close()

    def count_parquet_files(self, path: str) -> int:
        fs, jpath = self._resolve(path)
        if not fs.exists(jpath):
            return 0
        files = fs.listFiles(jpath, True)
        count = 0
        while files.hasNext():
            count += files.next().getPath().getName().endswith(".parquet")
        return count


def read_bronze(spark: SparkSession, path: str, start: date, end: date) -> DataFrame:
    """Bronze rows with start <= ingest_date <= end (partition pruning)."""
    try:
        bronze = spark.read.schema(BRONZE_SCHEMA).parquet(path)
    except AnalysisException as exc:
        raise FileNotFoundError(f"No bronze data at {path}; has the stream run yet?") from exc
    return bronze.where(F.col("ingest_date").between(F.lit(start), F.lit(end)))


def count_and_checksum(df: DataFrame, columns: Sequence[str]) -> tuple[int, int]:
    """Row count and an order-independent checksum of the given columns."""
    row = (
        df.select(F.xxhash64(*columns).cast("decimal(38,0)").alias("h"))
        .agg(F.count("*").alias("n"), F.sum("h").alias("checksum"))
        .first()
    )
    return row["n"], int(row["checksum"] or 0)
