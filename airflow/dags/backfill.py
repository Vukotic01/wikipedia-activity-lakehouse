"""Rebuild silver and gold for a date range. Started by `make backfill START=... END=...`."""

from __future__ import annotations

from airflow.sdk import DAG, Param
from common import DEFAULT_ARGS, dbt_task, finish_with_dbt, spark_task

DATE = {"type": "string", "format": "date"}

with DAG(
    dag_id="backfill",
    description=__doc__,
    schedule=None,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "start": Param("2026-12-01", description="First UTC date", **DATE),
        "end": Param("2026-12-01", description="Last UTC date (inclusive)", **DATE),
    },
    tags=["lakehouse"],
):
    reconcile = spark_task(
        "reconcile_silver_range",
        "reconcile_silver.py --date {{ params.start }} --end-date {{ params.end }}",
    )
    finish_with_dbt(
        reconcile,
        dbt_task(
            """--vars '{"start_date": "{{ params.start }}", "end_date": "{{ params.end }}"}'"""
        ),
    )
