"""Nightly batch: rebuild silver, compact bronze, build gold, publish it to the dashboard."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG
from common import DEFAULT_ARGS, dbt_task, finish_with_dbt, spark_task

# Manual runs may have no logical date in Airflow 3; run_after is always set.
RUN_DATE = "(dag_run.logical_date or dag_run.run_after) | ds"
D1 = "{{ macros.ds_add(" + RUN_DATE + ", -1) }}"
D2 = "{{ macros.ds_add(" + RUN_DATE + ", -2) }}"

with DAG(
    dag_id="daily_pipeline",
    description=__doc__,
    schedule="30 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    dagrun_timeout=timedelta(hours=4),
    tags=["lakehouse"],
):
    reconcile_d1 = spark_task("reconcile_silver_d1", f"reconcile_silver.py --date {D1}")
    reconcile_d2 = spark_task("reconcile_silver_d2", f"reconcile_silver.py --date {D2}")
    # Only D-2: reconcile has just finished reading it, and no new rows can arrive there.
    compact = spark_task("compact_bronze_d2", f"compact_bronze.py --date {D2}")

    [reconcile_d1, reconcile_d2] >> compact
    finish_with_dbt(compact, dbt_task("""--vars '{"lookback_days": '${DBT_LOOKBACK_DAYS:-2}'}'"""))
