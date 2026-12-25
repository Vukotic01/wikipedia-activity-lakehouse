"""Commands and tasks shared by the daily pipeline and the backfill."""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import task

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    # One slot: Spark and dbt never compete for memory or for the DuckDB write lock.
    "pool": "lakehouse",
}

SPARK_SUBMIT = (
    "/opt/venvs/spark/bin/spark-submit --master 'local[2]' "
    "--driver-memory ${SPARK_BATCH_DRIVER_MEMORY:-1536m} /opt/jobs/"
)
DBT_BUILD = "cd /opt/dbt && /opt/venvs/dbt/bin/dbt build --target dev"
RUN_RESULTS = Path("/opt/warehouse/dbt_target/run_results.json")

# mv within one filesystem is atomic: the dashboard sees the old file or the new one, never half.
PUBLISH = """
set -euo pipefail
test ! -s "${WAREHOUSE_PATH}.wal" || { echo "warehouse has an open WAL"; exit 1; }
cp "${WAREHOUSE_PATH}" "${WAREHOUSE_SERVING_PATH}.tmp"
mv -f "${WAREHOUSE_SERVING_PATH}.tmp" "${WAREHOUSE_SERVING_PATH}"
"""


def spark_task(task_id: str, script_and_args: str) -> BashOperator:
    return BashOperator(task_id=task_id, bash_command=SPARK_SUBMIT + script_and_args)


def dbt_task(extra: str = "") -> BashOperator:
    return BashOperator(task_id="dbt_build", bash_command=f"{DBT_BUILD} {extra}".strip())


def publish_task() -> BashOperator:
    return BashOperator(task_id="publish_serving_db", bash_command=PUBLISH)


def summarize(run_results: dict) -> dict[str, int]:
    """Count dbt results by status, e.g. {'success': 12, 'pass': 40, 'warn': 1}."""
    counts: dict[str, int] = {}
    for result in run_results["results"]:
        counts[result["status"]] = counts.get(result["status"], 0) + 1
    return counts


@task(trigger_rule="all_done", retries=0)
def dbt_test_report() -> dict[str, int]:
    """Runs even when dbt_build failed, because that is when the report matters."""
    results = json.loads(RUN_RESULTS.read_text(encoding="utf-8"))
    for result in results["results"]:
        if result["status"] not in ("success", "pass"):
            logging.warning(
                "%s: %s %s", result["status"], result["unique_id"], result.get("message")
            )
    summary = summarize(results)
    logging.info("dbt summary: %s", summary)
    return summary


def finish_with_dbt(upstream: BashOperator, dbt: BashOperator) -> None:
    """dbt -> report -> publish. Publish also depends on dbt directly: the report always
    succeeds, so on its own it would let a failed build reach the dashboard."""
    report = dbt_test_report()
    publish = publish_task()
    upstream >> dbt >> report >> publish
    dbt >> publish
