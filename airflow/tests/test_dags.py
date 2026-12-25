"""DAG structure tests. Need Airflow installed: `make test-dags` or the CI job `airflow`."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")
DAGS = Path(__file__).parents[1] / "dags"
sys.path.insert(0, str(DAGS))

from airflow.dag_processing.dagbag import DagBag  # noqa: E402
from common import summarize  # noqa: E402


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))


def test_dags_import_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"daily_pipeline", "backfill"}


@pytest.mark.parametrize("dag_id", ["daily_pipeline", "backfill"])
def test_failed_dbt_build_blocks_publish(dagbag, dag_id):
    publish = dagbag.dags[dag_id].get_task("publish_serving_db")
    assert publish.upstream_task_ids == {"dbt_build", "dbt_test_report"}
    assert publish.trigger_rule == "all_success"


def test_compaction_runs_after_both_reconciles(dagbag):
    compact = dagbag.dags["daily_pipeline"].get_task("compact_bronze_d2")
    assert compact.upstream_task_ids == {"reconcile_silver_d1", "reconcile_silver_d2"}


def test_summarize_counts_statuses():
    results = {"results": [{"status": "pass"}, {"status": "pass"}, {"status": "warn"}]}
    assert summarize(results) == {"pass": 2, "warn": 1}
