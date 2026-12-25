"""Runs the real app against the CI warehouse that `dbt build --target ci` creates."""

from __future__ import annotations

from pathlib import Path

import pytest

st = pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

ROOT = Path(__file__).parents[2]
APP = str(ROOT / "dashboard" / "app.py")
CI_WAREHOUSE = ROOT / "dbt" / "wiki_lakehouse" / "target" / "ci.duckdb"


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()


@pytest.fixture
def warehouse(monkeypatch):
    if not CI_WAREHOUSE.exists():
        pytest.skip("run `make dbt-ci` first")
    monkeypatch.setenv("WAREHOUSE_SERVING_PATH", str(CI_WAREHOUSE))


def test_all_sections_render(warehouse):
    app = AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception
    assert [s.value for s in app.subheader] == [
        "Hourly activity",
        "Bots vs humans",
        "New pages",
        "Most edited articles",
        "Edit wars",
        "Largest edits",
    ]
    assert len(app.metric) == 4


def test_wiki_filter_changes_the_numbers(warehouse):
    app = AppTest.from_file(APP, default_timeout=30).run()
    before = app.metric[0].value
    app.multiselect[0].set_value(["srwiki"]).run()
    assert not app.exception
    assert app.metric[0].value != before
    assert app.metric[3].value == "1"


def test_missing_warehouse_shows_a_hint(monkeypatch, tmp_path):
    monkeypatch.setenv("WAREHOUSE_SERVING_PATH", str(tmp_path / "none.duckdb"))
    app = AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception
    assert "No published data yet" in app.info[0].value
