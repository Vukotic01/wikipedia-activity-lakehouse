from __future__ import annotations

import hashlib
import json

import pytest
from conftest import event

from lib.parse import dlq_messages, parse_events, valid_events
from lib.schemas import SILVER_COLUMNS
from lib.transform import deduplicate, finalize, to_silver

pytestmark = pytest.mark.spark


def without(field: str) -> dict:
    return {k: v for k, v in event().items() if k != field}


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (event(), None),
        ("not json", "INVALID_JSON"),
        ('{"meta": {"id": "x"', "INVALID_JSON"),
        (without("title"), "MISSING_FIELD:title"),
        (event(meta={"id": "a", "domain": "x"}), "MISSING_FIELD:meta.dt"),
        (event(dt="yesterday"), "BAD_TIMESTAMP"),
        (event(dt="2026-12-20T12:00:00Z"), "BAD_TIMESTAMP"),
        (event(type="external"), "BAD_TYPE"),
        (event(title="   "), "EMPTY_TITLE"),
        (event(length={"old": -1, "new": 5}), "NEGATIVE_LENGTH"),
        (event(type="log", length=None, revision=None, minor=None), None),
    ],
)
def test_validation_rules(bronze_df, payload, reason):
    assert parse_events(bronze_df([payload])).first()["error_reason"] == reason


def test_canary_is_dropped_and_not_sent_to_dlq(bronze_df):
    canary = {"meta": {"id": "c", "dt": "2026-12-20T10:00:00Z", "domain": "canary"}}
    parsed = parse_events(bronze_df([canary]))
    assert parsed.first()["is_canary"]
    assert valid_events(parsed).count() == 0
    assert dlq_messages(parsed).count() == 0


def test_dlq_message_keeps_original_payload_and_position(bronze_df):
    value = json.loads(dlq_messages(parse_events(bronze_df(["oops"]))).first()["value"])
    assert value["error_reason"] == "INVALID_JSON"
    assert value["raw_value"] == "oops"
    assert value["kafka_offset"] == 0


@pytest.fixture
def silver(bronze_df):
    def build(events: list):
        return to_silver(valid_events(parse_events(bronze_df(events))), "pepper")

    return build


def test_silver_columns_and_bytes_delta(silver):
    df = finalize(silver([event(), event("id-2", type="new", length={"new": 50})]))
    assert tuple(df.columns) == SILVER_COLUMNS
    rows = {r["event_id"]: r for r in df.collect()}
    assert rows["id-1"]["bytes_delta"] == 30
    assert rows["id-2"]["bytes_delta"] == 50
    assert str(rows["id-1"]["event_date"]) == "2026-12-20"


@pytest.mark.parametrize("ip", ["10.20.30.40", "2001:DB8:0:0:0:0:0:1"])
def test_ip_is_hashed_and_never_leaks(silver, ip):
    row = silver([event(user=ip, namespace=3, title=f"User talk:{ip}", comment=f"rv {ip}")]).first()
    expected = hashlib.sha256(f"pepper{ip}".encode()).hexdigest()[:16]
    assert row["user_name"] == f"anon:{expected}"
    assert row["is_anonymous"]
    assert row["title"] == "User talk:[ip]"
    assert ip not in str(row)


def test_temporary_account_counts_as_anonymous(silver):
    row = silver([event(user="~2026-31415-9")]).first()
    assert row["is_anonymous"]
    assert row["user_name"] == "~2026-31415-9"


@pytest.mark.parametrize(
    ("comment", "expected"),
    [
        ("Reverted edits by Ana", True),
        ("rvv", True),
        ("Undid revision 5", True),
        ("curve fixed", False),
        ("irreverted", False),
        (None, False),
    ],
)
def test_revert_detection(silver, comment, expected):
    assert silver([event(comment=comment)]).first()["is_revert"] is expected


def test_dedup_keeps_smallest_kafka_position(silver):
    rows = deduplicate(silver([event(), event(), event("id-2")])).collect()
    assert sorted((r["event_id"], r["kafka_offset"]) for r in rows) == [("id-1", 0), ("id-2", 2)]
