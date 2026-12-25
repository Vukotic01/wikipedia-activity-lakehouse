from __future__ import annotations

import http.server
import threading

import httpx
import pytest
from confluent_kafka import Producer

from producer import kafka_sink
from producer.config import Config, ConfigError
from producer.kafka_sink import DeliveryError, extract_key
from producer.main import Pipeline, run
from producer.sse_client import (
    SseEvent,
    StreamHttpError,
    backoff_seconds,
    parse_retry_after,
    parse_sse,
    stream_events,
)
from producer.state import StateStore


class FakeSink:
    def __init__(self, fail: bool = False) -> None:
        self.sent: list[str] = []
        self.published = 0
        self.fail = fail

    def send(self, raw: str) -> None:
        self.sent.append(raw)

    def flush(self) -> None:
        if self.fail:
            raise DeliveryError("boom")
        self.published = len(self.sent)


def make_config(tmp_path, url: str = "http://x", flush_events: int = 2) -> Config:
    return Config("test (me@example.org)", url, "k", "t", str(tmp_path / "id"), 999, flush_events)


def test_sse_parser_handles_heartbeats_multiline_and_incomplete_events():
    lines = [":ok", "", "event: message", 'id: [{"o":1}]', "data: a", "data: b", "", "data: cut"]
    assert list(parse_sse(lines)) == [SseEvent('[{"o":1}]', "a\nb")]


@pytest.mark.parametrize(
    ("raw", "key"),
    [
        ('{"wiki":"srwiki"}', "srwiki"),
        ("{}", "unknown"),
        ("not json", "unknown"),
        ("[]", "unknown"),
    ],
)
def test_key_is_wiki_with_fallback(raw, key):
    assert extract_key(raw) == key


def test_sink_delivers_unchanged_payload_to_a_mock_broker(monkeypatch):
    # librdkafka ships an in-process mock cluster, so no Docker is needed here.
    monkeypatch.setattr(
        kafka_sink, "Producer", lambda conf: Producer({**conf, "test.mock.num.brokers": 1})
    )
    sink = kafka_sink.KafkaSink("ignored:9092", "wiki.test")
    for n in range(10):
        sink.send(f'{{"wiki":"srwiki","n":{n}}}')
    sink.flush()
    assert sink.published == 10


def test_backoff_doubles_and_is_capped():
    assert [backoff_seconds(n, rand=1) for n in (0, 1, 2, 9)] == [1, 2, 4, 60]
    assert backoff_seconds(0, rand=0) == 0.5


def test_retry_after():
    assert parse_retry_after("17") == 17
    assert parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT") is None


@pytest.mark.parametrize("value", ["", "bot (<your-email>)"])
def test_config_fails_fast_without_real_user_agent(value):
    with pytest.raises(ConfigError):
        Config.from_env({"WIKI_USER_AGENT": value})


def test_state_round_trip(tmp_path):
    store = StateStore(str(tmp_path / "sub" / "id"))
    assert store.load() is None
    store.save("42")
    assert store.load() == "42"


def test_position_is_saved_only_after_successful_flush(tmp_path):
    state = StateStore(str(tmp_path / "id"))
    pipeline = Pipeline(make_config(tmp_path), FakeSink(fail=True), state)
    pipeline.handle("1", "{}")
    with pytest.raises(DeliveryError):
        pipeline.handle("2", "{}")
    assert state.load() is None


@pytest.fixture
def sse_server():
    """First request: 2 events. Later requests: 503. Records request headers."""
    seen: list[dict[str, str]] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen.append({k.lower(): v for k, v in self.headers.items()})
            if len(seen) > 1:
                self.send_response(503)
                self.send_header("Retry-After", "7")
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'id: 1\ndata: {"wiki":"a"}\n\nid: 2\ndata: {"wiki":"b"}\n\n')

        def log_message(self, *_: object) -> None:
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", seen
    server.shutdown()


def test_reconnect_resumes_with_last_event_id(tmp_path, sse_server):
    url, seen = sse_server
    state = StateStore(str(tmp_path / "id"))
    sink = FakeSink()
    pipeline = Pipeline(make_config(tmp_path, url), sink, state)

    class StopAfterTwoWaits(threading.Event):
        waits: list[float] = []

        def wait(self, timeout: float | None = None) -> bool:
            self.waits.append(timeout or 0)
            if len(self.waits) == 2:
                self.set()
            return True

    stop = StopAfterTwoWaits()
    run(make_config(tmp_path, url), pipeline, stop)
    assert sink.sent == ['{"wiki":"a"}', '{"wiki":"b"}']
    assert state.load() == "2"
    assert "last-event-id" not in seen[0]
    assert seen[1]["last-event-id"] == "2"
    assert seen[0]["user-agent"] == "test (me@example.org)"
    assert stop.waits[1] == 7  # Retry-After honoured


def test_http_error_raises(sse_server):
    url, _ = sse_server
    with httpx.Client() as client:
        list(stream_events(client, url, "ua", None))
        with pytest.raises(StreamHttpError):
            list(stream_events(client, url, "ua", None))
