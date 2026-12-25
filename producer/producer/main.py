"""Entry point: EventStreams (SSE) -> Kafka, with resume, backoff and graceful shutdown."""

from __future__ import annotations

import signal
import sys
import threading
import time
from collections.abc import Callable

import httpx

from producer.config import Config, ConfigError
from producer.kafka_sink import DeliveryError, KafkaSink
from producer.logs import log
from producer.sse_client import StreamHttpError, backoff_seconds, stream_events
from producer.state import StateStore

THROUGHPUT_LOG_SECONDS = 60


class Pipeline:
    """Forwards events and saves the resume position only after Kafka has acknowledged them."""

    def __init__(
        self,
        config: Config,
        sink: KafkaSink,
        state: StateStore,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._sink = sink
        self._state = state
        self._clock = clock
        self._last_save = self._last_log = clock()
        self._unsaved = 0
        self.last_event_id = state.load()
        self.received = 0
        self.errors = 0
        self.reconnects = 0

    def handle(self, event_id: str | None, data: str) -> None:
        self._sink.send(data)
        self.received += 1
        self._unsaved += 1
        self.last_event_id = event_id or self.last_event_id
        now = self._clock()
        if (
            self._unsaved >= self._config.flush_events
            or now - self._last_save >= self._config.flush_seconds
        ):
            self.checkpoint()
        if now - self._last_log >= THROUGHPUT_LOG_SECONDS:
            self.log_throughput()

    def checkpoint(self) -> None:
        """Flush first, save second. The other order could skip events after a crash."""
        self._sink.flush()
        if self.last_event_id and self._unsaved:
            self._state.save(self.last_event_id)
        self._unsaved = 0
        self._last_save = self._clock()

    def log_throughput(self) -> None:
        log(
            "INFO",
            "throughput",
            received=self.received,
            published=self._sink.published,
            errors=self.errors,
            reconnects=self.reconnects,
        )
        self._last_log = self._clock()


def run(config: Config, pipeline: Pipeline, stop: threading.Event) -> None:
    attempt = 0
    # EventStreams sends steadily, so 30 s of silence means a dead connection.
    with httpx.Client(timeout=httpx.Timeout(10, read=30)) as client:
        while not stop.is_set():
            log("INFO", "connecting", last_event_id=pipeline.last_event_id)
            delay: float | None = None
            try:
                for event in stream_events(
                    client, config.stream_url, config.user_agent, pipeline.last_event_id
                ):
                    pipeline.handle(event.id, event.data)
                    attempt = 0
                    if stop.is_set():
                        return
                log("INFO", "connection_closed_by_server")
            except StreamHttpError as exc:
                pipeline.errors += 1
                delay = exc.retry_after
                log("WARN", "http_error", status=exc.status, retry_after=exc.retry_after)
            except httpx.HTTPError as exc:
                pipeline.errors += 1
                log("WARN", "network_error", error=repr(exc))
            pipeline.reconnects += 1
            stop.wait(delay if delay is not None else backoff_seconds(attempt))
            attempt += 1


def main() -> int:
    try:
        config = Config.from_env()
    except ConfigError as exc:
        log("ERROR", "invalid_config", error=str(exc))
        return 2

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    pipeline = Pipeline(
        config, KafkaSink(config.bootstrap_servers, config.topic), StateStore(config.state_path)
    )
    try:
        run(config, pipeline, stop)
        pipeline.checkpoint()
    except DeliveryError as exc:
        # The position was not saved, so the restarted container replays these events.
        log("ERROR", "kafka_delivery_failed", error=str(exc))
        return 1
    pipeline.log_throughput()
    log("INFO", "stopped", last_event_id=pipeline.last_event_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
