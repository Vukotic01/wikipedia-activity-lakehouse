"""Server-Sent Events: line parsing, backoff schedule and the HTTP connection."""

from __future__ import annotations

import random
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

import httpx

BACKOFF_BASE_SECONDS = 1.0
BACKOFF_MAX_SECONDS = 60.0


@dataclass(frozen=True)
class SseEvent:
    id: str | None
    data: str


class StreamHttpError(Exception):
    """The server answered with HTTP >= 400."""

    def __init__(self, status: int, retry_after: float | None) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.retry_after = retry_after


def parse_sse(lines: Iterable[str]) -> Iterator[SseEvent]:
    """Group SSE lines into events. A blank line ends an event; ':' lines are heartbeats."""
    event_id: str | None = None
    data: list[str] = []
    for line in lines:
        if line == "":
            if data:
                yield SseEvent(event_id, "\n".join(data))
            event_id, data = None, []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "id":
            event_id = value
        elif field == "data":
            data.append(value)
    # An event without its closing blank line is incomplete, so it is not emitted.


def backoff_seconds(attempt: int, rand: float | None = None) -> float:
    """1, 2, 4 ... 60 s, with jitter between 50 % and 100 % of the step."""
    step = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * 2 ** min(attempt, 10))
    jitter = random.random() if rand is None else rand
    return step * (0.5 + 0.5 * jitter)


def parse_retry_after(value: str | None) -> float | None:
    """Only the seconds form is supported; anything else falls back to the backoff."""
    return float(value) if value and value.isdigit() else None


def stream_events(
    client: httpx.Client, url: str, user_agent: str, last_event_id: str | None
) -> Iterator[SseEvent]:
    """Open ONE connection and yield events until it closes or fails."""
    headers = {"User-Agent": user_agent, "Accept": "text/event-stream"}
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id
    with client.stream("GET", url, headers=headers) as response:
        if response.status_code >= 400:
            raise StreamHttpError(
                response.status_code, parse_retry_after(response.headers.get("Retry-After"))
            )
        yield from parse_sse(response.iter_lines())
