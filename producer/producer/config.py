"""Producer settings: read once from the environment, validated at startup."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


class ConfigError(ValueError):
    """Raised when a required setting is missing or invalid."""


@dataclass(frozen=True)
class Config:
    user_agent: str
    stream_url: str
    bootstrap_servers: str
    topic: str
    state_path: str
    flush_seconds: float
    flush_events: int

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Config:
        user_agent = env.get("WIKI_USER_AGENT", "").strip()
        if not user_agent or "<your-" in user_agent:
            raise ConfigError(
                "WIKI_USER_AGENT is missing or still has the placeholder. Wikimedia requires a "
                "descriptive User-Agent with contact info; set it in .env."
            )
        return cls(
            user_agent=user_agent,
            stream_url=env.get(
                "WIKI_STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"
            ),
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic=env.get("KAFKA_TOPIC_RAW", "wiki.recentchange.raw"),
            state_path=env.get("PRODUCER_STATE_PATH", "/state/last_event_id"),
            flush_seconds=float(env.get("PRODUCER_STATE_FLUSH_SECONDS", "5")),
            flush_events=int(env.get("PRODUCER_STATE_FLUSH_EVENTS", "500")),
        )
