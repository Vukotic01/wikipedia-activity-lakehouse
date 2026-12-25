"""Thin wrapper around the Kafka producer: durable settings, key extraction, checked flush."""

from __future__ import annotations

import json

from confluent_kafka import KafkaError, Message, Producer

FALLBACK_KEY = "unknown"


class DeliveryError(RuntimeError):
    """At least one message was not acknowledged by Kafka."""


def extract_key(raw: str) -> str:
    """Message key = wiki, so all events of one wiki stay ordered in one partition."""
    try:
        wiki = json.loads(raw).get("wiki")
    except (ValueError, AttributeError):
        return FALLBACK_KEY
    return wiki if isinstance(wiki, str) and wiki else FALLBACK_KEY


class KafkaSink:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._failed = 0
        self.published = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "wiki-producer",
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 100,
            }
        )

    def _on_delivery(self, error: KafkaError | None, _message: Message) -> None:
        if error is None:
            self.published += 1
        else:
            self._failed += 1

    def send(self, raw: str) -> None:
        """Queue one event, unchanged. Blocks briefly when the local buffer is full."""
        while True:
            try:
                self._producer.produce(
                    self._topic,
                    key=extract_key(raw).encode(),
                    value=raw.encode(),
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._producer.poll(1)
        self._producer.poll(0)

    def flush(self, timeout: float = 30) -> None:
        """Return only when every queued message is acknowledged; raise otherwise."""
        pending = self._producer.flush(timeout)
        if pending or self._failed:
            raise DeliveryError(f"{pending} pending, {self._failed} failed")
