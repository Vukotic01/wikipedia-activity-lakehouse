"""Record real events from Kafka and replay them at a fixed rate (NFR-9: >= 500 events/s).

    python scripts/replay_load_test.py record --count 100000
    python scripts/replay_load_test.py replay --rate 1000

Replayed events keep their original meta.id, so silver and gold drop them as duplicates. Bronze
does store them again: run this on a throwaway stack, or `make reset` afterwards. The sustained
rate is in the spark-stream log (`bronze_batch`: rows / duration_seconds, lag_seconds not growing).
"""

from __future__ import annotations

import argparse
import gzip
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer

DEFAULT_FILE = Path("data/recorded_events.jsonl.gz")


def record(bootstrap: str, topic: str, path: Path, count: int) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"recorder-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    path.parent.mkdir(parents=True, exist_ok=True)
    written, idle_since = 0, time.monotonic()
    with gzip.open(path, "wt", encoding="utf-8") as out:
        while written < count and time.monotonic() - idle_since < 30:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            out.write(message.value().decode().replace("\n", " ") + "\n")
            written += 1
            idle_since = time.monotonic()
    consumer.close()
    print(f"Recorded {written} events to {path}")


def replay(bootstrap: str, topic: str, path: Path, rate: int) -> None:
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 50})
    started = time.monotonic()
    sent = 0
    with gzip.open(path, "rt", encoding="utf-8") as lines:
        for line in lines:
            producer.produce(topic, value=line.rstrip("\n").encode())
            sent += 1
            if sent % 100 == 0:
                producer.poll(0)
                ahead = sent / rate - (time.monotonic() - started)
                if ahead > 0:
                    time.sleep(ahead)
    producer.flush()
    elapsed = time.monotonic() - started
    print(f"Sent {sent} events in {elapsed:.1f} s = {sent / elapsed:.0f} events/s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["record", "replay"])
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--count", type=int, default=100_000)
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--bootstrap", default="localhost:9094")
    parser.add_argument("--topic", default="wiki.recentchange.raw")
    args = parser.parse_args()
    if args.mode == "record":
        record(args.bootstrap, args.topic, args.file, args.count)
    else:
        replay(args.bootstrap, args.topic, args.file, args.rate)


if __name__ == "__main__":
    main()
