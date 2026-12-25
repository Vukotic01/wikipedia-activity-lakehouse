"""JSON-lines logging (docs/CONVENTIONS.md §5)."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime


def log(service: str, level: str, event: str, **fields: object) -> None:
    record = {
        "ts": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "level": level,
        "service": service,
        "event": event,
        **fields,
    }
    sys.stdout.write(json.dumps(record, default=str) + "\n")
    sys.stdout.flush()
