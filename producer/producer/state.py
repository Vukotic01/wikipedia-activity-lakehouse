"""Persists the last delivered SSE event id so a restart resumes where it stopped."""

from __future__ import annotations

import os
from pathlib import Path


class StateStore:
    def __init__(self, path: str) -> None:
        self._path = Path(path)

    def load(self) -> str | None:
        try:
            return self._path.read_text(encoding="utf-8").strip() or None
        except FileNotFoundError:
            return None

    def save(self, event_id: str) -> None:
        """Write to a temp file, then rename: a crash never leaves a half-written id."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(event_id)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self._path)
