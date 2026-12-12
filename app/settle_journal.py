"""A file on local disk that keeps failed settles across a restart (``settle_journal``).

The settle retry queue (app/settle_retry.py) lives in memory, so a process killed while
Redis is unreachable used to lose every pending settle. With ``settle_journal`` set,
each failed settle is also appended to this file (and fsynced) before the request
returns, and a line marks it done once it lands or is given up on. The next start
replays what's still pending.

Local disk, not Redis: the journal is for exactly the time Redis can't be reached.

Format: JSON lines, append only.

    {"op": "add", "id": ..., "reservation": {...}, "actual": ..., "details": {...},
     "failed_at": <unix seconds>, "attempts": n}
    {"op": "done", "id": ...}

A line cut short by a crash mid-write is skipped. The file is rewritten (temp file,
fsync, rename) with only the pending entries at start-up and whenever the queue empties,
so it stays small.

One process per file: two replicas must not share a path (each would rewrite the
other's entries away). A replica that never comes back leaves its file behind; point
a new process at it, or replay it, within the retry window.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict
from pathlib import Path
from typing import Any

from app.budget import Level, Reservation

log = logging.getLogger("agentmeter")


def reservation_to_json(reservation: Reservation) -> dict[str, Any]:
    return asdict(reservation)


def reservation_from_json(data: dict[str, Any]) -> Reservation:
    levels = tuple(Level(**level) for level in data["levels"])
    return Reservation(**{**data, "levels": levels})


class SettleJournal:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> list[dict[str, Any]]:
        """The entries still pending (added and not done), oldest first."""
        if not self.path.exists():
            return []
        pending: dict[str, dict[str, Any]] = {}
        with self.path.open(encoding="utf-8") as f:
            for number, line in enumerate(f, 1):
                try:
                    entry = json.loads(line)
                    op, entry_id = entry["op"], entry["id"]
                except (ValueError, KeyError, TypeError):
                    log.warning("settle journal %s: skipping unreadable line %d", self.path, number)
                    continue
                if op == "add":
                    pending[entry_id] = entry
                elif op == "done":
                    pending.pop(entry_id, None)
        return list(pending.values())

    def add(self, entry: dict[str, Any]) -> None:
        self._append({"op": "add", **entry})

    def done(self, entry_id: str) -> None:
        self._append({"op": "done", "id": entry_id})

    def rewrite(self, entries: list[dict[str, Any]]) -> None:
        """Replace the file with just these pending entries, atomically."""
        tmp = self.path.with_name(self.path.name + ".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            for entry in entries:
                f.write(json.dumps({**entry, "op": "add"}, separators=(",", ":")) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    def _append(self, record: dict[str, Any]) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, separators=(",", ":")) + "\n")
            f.flush()
            os.fsync(f.fileno())
