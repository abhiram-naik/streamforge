"""Durable store for consumer-group committed offsets.

Commits are appended to a log file (one JSON line per commit), the same idea as
Kafka's internal ``__consumer_offsets`` topic. Appending is cheap and crash-safe:
a torn last line is simply ignored on load.

The file only ever needs the *latest* offset per (group, topic, partition), so on
startup, if it has grown to many times the number of live keys, we compact it:
write the latest values to a temp file and atomically rename it over the old one.
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path

Key = tuple[str, str, int]  # (group, topic, partition)


class OffsetStore:
    COMPACT_RATIO = 4

    def __init__(self, path: Path, fsync: bool = False) -> None:
        self.path = path
        self.fsync = fsync
        self._lock = threading.Lock()
        self._offsets: dict[Key, int] = {}
        path.parent.mkdir(parents=True, exist_ok=True)
        lines = self._load()
        if lines > self.COMPACT_RATIO * max(len(self._offsets), 16):
            self._compact()
        self._file = open(self.path, "a", encoding="utf-8")

    def _load(self) -> int:
        if not self.path.exists():
            return 0
        lines = 0
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                lines += 1
                try:
                    entry = json.loads(line)
                    key = (entry["g"], entry["t"], int(entry["p"]))
                except (ValueError, KeyError, TypeError):
                    continue  # torn or garbage line (e.g. crash mid-write)
                if entry.get("o") is None:
                    self._offsets.pop(key, None)  # tombstone
                else:
                    self._offsets[key] = int(entry["o"])
        return lines

    def _compact(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            for (g, t, p), o in sorted(self._offsets.items()):
                f.write(json.dumps({"g": g, "t": t, "p": p, "o": o}) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    def _write(self, lines: list[str]) -> None:
        self._file.write("".join(lines))
        self._file.flush()
        if self.fsync:
            os.fsync(self._file.fileno())

    # -------------------------------------------------------------------- API
    def commit(self, group: str, offsets: dict[tuple[str, int], int]) -> None:
        with self._lock:
            lines = []
            for (topic, partition), offset in offsets.items():
                self._offsets[(group, topic, partition)] = offset
                lines.append(json.dumps({"g": group, "t": topic, "p": partition, "o": offset}) + "\n")
            self._write(lines)

    def get(self, group: str, topic: str, partition: int) -> int | None:
        with self._lock:
            return self._offsets.get((group, topic, partition))

    def for_group(self, group: str) -> dict[tuple[str, int], int]:
        with self._lock:
            return {(t, p): o for (g, t, p), o in self._offsets.items() if g == group}

    def groups(self) -> set[str]:
        with self._lock:
            return {g for g, _, _ in self._offsets}

    def delete_topic(self, topic: str) -> None:
        with self._lock:
            keys = [k for k in self._offsets if k[1] == topic]
            for k in keys:
                del self._offsets[k]
            self._write([json.dumps({"g": g, "t": t, "p": p, "o": None}) + "\n" for g, t, p in keys])

    def close(self) -> None:
        with self._lock:
            self._file.close()
