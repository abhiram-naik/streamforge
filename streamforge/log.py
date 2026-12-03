"""PartitionLog: the append-only, segmented log behind one partition.

Offsets are assigned here, under one lock per partition. That lock is the single
point that serialises writers, which is why records inside a partition have a
total order and offsets never have gaps or duplicates.
"""

from __future__ import annotations

import bisect
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .errors import OffsetOutOfRange, RecordTooLarge
from .record import Record
from .segment import Segment


@dataclass(frozen=True)
class LogConfig:
    segment_bytes: int = 1024 * 1024  # roll to a new segment after ~1 MiB
    index_interval_bytes: int = 4096
    retention_ms: int | None = 7 * 24 * 3600 * 1000  # None = keep forever
    retention_bytes: int | None = None  # per partition; None = unlimited
    max_record_bytes: int = 1024 * 1024
    fsync: bool = False


def now_ms() -> int:
    return int(time.time() * 1000)


class PartitionLog:
    def __init__(self, directory: Path, config: LogConfig) -> None:
        self.directory = directory
        self.config = config
        directory.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        # Signalled whenever new records are appended (used for long polling).
        self.data_arrived = threading.Condition(self._lock)

        base_offsets = sorted(int(p.stem) for p in directory.glob("*.log"))
        self.segments: list[Segment] = [self._open(b) for b in base_offsets]
        if not self.segments:
            self.segments.append(self._open(0))

    def _open(self, base_offset: int) -> Segment:
        return Segment(
            self.directory,
            base_offset,
            index_interval_bytes=self.config.index_interval_bytes,
            fsync=self.config.fsync,
        )

    # ---------------------------------------------------------------- metadata
    @property
    def active(self) -> Segment:
        return self.segments[-1]

    @property
    def log_start_offset(self) -> int:
        """Oldest offset still readable (moves forward as retention deletes data)."""
        with self._lock:
            return self.segments[0].base_offset

    @property
    def next_offset(self) -> int:
        """Offset the next appended record will get (a.k.a. the log end offset)."""
        with self._lock:
            return self.active.next_offset

    @property
    def size_bytes(self) -> int:
        with self._lock:
            return sum(s.size for s in self.segments)

    # ------------------------------------------------------------------ append
    def append(
        self, entries: list[tuple[bytes | None, bytes]], timestamp: int | None = None
    ) -> list[int]:
        """Append (key, value) pairs atomically and in order. Returns their offsets."""
        ts = now_ms() if timestamp is None else timestamp
        with self._lock:
            offset = self.active.next_offset
            pending: list[tuple[Record, bytes]] = []
            pending_bytes = 0
            offsets: list[int] = []
            for key, value in entries:
                record = Record(offset, ts, key, value)
                frame = record.encode()
                if len(frame) > self.config.max_record_bytes:
                    raise RecordTooLarge(
                        f"record is {len(frame)} bytes, limit is {self.config.max_record_bytes}"
                    )
                # Roll before this record if it would overflow the active segment.
                if self.active.size + pending_bytes + len(frame) > self.config.segment_bytes and (
                    self.active.size + pending_bytes > 0
                ):
                    if pending:
                        self.active.append(pending)
                        pending, pending_bytes = [], 0
                    self.segments.append(self._open(offset))
                pending.append((record, frame))
                pending_bytes += len(frame)
                offsets.append(offset)
                offset += 1
            if pending:
                self.active.append(pending)
            self.data_arrived.notify_all()
            return offsets

    # -------------------------------------------------------------------- read
    def read(self, offset: int, *, max_records: int = 500, max_bytes: int = 1024 * 1024) -> list[Record]:
        with self._lock:
            start, end = self.segments[0].base_offset, self.active.next_offset
            if offset < start or offset > end:
                raise OffsetOutOfRange(
                    f"offset {offset} is outside the log range [{start}, {end}]",
                    log_start_offset=start,
                    log_end_offset=end,
                )
            if offset == end:
                return []
            bases = [s.base_offset for s in self.segments]
            i = bisect.bisect_right(bases, offset) - 1
            segments = self.segments[i:]

        records: list[Record] = []
        budget = max_bytes
        for seg in segments:
            try:
                batch = seg.read(offset, budget, max_records - len(records))
            except FileNotFoundError:
                # Retention deleted this segment between our lookup and the read.
                raise OffsetOutOfRange(
                    f"offset {offset} was deleted by retention",
                    log_start_offset=self.log_start_offset,
                    log_end_offset=self.next_offset,
                ) from None
            records.extend(batch)
            budget -= sum(r.size for r in batch)
            if batch:
                offset = batch[-1].offset + 1
            if len(records) >= max_records or budget <= 0:
                break
        return records

    def wait_for(self, offset: int, timeout_s: float) -> bool:
        """Block until a record at ``offset`` exists or the timeout passes."""
        deadline = time.monotonic() + timeout_s
        with self.data_arrived:
            while self.active.next_offset <= offset:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self.data_arrived.wait(remaining)
            return True

    # --------------------------------------------------------------- retention
    def apply_retention(self, now: int | None = None) -> int:
        """Delete whole old segments that break the time or size limit.

        The active (newest) segment is never deleted, so the log end offset is
        never lost. Returns the number of segments deleted.
        """
        now = now_ms() if now is None else now
        cfg = self.config
        deleted = 0
        with self._lock:
            total = sum(s.size for s in self.segments)
            while len(self.segments) > 1:
                oldest = self.segments[0]
                too_old = cfg.retention_ms is not None and oldest.last_timestamp < now - cfg.retention_ms
                too_big = cfg.retention_bytes is not None and total > cfg.retention_bytes
                if not (too_old or too_big):
                    break
                self.segments.pop(0)
                total -= oldest.size
                oldest.delete()
                deleted += 1
        return deleted

    def close(self) -> None:
        with self._lock:
            for s in self.segments:
                s.close()
