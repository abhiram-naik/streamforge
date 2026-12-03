"""A log segment: one ``.log`` data file plus one sparse ``.index`` file.

A partition's log is split into segments so that old data can be deleted a whole
file at a time (retention) instead of rewriting a giant file.

File names are the segment's base offset padded to 20 digits, for example
``00000000000000001200.log``. Sorting the names sorts the segments.

The ``.index`` file is *sparse*: every ``index_interval_bytes`` of log data we
write one 8-byte entry ``(relative_offset uint32, file_position uint32)``. To find
offset N we binary-search the index for the closest entry at or before N, then
scan forward at most ``index_interval_bytes`` of data. This keeps the index tiny
(it fits in memory) while lookups stay O(log n) + a short scan.
"""

from __future__ import annotations

import bisect
import os
import struct
import threading
from pathlib import Path

from .record import CorruptRecordError, Record, decode_frame

INDEX_ENTRY = struct.Struct(">II")


def segment_paths(directory: Path, base_offset: int) -> tuple[Path, Path]:
    stem = f"{base_offset:020d}"
    return directory / f"{stem}.log", directory / f"{stem}.index"


class Segment:
    def __init__(
        self,
        directory: Path,
        base_offset: int,
        *,
        index_interval_bytes: int = 4096,
        fsync: bool = False,
    ) -> None:
        self.directory = directory
        self.base_offset = base_offset
        self.index_interval_bytes = index_interval_bytes
        self.fsync = fsync
        self.log_path, self.index_path = segment_paths(directory, base_offset)

        # In-memory copy of the sparse index: parallel lists for bisect.
        self._index_offsets: list[int] = []
        self._index_positions: list[int] = []
        self._bytes_since_index = 0

        self.size = 0
        self.next_offset = base_offset
        self.last_timestamp = 0
        self._lock = threading.Lock()

        self.log_path.touch(exist_ok=True)
        self.index_path.touch(exist_ok=True)
        self._recover()
        self._log_file = open(self.log_path, "ab")
        self._index_file = open(self.index_path, "ab")

    # ------------------------------------------------------------------ recovery
    def _recover(self) -> None:
        """Load the index, then validate the tail of the log after the last entry.

        Only the data after the last index entry is re-scanned, so opening a large
        segment costs O(index_interval_bytes), not O(segment size). A torn write at
        the end (crash mid-append) fails its CRC and is truncated away.
        """
        log_size = self.log_path.stat().st_size

        raw_index = self.index_path.read_bytes()
        raw_index = raw_index[: len(raw_index) - len(raw_index) % INDEX_ENTRY.size]
        last_pos = -1
        for rel, pos in INDEX_ENTRY.iter_unpack(raw_index):
            # Drop entries that point past the data (index flushed, data lost)
            # or that are out of order (garbage).
            if pos >= log_size or pos <= last_pos:
                break
            self._index_offsets.append(self.base_offset + rel)
            self._index_positions.append(pos)
            last_pos = pos

        start = self._index_positions[-1] if self._index_positions else 0
        data = self._read_bytes(start, log_size - start)
        pos = 0
        last_record: Record | None = None
        last_indexed = start
        while pos < len(data):
            try:
                record, nxt = decode_frame(data, pos)
            except CorruptRecordError:
                break
            if start + pos - last_indexed >= self.index_interval_bytes:
                self._index_offsets.append(record.offset)
                self._index_positions.append(start + pos)
                last_indexed = start + pos
            last_record = record
            pos = nxt

        valid_size = start + pos
        if valid_size < log_size:
            with open(self.log_path, "r+b") as f:
                f.truncate(valid_size)
        self.size = valid_size
        self._bytes_since_index = valid_size - last_indexed
        if last_record is not None:
            self.next_offset = last_record.offset + 1
            self.last_timestamp = last_record.timestamp

        # Rewrite the index so it matches exactly what we validated.
        with open(self.index_path, "wb") as f:
            for off, p in zip(self._index_offsets, self._index_positions, strict=True):
                f.write(INDEX_ENTRY.pack(off - self.base_offset, p))

    # ------------------------------------------------------------------- writes
    def append(self, frames: list[tuple[Record, bytes]]) -> None:
        """Append already-encoded frames. Caller guarantees offsets are sequential."""
        with self._lock:
            buf = bytearray()
            for record, frame in frames:
                if self._bytes_since_index >= self.index_interval_bytes or self.size == 0 and not buf:
                    position = self.size + len(buf)
                    self._index_offsets.append(record.offset)
                    self._index_positions.append(position)
                    self._index_file.write(
                        INDEX_ENTRY.pack(record.offset - self.base_offset, position)
                    )
                    self._bytes_since_index = 0
                buf += frame
                self._bytes_since_index += len(frame)
                self.next_offset = record.offset + 1
                self.last_timestamp = record.timestamp
            # Data first, then index: an index entry must never point at
            # data that is not on disk yet.
            self._log_file.write(buf)
            self._log_file.flush()
            self._index_file.flush()
            if self.fsync:
                os.fsync(self._log_file.fileno())
                os.fsync(self._index_file.fileno())
            self.size += len(buf)

    # -------------------------------------------------------------------- reads
    def _read_bytes(self, position: int, length: int) -> bytes:
        if length <= 0:
            return b""
        with open(self.log_path, "rb") as f:
            f.seek(position)
            return f.read(length)

    def _position_for(self, offset: int) -> int:
        i = bisect.bisect_right(self._index_offsets, offset) - 1
        return self._index_positions[i] if i >= 0 else 0

    def read(self, offset: int, max_bytes: int, max_records: int) -> list[Record]:
        """Return records with offset >= ``offset``, up to the given limits.

        Always returns at least one record if one exists (even if it is bigger
        than ``max_bytes``) so a consumer can never get stuck on a large record.
        """
        with self._lock:
            size = self.size
            start = self._position_for(offset)
        records: list[Record] = []
        pos = start
        chunk = max(max_bytes, self.index_interval_bytes) + self.index_interval_bytes
        consumed = 0
        while pos < size and len(records) < max_records:
            data = self._read_bytes(pos, min(chunk, size - pos))
            cursor = 0
            progressed = False
            while cursor < len(data) and len(records) < max_records:
                try:
                    record, nxt = decode_frame(data, cursor)
                except CorruptRecordError:
                    break  # frame continues in the next chunk
                progressed = True
                frame_len = nxt - cursor
                cursor = nxt
                if record.offset < offset:
                    continue
                if records and consumed + frame_len > max_bytes:
                    return records
                records.append(record)
                consumed += frame_len
            if not progressed:
                # One frame larger than the chunk: read exactly that frame.
                length = int.from_bytes(self._read_bytes(pos, 4), "big") + 4
                if length <= len(data):
                    raise CorruptRecordError(f"corrupt frame at position {pos} in {self.log_path}")
                chunk = length
                continue
            pos += cursor
            if consumed >= max_bytes:
                break
        return records

    # ---------------------------------------------------------------- lifecycle
    def close(self) -> None:
        with self._lock:
            self._log_file.close()
            self._index_file.close()

    def delete(self) -> None:
        self.close()
        for path in (self.log_path, self.index_path):
            try:
                path.unlink()
            except FileNotFoundError:
                pass

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"Segment(base={self.base_offset}, next={self.next_offset}, size={self.size})"
