"""On-disk record format.

Every record in a segment file is stored as one frame:

    +----------+----------+----------+-----------+---------+-----+-----------+-------+
    | length   | crc32    | offset   | timestamp | key_len | key | value_len | value |
    | uint32   | uint32   | uint64   | int64 ms  | int32   |     | int32     |       |
    +----------+----------+----------+-----------+---------+-----+-----------+-------+

* ``length`` counts every byte after the length field itself, so a reader can
  skip a frame without decoding it.
* ``crc32`` covers everything after the crc field. A torn write at the end of the
  file (power cut mid-append) fails the check and is truncated during recovery.
* ``key_len == -1`` means a null key (the record has no key).
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

# length (I) + crc (I)
FRAME_PREFIX = struct.Struct(">II")
# offset (Q) + timestamp (q) + key_len (i)
BODY_HEADER = struct.Struct(">Qqi")
VALUE_LEN = struct.Struct(">i")

#: bytes before the key: length + crc + offset + timestamp + key_len
HEADER_SIZE = FRAME_PREFIX.size + BODY_HEADER.size


class CorruptRecordError(Exception):
    """Raised when a frame fails its CRC check or is truncated."""


@dataclass(frozen=True, slots=True)
class Record:
    offset: int
    timestamp: int  # milliseconds since the epoch
    key: bytes | None
    value: bytes

    def encode(self) -> bytes:
        key_len = -1 if self.key is None else len(self.key)
        body = (
            BODY_HEADER.pack(self.offset, self.timestamp, key_len)
            + (self.key or b"")
            + VALUE_LEN.pack(len(self.value))
            + self.value
        )
        crc = zlib.crc32(body) & 0xFFFFFFFF
        return FRAME_PREFIX.pack(len(body) + 4, crc) + body

    @property
    def size(self) -> int:
        return len(self.encode())


def decode_frame(buf: bytes | memoryview, pos: int = 0) -> tuple[Record, int]:
    """Decode the frame starting at ``pos``. Returns (record, position after it).

    Raises CorruptRecordError if the frame is truncated or its CRC does not match.
    """
    end_of_prefix = pos + FRAME_PREFIX.size
    if end_of_prefix > len(buf):
        raise CorruptRecordError("truncated frame prefix")
    length, crc = FRAME_PREFIX.unpack_from(buf, pos)
    frame_end = pos + 4 + length
    if length < 4 + BODY_HEADER.size + VALUE_LEN.size or frame_end > len(buf):
        raise CorruptRecordError("truncated frame body")
    body = bytes(buf[end_of_prefix:frame_end])
    if zlib.crc32(body) & 0xFFFFFFFF != crc:
        raise CorruptRecordError("crc mismatch")

    offset, timestamp, key_len = BODY_HEADER.unpack_from(body, 0)
    cursor = BODY_HEADER.size
    if key_len == -1:
        key = None
    else:
        key = body[cursor : cursor + key_len]
        cursor += key_len
    (value_len,) = VALUE_LEN.unpack_from(body, cursor)
    cursor += VALUE_LEN.size
    value = body[cursor : cursor + value_len]
    if cursor + value_len != len(body):
        raise CorruptRecordError("length fields disagree")
    return Record(offset, timestamp, key, value), frame_end
