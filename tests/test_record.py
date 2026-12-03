import pytest

from streamforge.record import CorruptRecordError, Record, decode_frame


def test_roundtrip_with_and_without_key():
    for key in (b"user-1", None, b""):
        r = Record(offset=42, timestamp=1_700_000_000_000, key=key, value=b'{"a":1}')
        decoded, end = decode_frame(r.encode())
        assert decoded == r
        assert end == len(r.encode())


def test_crc_detects_bit_flip():
    frame = bytearray(Record(1, 2, b"k", b"hello").encode())
    frame[-1] ^= 0x01
    with pytest.raises(CorruptRecordError):
        decode_frame(bytes(frame))


def test_truncated_frame_is_detected():
    frame = Record(1, 2, b"k", b"hello").encode()
    for cut in (3, 10, len(frame) - 1):
        with pytest.raises(CorruptRecordError):
            decode_frame(frame[:cut])
