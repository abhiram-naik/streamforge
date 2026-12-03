import pytest

from streamforge.errors import OffsetOutOfRange, RecordTooLarge
from streamforge.log import LogConfig, PartitionLog


def make(tmp_path, **cfg):
    return PartitionLog(tmp_path / "p0", LogConfig(**cfg))


def values(records):
    return [r.value for r in records]


def test_offsets_are_sequential_and_readable(tmp_path):
    log = make(tmp_path)
    assert log.append([(None, b"a"), (b"k", b"b")]) == [0, 1]
    assert log.append([(None, b"c")]) == [2]
    assert values(log.read(0)) == [b"a", b"b", b"c"]
    assert values(log.read(1, max_records=1)) == [b"b"]
    assert log.read(3) == []  # at the end: empty, not an error


def test_reading_out_of_range_raises(tmp_path):
    log = make(tmp_path)
    log.append([(None, b"a")])
    with pytest.raises(OffsetOutOfRange):
        log.read(5)


def test_segments_roll_and_reads_cross_segments(tmp_path):
    log = make(tmp_path, segment_bytes=1024, index_interval_bytes=128)
    log.append([(None, b"v" * 50 + str(i).encode()) for i in range(200)])
    assert len(log.segments) > 5
    got = log.read(0, max_records=1000, max_bytes=10**9)
    assert [r.offset for r in got] == list(range(200))
    # random access lands on the right record via the sparse index
    for target in (0, 17, 99, 150, 199):
        assert log.read(target, max_records=1)[0].offset == target


def test_max_bytes_limits_but_always_returns_one(tmp_path):
    log = make(tmp_path)
    log.append([(None, b"x" * 1000) for _ in range(10)])
    assert len(log.read(0, max_bytes=2500)) == 2
    assert len(log.read(0, max_bytes=1)) == 1  # never stuck on a big record


def test_record_bigger_than_read_chunk(tmp_path):
    log = make(tmp_path, index_interval_bytes=64, max_record_bytes=10**6)
    big = b"B" * 200_000
    log.append([(None, b"small"), (None, big), (None, b"after")])
    assert values(log.read(1, max_bytes=10)) == [big]
    assert values(log.read(0, max_bytes=10**7)) == [b"small", big, b"after"]


def test_record_too_large(tmp_path):
    log = make(tmp_path, max_record_bytes=100)
    with pytest.raises(RecordTooLarge):
        log.append([(None, b"x" * 200)])


def test_survives_restart(tmp_path):
    log = make(tmp_path, segment_bytes=1024)
    log.append([(None, str(i).encode()) for i in range(300)])
    log.close()
    again = make(tmp_path, segment_bytes=1024)
    assert again.next_offset == 300
    assert again.append([(None, b"next")]) == [300]
    assert [r.offset for r in again.read(0, max_records=1000)] == list(range(301))


def test_recovery_truncates_torn_write(tmp_path):
    log = make(tmp_path)
    log.append([(None, b"good-1"), (None, b"good-2")])
    log.close()
    seg = sorted((tmp_path / "p0").glob("*.log"))[-1]
    with open(seg, "ab") as f:
        f.write(b"\x00\x00\x00\x40garbage")  # half a frame, as after a crash
    again = make(tmp_path)
    assert values(again.read(0)) == [b"good-1", b"good-2"]
    assert again.append([(None, b"good-3")]) == [2]
    assert values(again.read(0)) == [b"good-1", b"good-2", b"good-3"]


def test_recovery_ignores_index_entries_past_end_of_data(tmp_path):
    log = make(tmp_path, index_interval_bytes=32)
    log.append([(None, b"x" * 40) for _ in range(20)])
    log.close()
    seg = sorted((tmp_path / "p0").glob("*.log"))[-1]
    size = seg.stat().st_size
    with open(seg, "r+b") as f:
        f.truncate(size // 2)  # lose the second half of the data
    again = make(tmp_path, index_interval_bytes=32)
    recs = again.read(0, max_records=100)
    assert [r.offset for r in recs] == list(range(len(recs)))
    assert again.next_offset == len(recs) < 20
    assert again.read(again.next_offset - 1, max_records=1)[0].offset == again.next_offset - 1


def test_size_retention_deletes_oldest_segments_only(tmp_path):
    log = make(tmp_path, segment_bytes=1024, retention_bytes=3000, retention_ms=None)
    log.append([(None, b"y" * 100) for _ in range(100)])
    before = len(log.segments)
    deleted = log.apply_retention()
    assert deleted > 0 and len(log.segments) == before - deleted
    assert log.size_bytes <= 3000 + 1024
    assert log.next_offset == 100  # end offset never moves backwards
    start = log.log_start_offset
    assert start > 0
    assert log.read(start, max_records=1)[0].offset == start
    with pytest.raises(OffsetOutOfRange):
        log.read(0)


def test_time_retention_keeps_active_segment(tmp_path):
    log = make(tmp_path, segment_bytes=1024, retention_ms=1000)
    log.append([(None, b"z" * 100) for _ in range(50)], timestamp=1_000)
    # Far in the future every segment is expired, but the active one stays.
    log.apply_retention(now=10_000_000)
    assert len(log.segments) == 1
    assert log.next_offset == 50
