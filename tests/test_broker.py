import threading
from collections import defaultdict

import pytest

from streamforge.broker import Broker, ProduceEntry
from streamforge.errors import InvalidRequest, PartitionNotFound, TopicAlreadyExists, TopicNotFound


def test_topic_lifecycle(broker):
    broker.create_topic("orders", 3)
    assert [t.name for t in broker.list_topics()] == ["orders"]
    with pytest.raises(TopicAlreadyExists):
        broker.create_topic("orders", 3)
    broker.delete_topic("orders")
    with pytest.raises(TopicNotFound):
        broker.get_topic("orders")


@pytest.mark.parametrize("bad", ["", "a b", "../etc", "x" * 101, ".."])
def test_rejects_bad_topic_names(broker, bad):
    with pytest.raises(InvalidRequest):
        broker.create_topic(bad, 1)


def test_key_routing_and_explicit_partition(broker):
    broker.create_topic("t", 4)
    res = broker.produce("t", [ProduceEntry(b"v", key=b"same") for _ in range(10)])
    assert len({r.partition for r in res}) == 1
    assert [r.offset for r in res] == list(range(10))
    assert broker.produce("t", [ProduceEntry(b"v", partition=2)])[0].partition == 2
    with pytest.raises(PartitionNotFound):
        broker.produce("t", [ProduceEntry(b"v", partition=9)])


def test_keyless_records_round_robin(broker):
    broker.create_topic("t", 3)
    res = broker.produce("t", [ProduceEntry(b"v") for _ in range(6)])
    assert sorted(r.partition for r in res) == [0, 0, 1, 1, 2, 2]


def test_everything_survives_restart(tmp_path):
    b = Broker(tmp_path)
    b.create_topic("orders", 2)
    b.produce("orders", [ProduceEntry(f"{i}".encode(), key=f"k{i}".encode()) for i in range(50)])
    b.offsets.commit("g", {("orders", 0): 3})
    b.close()

    b2 = Broker(tmp_path)
    assert b2.get_topic("orders").describe()["total_records"] == 50
    assert b2.offsets.get("g", "orders", 0) == 3
    b2.close()


def test_concurrent_producers_keep_per_key_order(broker):
    """8 threads hammer the same topic. For every key, offsets must follow the
    order the records were sent, and each partition's offsets must be a gap-free
    0..n-1 sequence with no duplicates."""
    broker.create_topic("events", 4)
    threads, per_thread = 8, 300

    def worker(tid: int) -> None:
        for seq in range(per_thread):
            key = f"key-{tid}".encode()
            broker.produce("events", [ProduceEntry(f"{tid}:{seq}".encode(), key=key)])

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()

    seen = defaultdict(list)
    total = 0
    for p in range(4):
        recs = broker.fetch("events", p, 0, max_records=1000)
        offset = 0
        all_recs = []
        while recs:
            all_recs += recs
            offset = recs[-1].offset + 1
            recs = broker.fetch("events", p, offset, max_records=1000)
        assert [r.offset for r in all_recs] == list(range(len(all_recs)))
        for r in all_recs:
            tid, seq = r.value.decode().split(":")
            seen[tid].append(int(seq))
        total += len(all_recs)

    assert total == threads * per_thread
    for tid, seqs in seen.items():
        assert seqs == list(range(per_thread)), f"key {tid} out of order"


def test_long_poll_fetch_wakes_up_on_produce(broker):
    broker.create_topic("t", 1)
    result = {}

    def reader():
        result["records"] = broker.fetch("t", 0, 0, max_wait_ms=5000)

    th = threading.Thread(target=reader)
    th.start()
    threading.Timer(0.2, lambda: broker.produce("t", [ProduceEntry(b"hi")])).start()
    th.join(timeout=5)
    assert [r.value for r in result["records"]] == [b"hi"]


def test_retention_runs_across_topics(tmp_path):
    b = Broker(tmp_path)
    b.create_topic("t", 1, segment_bytes=1024, retention_bytes=2048, retention_ms=None)
    b.produce("t", [ProduceEntry(b"x" * 100) for _ in range(100)])
    assert b.run_retention() > 0
    assert b.get_topic("t").partition(0).log_start_offset > 0
    b.close()
