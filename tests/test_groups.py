import pytest

from streamforge.broker import ProduceEntry
from streamforge.errors import IllegalGeneration, NotPartitionOwner, UnknownMember
from streamforge.groups import GroupCoordinator, Member, range_assign


class FakeClock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


@pytest.fixture
def setup(broker):
    broker.create_topic("orders", 4)
    broker.produce("orders", [ProduceEntry(f"v{i}".encode(), partition=i % 4) for i in range(40)])
    clock = FakeClock()
    broker.groups = GroupCoordinator(broker, broker.offsets, clock=clock)
    return broker, broker.groups, clock


def drain(gc, group, m, gen):
    out = []
    while True:
        batch = gc.poll(group, m, gen, max_records=100)
        if not batch:
            return out
        out += batch


def test_range_assignor():
    ms = [Member(mid, "c", ("t",), 10_000, 0) for mid in ("b", "a")]
    assert range_assign(ms, {"t": 5}) == {"a": {"t": [0, 1, 2]}, "b": {"t": [3, 4]}}
    many = [Member(f"m{i}", "c", ("t",), 10_000, 0) for i in range(3)]
    result = range_assign(many, {"t": 2})
    assert sorted(p for a in result.values() for p in a.get("t", [])) == [0, 1]


def test_single_member_gets_everything_and_reads_all(setup):
    _, gc, _ = setup
    j = gc.join("g", ["orders"])
    assert j["assignment"] == {"orders": [0, 1, 2, 3]}
    assert len(drain(gc, "g", j["member_id"], j["generation"])) == 40


def test_second_member_triggers_rebalance_and_partitions_split(setup):
    _, gc, _ = setup
    a = gc.join("g", ["orders"], client_id="a")
    b = gc.join("g", ["orders"], client_id="b")
    assert b["generation"] == a["generation"] + 1
    with pytest.raises(IllegalGeneration):
        gc.poll("g", a["member_id"], a["generation"])
    hb = gc.heartbeat("g", a["member_id"], a["generation"])
    assert hb["rebalanced"] is True
    parts_a = hb["assignment"]["orders"]
    parts_b = b["assignment"]["orders"]
    assert sorted(parts_a + parts_b) == [0, 1, 2, 3]
    assert not set(parts_a) & set(parts_b)  # each partition has exactly one owner


def test_at_least_once_redelivery_after_crash(setup):
    """Member A polls 40 records but only commits partition progress for 10.
    It crashes (session times out). Member B must get the 30 uncommitted
    records again: nothing is lost, some are delivered twice."""
    _, gc, clock = setup
    a = gc.join("g", ["orders"], session_timeout_ms=10_000)
    got = drain(gc, "g", a["member_id"], a["generation"])
    assert len(got) == 40
    gc.commit("g", a["member_id"], a["generation"], {("orders", 0): 10})  # all of p0

    clock.t += 11  # A stops heartbeating
    b = gc.join("g", ["orders"])
    with pytest.raises(UnknownMember):
        gc.heartbeat("g", a["member_id"], a["generation"])
    redelivered = drain(gc, "g", b["member_id"], b["generation"])
    assert len(redelivered) == 30
    assert {r["partition"] for r in redelivered} == {1, 2, 3}


def test_committed_progress_is_resumed(setup):
    _, gc, _ = setup
    a = gc.join("g", ["orders"])
    first = gc.poll("g", a["member_id"], a["generation"], max_records=15)
    gc.commit("g", a["member_id"], a["generation"])  # commit current positions
    gc.leave("g", a["member_id"])
    b = gc.join("g", ["orders"])
    rest = drain(gc, "g", b["member_id"], b["generation"])
    assert len(first) + len(rest) == 40  # no duplicates when commits are clean


def test_zombie_cannot_commit_after_losing_partition(setup):
    _, gc, _ = setup
    a = gc.join("g", ["orders"])
    gc.poll("g", a["member_id"], a["generation"])
    gc.join("g", ["orders"])  # rebalance
    with pytest.raises(IllegalGeneration):
        gc.commit("g", a["member_id"], a["generation"], {("orders", 0): 5})
    hb = gc.heartbeat("g", a["member_id"], a["generation"])
    lost = next(p for p in range(4) if p not in hb["assignment"]["orders"])
    with pytest.raises(NotPartitionOwner):
        gc.commit("g", a["member_id"], hb["generation"], {("orders", lost): 5})


def test_auto_offset_reset_latest(setup):
    broker, gc, _ = setup
    j = gc.join("fresh", ["orders"], auto_offset_reset="latest")
    assert gc.poll("fresh", j["member_id"], j["generation"]) == []
    broker.produce("orders", [ProduceEntry(b"new", partition=1)])
    got = gc.poll("fresh", j["member_id"], j["generation"])
    assert [r["record"].value for r in got] == [b"new"]


def test_describe_shows_lag_and_reset_offsets(setup):
    _, gc, _ = setup
    a = gc.join("g", ["orders"])
    gc.poll("g", a["member_id"], a["generation"], max_records=8)
    gc.commit("g", a["member_id"], a["generation"])
    d = gc.describe("g")
    assert d["state"] == "Stable" and d["total_lag"] == 40 - 8
    gc.leave("g", a["member_id"])
    gc.reset_offsets("g", "orders", "earliest")
    d = gc.describe("g")
    assert d["state"] == "Empty" and d["total_lag"] == 40


def test_independent_groups_each_see_all_records(setup):
    _, gc, _ = setup
    a = gc.join("billing", ["orders"])
    b = gc.join("analytics", ["orders"])
    assert len(drain(gc, "billing", a["member_id"], a["generation"])) == 40
    assert len(drain(gc, "analytics", b["member_id"], b["generation"])) == 40
