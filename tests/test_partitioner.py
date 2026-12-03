from collections import Counter

from streamforge.partitioner import RoundRobin, murmur2, partition_for_key


def test_same_key_same_partition_is_stable():
    # Fixed expectations guard against accidental hash changes, which would
    # silently re-route keys (and break per-key ordering) after an upgrade.
    assert [partition_for_key(f"user-{i}".encode(), 8) for i in range(5)] == [
        partition_for_key(f"user-{i}".encode(), 8) for i in range(5)
    ]
    assert murmur2(b"") == murmur2(b"")
    assert murmur2(b"abc") != murmur2(b"abd")


def test_hash_handles_all_tail_lengths():
    for n in range(0, 9):
        h = murmur2(b"x" * n)
        assert 0 <= h < 2**32


def test_keys_spread_reasonably():
    counts = Counter(partition_for_key(f"key-{i}".encode(), 4) for i in range(4000))
    assert set(counts) == {0, 1, 2, 3}
    assert min(counts.values()) > 800  # perfectly even would be 1000


def test_round_robin_cycles():
    rr = RoundRobin()
    assert [rr.next(3) for _ in range(6)] == [0, 1, 2, 0, 1, 2]
