"""Choosing a partition for a record.

* Explicit partition given by the producer: use it.
* Record has a key: ``murmur2(key) % num_partitions``. The same key always lands
  on the same partition, which is what gives per-key ordering.
* No key: round-robin, so load spreads evenly.

murmur2 is the hash Apache Kafka's default partitioner uses. Python's built-in
``hash()`` cannot be used: it is randomised per process (PYTHONHASHSEED), so the
same key would map to different partitions after a restart.
"""

from __future__ import annotations

import itertools
import threading

_M = 0x5BD1E995
_SEED = 0x9747B28C
_MASK = 0xFFFFFFFF


def murmur2(data: bytes) -> int:
    """32-bit murmur2 hash, returned as an unsigned int."""
    length = len(data)
    h = (_SEED ^ length) & _MASK
    full = length & ~3
    for i in range(0, full, 4):
        k = data[i] | (data[i + 1] << 8) | (data[i + 2] << 16) | (data[i + 3] << 24)
        k = (k * _M) & _MASK
        k ^= k >> 24
        k = (k * _M) & _MASK
        h = (h * _M) & _MASK
        h ^= k
    extra = length & 3
    if extra >= 3:
        h ^= data[full + 2] << 16
    if extra >= 2:
        h ^= data[full + 1] << 8
    if extra >= 1:
        h ^= data[full]
        h = (h * _M) & _MASK
    h ^= h >> 13
    h = (h * _M) & _MASK
    h ^= h >> 15
    return h


def partition_for_key(key: bytes, num_partitions: int) -> int:
    return (murmur2(key) & 0x7FFFFFFF) % num_partitions


class RoundRobin:
    """Thread-safe round-robin counter for keyless records."""

    def __init__(self) -> None:
        self._counter = itertools.count()
        self._lock = threading.Lock()

    def next(self, num_partitions: int) -> int:
        with self._lock:
            return next(self._counter) % num_partitions
