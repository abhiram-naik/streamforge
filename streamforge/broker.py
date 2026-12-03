"""The Broker ties everything together: topics, produce/fetch, groups, retention.

On-disk layout::

    <data_dir>/
        topics/
            orders/
                topic.json                      # partitions + config
                0/00000000000000000000.log      # partition 0, first segment
                0/00000000000000000000.index
                1/...
        __consumer_offsets.log                  # committed group offsets

Everything is rebuilt from these files on startup, so a restarted broker keeps
all topics, records and committed offsets.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, replace
from pathlib import Path

from .errors import InvalidRequest, TopicAlreadyExists, TopicNotFound
from .groups import GroupCoordinator
from .log import LogConfig, now_ms
from .offsets import OffsetStore
from .partitioner import RoundRobin, partition_for_key
from .record import Record
from .topic import Topic, validate_topic_name

log = logging.getLogger("streamforge")


@dataclass(frozen=True)
class ProduceEntry:
    value: bytes
    key: bytes | None = None
    partition: int | None = None


@dataclass(frozen=True)
class ProduceResult:
    partition: int
    offset: int
    timestamp: int


class Broker:
    def __init__(
        self,
        data_dir: str | Path,
        *,
        default_config: LogConfig | None = None,
        retention_check_interval_s: float = 30.0,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.topics_dir = self.data_dir / "topics"
        self.topics_dir.mkdir(parents=True, exist_ok=True)
        self.default_config = default_config or LogConfig()
        self.retention_check_interval_s = retention_check_interval_s

        self._lock = threading.RLock()
        self._topics: dict[str, Topic] = {}
        self._round_robin: dict[str, RoundRobin] = defaultdict(RoundRobin)

        # Bumped on every produce. Long-polling consumers wait for it to change.
        self._data_cond = threading.Condition()
        self.data_version = 0

        self.started_at = time.time()
        self.metrics = defaultdict(int)
        self._metrics_lock = threading.Lock()

        for meta in sorted(self.topics_dir.glob("*/topic.json")):
            topic = Topic.load(meta.parent)
            self._topics[topic.name] = topic
        if self._topics:
            log.info("recovered %d topic(s) from %s", len(self._topics), self.topics_dir)

        self.offsets = OffsetStore(self.data_dir / "__consumer_offsets.log", fsync=self.default_config.fsync)
        self.groups = GroupCoordinator(self, self.offsets)

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ topics
    def create_topic(self, name: str, partitions: int = 1, **overrides) -> Topic:
        validate_topic_name(name)
        allowed = set(LogConfig.__dataclass_fields__)
        unknown = set(overrides) - allowed
        if unknown:
            raise InvalidRequest(f"unknown config keys: {sorted(unknown)}")
        config = replace(self.default_config, **{k: v for k, v in overrides.items() if v is not None})
        if config.segment_bytes < 1024:
            raise InvalidRequest("segment_bytes must be at least 1024")
        with self._lock:
            if name in self._topics:
                raise TopicAlreadyExists(f"topic '{name}' already exists")
            topic = Topic.create(self.topics_dir / name, name, partitions, config)
            self._topics[name] = topic
            return topic

    def get_topic(self, name: str) -> Topic:
        with self._lock:
            topic = self._topics.get(name)
        if topic is None:
            raise TopicNotFound(f"topic '{name}' does not exist")
        return topic

    def list_topics(self) -> list[Topic]:
        with self._lock:
            return [self._topics[n] for n in sorted(self._topics)]

    def delete_topic(self, name: str) -> None:
        with self._lock:
            topic = self._topics.pop(name, None)
            if topic is None:
                raise TopicNotFound(f"topic '{name}' does not exist")
            self._round_robin.pop(name, None)
        topic.delete()
        self.offsets.delete_topic(name)

    # ----------------------------------------------------------------- produce
    def produce(self, topic_name: str, entries: list[ProduceEntry]) -> list[ProduceResult]:
        """Append records. Results come back in the same order as ``entries``.

        Records are grouped by partition and each group is appended in one call,
        so a batch's records for one partition are contiguous and in order.
        """
        if not entries:
            raise InvalidRequest("send at least one record")
        topic = self.get_topic(topic_name)
        n = topic.num_partitions
        by_partition: dict[int, list[int]] = defaultdict(list)
        for i, e in enumerate(entries):
            if e.partition is not None:
                p = e.partition
                topic.partition(p)  # validates the index
            elif e.key is not None:
                p = partition_for_key(e.key, n)
            else:
                p = self._round_robin[topic_name].next(n)
            by_partition[p].append(i)

        ts = now_ms()
        results: list[ProduceResult | None] = [None] * len(entries)
        total_bytes = 0
        for p, idxs in by_partition.items():
            offsets = topic.partition(p).append([(entries[i].key, entries[i].value) for i in idxs], ts)
            for i, off in zip(idxs, offsets, strict=True):
                results[i] = ProduceResult(p, off, ts)
                total_bytes += len(entries[i].value) + len(entries[i].key or b"")

        with self._data_cond:
            self.data_version += 1
            self._data_cond.notify_all()
        self._count(records_in=len(entries), bytes_in=total_bytes, **{f"topic.{topic_name}.records_in": len(entries)})
        return results  # type: ignore[return-value]

    def wait_for_data(self, seen_version: int, timeout_s: float) -> None:
        """Block until something is produced after ``seen_version`` (or timeout)."""
        with self._data_cond:
            self._data_cond.wait_for(lambda: self.data_version != seen_version, timeout=timeout_s)

    # ------------------------------------------------------------------- fetch
    def fetch(
        self,
        topic_name: str,
        partition: int,
        offset: int,
        *,
        max_records: int = 100,
        max_bytes: int = 1024 * 1024,
        max_wait_ms: int = 0,
    ) -> list[Record]:
        """Low-level read of one partition from an explicit offset (no group)."""
        if not 1 <= max_records <= 1000:
            raise InvalidRequest("max_records must be between 1 and 1000")
        log_ = self.get_topic(topic_name).partition(partition)
        records = log_.read(offset, max_records=max_records, max_bytes=max_bytes)
        if not records and max_wait_ms > 0:
            if log_.wait_for(offset, min(max_wait_ms, GroupCoordinator.MAX_WAIT_MS) / 1000):
                records = log_.read(offset, max_records=max_records, max_bytes=max_bytes)
        self._count(records_out=len(records))
        return records

    # --------------------------------------------------------------- retention
    def run_retention(self, now: int | None = None) -> int:
        deleted = 0
        for topic in self.list_topics():
            for p in topic.partitions:
                deleted += p.apply_retention(now)
        if deleted:
            log.info("retention deleted %d segment(s)", deleted)
            self._count(segments_deleted=deleted)
        return deleted

    # ----------------------------------------------------------------- metrics
    def _count(self, **values: int) -> None:
        with self._metrics_lock:
            for k, v in values.items():
                self.metrics[k] += v

    def stats(self) -> dict:
        with self._metrics_lock:
            counters = dict(self.metrics)
        topics = self.list_topics()
        return {
            "uptime_s": round(time.time() - self.started_at, 1),
            "topics": len(topics),
            "partitions": sum(t.num_partitions for t in topics),
            "stored_bytes": sum(p.size_bytes for t in topics for p in t.partitions),
            "consumer_groups": len(self.groups.list_groups()),
            "counters": counters,
        }

    # -------------------------------------------------------------- lifecycle
    def start_background(self) -> None:
        """Start the housekeeping thread (session expiry + retention)."""
        if self._thread is not None:
            return

        def loop() -> None:
            last_retention = 0.0
            while not self._stop.wait(1.0):
                try:
                    self.groups.expire_all()
                    if time.monotonic() - last_retention >= self.retention_check_interval_s:
                        last_retention = time.monotonic()
                        self.run_retention()
                except Exception:  # keep the thread alive no matter what
                    log.exception("housekeeping failed")

        self._thread = threading.Thread(target=loop, name="streamforge-housekeeping", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        for t in self.list_topics():
            t.close()
        self.offsets.close()
