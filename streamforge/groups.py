"""Consumer groups: membership, partition assignment, polling and offset commits.

How it fits together
--------------------
* Consumers *join* a group and say which topics they want. The coordinator gives
  each one a member id and an assignment (which partitions it owns).
* Every membership change (join, leave, session timeout) triggers a *rebalance*:
  the generation number goes up and partitions are re-assigned with a range
  assignor. Each partition is owned by exactly one member per generation.
* Members must send the current generation with every poll/commit. A member that
  missed a rebalance gets ILLEGAL_GENERATION and must heartbeat to pick up its new
  assignment. This *fences* zombies: a slow consumer that lost a partition cannot
  commit offsets over the new owner's progress.
* Delivery is **at-least-once**. Polling advances an in-memory position, but only
  a *commit* is durable. After a rebalance or crash the new owner restarts from the
  last committed offset, so records polled-but-not-committed are delivered again.
  Records are never skipped.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from .errors import (
    GroupNotFound,
    IllegalGeneration,
    InvalidRequest,
    NotPartitionOwner,
    OffsetOutOfRange,
    StreamForgeError,
    TopicNotFound,
    UnknownMember,
)
from .offsets import OffsetStore

if TYPE_CHECKING:
    from .broker import Broker

OffsetReset = Literal["earliest", "latest"]
TP = tuple[str, int]  # (topic, partition)


@dataclass
class Member:
    member_id: str
    client_id: str
    topics: tuple[str, ...]
    session_timeout_ms: int
    last_seen: float
    assignment: dict[str, list[int]] = field(default_factory=dict)

    def owns(self, topic: str, partition: int) -> bool:
        return partition in self.assignment.get(topic, ())


@dataclass
class Group:
    group_id: str
    auto_offset_reset: OffsetReset = "earliest"
    generation: int = 0
    members: dict[str, Member] = field(default_factory=dict)
    # In-memory fetch positions (next offset to hand out). Not durable: wiped on
    # every rebalance so new owners restart from the committed offset.
    positions: dict[TP, int] = field(default_factory=dict)
    rr_cursor: int = 0
    lock: threading.RLock = field(default_factory=threading.RLock)


def range_assign(members: list[Member], partition_counts: dict[str, int]) -> dict[str, dict[str, list[int]]]:
    """Range assignor: per topic, split partitions into contiguous ranges.

    With 5 partitions and 2 members (sorted by id): A gets [0, 1, 2], B gets [3, 4].
    Deterministic, so every run with the same members gives the same result.
    """
    result: dict[str, dict[str, list[int]]] = {m.member_id: {} for m in members}
    for topic, count in sorted(partition_counts.items()):
        subscribers = sorted((m for m in members if topic in m.topics), key=lambda m: m.member_id)
        if not subscribers:
            continue
        per, extra = divmod(count, len(subscribers))
        start = 0
        for i, m in enumerate(subscribers):
            n = per + (1 if i < extra else 0)
            if n:
                result[m.member_id][topic] = list(range(start, start + n))
            start += n
    return result


class GroupCoordinator:
    DEFAULT_SESSION_TIMEOUT_MS = 30_000
    MAX_WAIT_MS = 10_000

    def __init__(self, broker: Broker, offsets: OffsetStore, clock: Callable[[], float] = time.monotonic) -> None:
        self.broker = broker
        self.offsets = offsets
        self.clock = clock
        self._groups: dict[str, Group] = {}
        self._lock = threading.Lock()

    # ----------------------------------------------------------------- helpers
    def _group(self, group_id: str, create: bool = False) -> Group:
        with self._lock:
            group = self._groups.get(group_id)
            if group is None:
                if not create:
                    raise UnknownMember(f"group '{group_id}' has no active members")
                group = self._groups[group_id] = Group(group_id)
            return group

    def _member(self, group: Group, member_id: str) -> Member:
        member = group.members.get(member_id)
        if member is None:
            raise UnknownMember(
                f"member '{member_id}' is not in group '{group.group_id}' "
                "(it left or its session timed out); join again"
            )
        return member

    def _check_generation(self, group: Group, generation: int) -> None:
        if generation != group.generation:
            raise IllegalGeneration(
                f"generation {generation} is stale; current generation is {group.generation}. "
                "Send a heartbeat to get the new assignment.",
                current_generation=group.generation,
            )

    def _rebalance(self, group: Group) -> None:
        group.generation += 1
        group.positions.clear()
        counts: dict[str, int] = {}
        for m in group.members.values():
            for t in m.topics:
                try:
                    counts[t] = self.broker.get_topic(t).num_partitions
                except TopicNotFound:
                    pass  # topic deleted after the member subscribed
        assignment = range_assign(list(group.members.values()), counts)
        for m in group.members.values():
            m.assignment = assignment.get(m.member_id, {})

    def _expire(self, group: Group) -> bool:
        now = self.clock()
        dead = [
            m.member_id
            for m in group.members.values()
            if now - m.last_seen > m.session_timeout_ms / 1000
        ]
        for mid in dead:
            del group.members[mid]
        if dead:
            self._rebalance(group)
        return bool(dead)

    def _view(self, group: Group, member: Member) -> dict:
        return {
            "group_id": group.group_id,
            "member_id": member.member_id,
            "generation": group.generation,
            "assignment": member.assignment,
            "members": len(group.members),
        }

    # --------------------------------------------------------------- membership
    def join(
        self,
        group_id: str,
        topics: list[str],
        *,
        member_id: str | None = None,
        client_id: str = "client",
        session_timeout_ms: int = DEFAULT_SESSION_TIMEOUT_MS,
        auto_offset_reset: OffsetReset = "earliest",
    ) -> dict:
        if not topics:
            raise InvalidRequest("subscribe to at least one topic")
        if not 1000 <= session_timeout_ms <= 300_000:
            raise InvalidRequest("session_timeout_ms must be between 1000 and 300000")
        for t in topics:
            self.broker.get_topic(t)  # raises TopicNotFound
        group = self._group(group_id, create=True)
        with group.lock:
            self._expire(group)
            subscription = tuple(sorted(set(topics)))
            if member_id is not None:
                member = self._member(group, member_id)
                member.last_seen = self.clock()
                if member.topics != subscription:
                    member.topics = subscription
                    self._rebalance(group)
                return self._view(group, member)
            if not group.members:
                group.auto_offset_reset = auto_offset_reset
            member = Member(
                member_id=f"{client_id}-{uuid.uuid4().hex[:12]}",
                client_id=client_id,
                topics=subscription,
                session_timeout_ms=session_timeout_ms,
                last_seen=self.clock(),
            )
            group.members[member.member_id] = member
            self._rebalance(group)
            return self._view(group, member)

    def heartbeat(self, group_id: str, member_id: str, generation: int) -> dict:
        group = self._group(group_id)
        with group.lock:
            self._expire(group)
            member = self._member(group, member_id)
            member.last_seen = self.clock()
            view = self._view(group, member)
            view["rebalanced"] = generation != group.generation
            return view

    def leave(self, group_id: str, member_id: str) -> None:
        group = self._group(group_id)
        with group.lock:
            self._member(group, member_id)
            del group.members[member_id]
            self._rebalance(group)

    def expire_all(self) -> int:
        """Remove members whose session timed out, in every group."""
        with self._lock:
            groups = list(self._groups.values())
        expired = 0
        for g in groups:
            with g.lock:
                before = len(g.members)
                self._expire(g)
                expired += before - len(g.members)
        return expired

    # ------------------------------------------------------------------ polling
    def _position(self, group: Group, topic: str, partition: int) -> int:
        tp = (topic, partition)
        if tp in group.positions:
            return group.positions[tp]
        log = self.broker.get_topic(topic).partition(partition)
        committed = self.offsets.get(group.group_id, topic, partition)
        if committed is None:
            pos = log.log_start_offset if group.auto_offset_reset == "earliest" else log.next_offset
        else:
            # Committed data may have been deleted by retention: jump to the oldest.
            pos = min(max(committed, log.log_start_offset), log.next_offset)
        group.positions[tp] = pos
        return pos

    def _owned(self, member: Member) -> list[TP]:
        return [(t, p) for t, parts in sorted(member.assignment.items()) for p in parts]

    def poll(
        self,
        group_id: str,
        member_id: str,
        generation: int,
        *,
        max_records: int = 100,
        max_wait_ms: int = 0,
    ) -> list[dict]:
        if not 1 <= max_records <= 1000:
            raise InvalidRequest("max_records must be between 1 and 1000")
        max_wait_ms = max(0, min(max_wait_ms, self.MAX_WAIT_MS))
        deadline = time.monotonic() + max_wait_ms / 1000
        group = self._group(group_id)
        while True:
            version = self.broker.data_version
            with group.lock:
                self._expire(group)
                member = self._member(group, member_id)
                self._check_generation(group, generation)
                member.last_seen = self.clock()
                records = self._collect(group, member, max_records)
            remaining = deadline - time.monotonic()
            if records or remaining <= 0:
                return records
            self.broker.wait_for_data(version, remaining)

    def _collect(self, group: Group, member: Member, max_records: int) -> list[dict]:
        owned = self._owned(member)
        if not owned:
            return []
        # Rotate the starting partition each poll so one busy partition
        # cannot starve the others.
        start = group.rr_cursor % len(owned)
        group.rr_cursor += 1
        out: list[dict] = []
        for topic, partition in owned[start:] + owned[:start]:
            if len(out) >= max_records:
                break
            try:
                log = self.broker.get_topic(topic).partition(partition)
            except StreamForgeError:
                continue
            pos = self._position(group, topic, partition)
            try:
                batch = log.read(pos, max_records=max_records - len(out))
            except OffsetOutOfRange as e:
                group.positions[(topic, partition)] = int(e.details["log_start_offset"])
                continue
            for r in batch:
                out.append({"topic": topic, "partition": partition, "record": r})
            if batch:
                group.positions[(topic, partition)] = batch[-1].offset + 1
        return out

    # ------------------------------------------------------------------ commits
    def commit(
        self,
        group_id: str,
        member_id: str,
        generation: int,
        offsets: dict[TP, int] | None = None,
    ) -> dict[TP, int]:
        """Commit offsets (the *next* offset to read, Kafka convention).

        With ``offsets=None`` the member's current positions are committed, i.e.
        "everything I have polled so far is processed".
        """
        group = self._group(group_id)
        with group.lock:
            self._expire(group)
            member = self._member(group, member_id)
            self._check_generation(group, generation)
            member.last_seen = self.clock()
            if offsets is None:
                offsets = {tp: pos for tp, pos in group.positions.items() if member.owns(*tp)}
            for (topic, partition), offset in offsets.items():
                if not member.owns(topic, partition):
                    raise NotPartitionOwner(
                        f"member does not own {topic}[{partition}] in generation {group.generation}"
                    )
                end = self.broker.get_topic(topic).partition(partition).next_offset
                if not 0 <= offset <= end:
                    raise InvalidRequest(f"offset {offset} for {topic}[{partition}] must be in [0, {end}]")
            self.offsets.commit(group_id, offsets)
            return offsets

    def reset_offsets(self, group_id: str, topic: str, to: str | int) -> dict[TP, int]:
        """Admin operation: move a group's committed offsets (only when it is empty)."""
        with self._lock:
            group = self._groups.get(group_id)
        if group is not None:
            with group.lock:
                self._expire(group)
                if group.members:
                    raise InvalidRequest("stop all consumers in the group before resetting offsets")
        t = self.broker.get_topic(topic)
        new: dict[TP, int] = {}
        for p, log in enumerate(t.partitions):
            if to == "earliest":
                new[(topic, p)] = log.log_start_offset
            elif to == "latest":
                new[(topic, p)] = log.next_offset
            else:
                new[(topic, p)] = min(max(int(to), log.log_start_offset), log.next_offset)
        self.offsets.commit(group_id, new)
        return new

    # ----------------------------------------------------------------- describe
    def describe(self, group_id: str) -> dict:
        with self._lock:
            group = self._groups.get(group_id)
        members: list[dict] = []
        generation = 0
        if group is not None:
            with group.lock:
                self._expire(group)
                generation = group.generation
                members = [
                    {
                        "member_id": m.member_id,
                        "client_id": m.client_id,
                        "topics": list(m.topics),
                        "assignment": m.assignment,
                    }
                    for m in group.members.values()
                ]
        committed = self.offsets.for_group(group_id)
        if group is None and not committed:
            raise GroupNotFound(f"group '{group_id}' does not exist")
        topics = {t for t, _ in committed} | {t for m in members for t in m["topics"]}
        partitions = []
        total_lag = 0
        for topic in sorted(topics):
            try:
                t = self.broker.get_topic(topic)
            except TopicNotFound:
                continue
            for p, log in enumerate(t.partitions):
                c = committed.get((topic, p))
                end = log.next_offset
                # No commit yet: everything still in the log is unread.
                lag = end - max(c if c is not None else 0, log.log_start_offset)
                total_lag += lag
                partitions.append(
                    {"topic": topic, "partition": p, "committed_offset": c, "log_end_offset": end, "lag": lag}
                )
        return {
            "group_id": group_id,
            "state": "Stable" if members else "Empty",
            "generation": generation,
            "members": members,
            "offsets": partitions,
            "total_lag": total_lag,
        }

    def list_groups(self) -> list[str]:
        with self._lock:
            active = {g for g, grp in self._groups.items() if grp.members}
        return sorted(active | self.offsets.groups())
