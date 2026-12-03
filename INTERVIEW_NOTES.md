# StreamForge: interview notes

Use this to explain the project in an interview. Read the code alongside it: every point below
points at a file.

## 30-second pitch

> "StreamForge is a Kafka-style event streaming broker I built from scratch in Python. Topics are
> split into partitions; each partition is an append-only log stored as segment files with a
> sparse offset index and CRC-checked records, so it recovers cleanly after a crash. Producers
> hash keys to partitions so per-key order is kept. Consumer groups split partitions between
> members, rebalance with generation numbers to fence zombie consumers, and give at-least-once
> delivery through committed offsets. It has retention, long polling, a FastAPI API with Swagger,
> a small web dashboard, a Python client, 48 tests including a concurrency test, CI, Docker and a live demo."

## Resume bullets (pick 2-3)

* Built a Kafka-style event streaming broker from scratch in Python: partitioned append-only
  segmented log with a sparse offset index, CRC32-checked binary records and crash recovery that
  truncates torn writes.
* Implemented consumer groups with range assignment, generation-based rebalancing, session
  timeouts and zombie fencing, giving at-least-once delivery via durable committed offsets.
* Exposed it through a FastAPI HTTP API with long polling and Swagger docs; 48 pytest tests
  (including an 8-thread ordering test), GitHub Actions CI on 3 Python versions, Docker, deployed
  on Render.
* Storage engine micro-benchmark: about 330k records/s produce and 440k records/s fetch
  (100-byte records, in-process, one run on a cloud container; see `scripts/bench.py`).

## Core concepts, in plain words

**Topic / partition / offset.** A topic is a named stream (`orders`). It is split into partitions
so it can be read in parallel. Inside a partition every record gets an offset: 0, 1, 2… Offsets
only grow, never change, and have no gaps.

**Why an append-only log?** Appending to the end of a file is the fastest thing a disk does
(sequential I/O). Records are never updated in place, so readers never block writers and any
consumer can re-read history by offset.

**Why segments?** Retention has to delete old data. Deleting a whole old file is O(1); cutting the
front off one giant file would mean rewriting it. So each partition is a list of segment files
named by their first offset (`log.py`, `segment.py`).

**Sparse index.** Storing the byte position of *every* offset would make the index as big as the
data. Instead we store one entry per ~4 KB. To find offset N: binary-search the segments by base
offset, binary-search the index for the closest entry ≤ N, then scan forward ≤ 4 KB
(`Segment._position_for`).

**Record format and CRC.** Each frame is `length | crc32 | offset | timestamp | key | value`
(`record.py`). The length lets a reader skip a frame; the CRC detects corruption. If the process
dies halfway through writing a frame, the CRC on that last frame fails on restart and the tail is
truncated (`Segment._recover`).

**Crash recovery cost.** On startup we trust the index and only re-validate the data after the
last index entry, so recovery reads about 4 KB per segment, not the whole log. Index entries that
point past the end of the data (index written, data lost) are dropped.

**Partitioning.** `murmur2(key) % partitions` (`partitioner.py`). Same key → same partition → same
order. I could not use Python's `hash()`: it is randomised per process, so a restart would send
keys to different partitions and break ordering. Keyless records go round-robin.

**Ordering under concurrency.** Each partition has one lock; offset assignment and the file
append happen under it. That makes the order of offsets the order of writes. The test starts 8
threads each sending 300 sequence-numbered records on its own key and checks every key comes out
0..299 in order and every partition's offsets are gap-free (`test_concurrent_producers_keep_per_key_order`).

**Consumer groups.** Several consumers share the work of a topic. Each partition is owned by exactly
one member at a time, so a partition's records are processed in order by one consumer. Different
groups are independent: `billing` and `analytics` each see every record.

**Rebalance and generations.** Any join, leave or session timeout bumps the group's generation and
re-assigns partitions (range assignor: contiguous chunks, deterministic). Poll and commit must
carry the current generation. A slow consumer that missed the rebalance gets
`ILLEGAL_GENERATION` and cannot commit over the new owner's progress. That is called **fencing**.

**At-least-once.** Polling moves an in-memory position; only commit is durable. If a consumer
processes records then crashes before committing, the next owner restarts from the last commit and
those records are delivered again. Records are never lost, but can be seen twice, so consumers
should be idempotent (e.g. upsert by order id).

* *At-most-once* would be: commit first, then process (a crash loses records).
* *Exactly-once* needs more: idempotent producers (sequence numbers per producer) plus
  transactions that commit output and offsets atomically. Kafka does this; StreamForge does not.

**Committed offset convention.** The committed offset is the *next* offset to read (last processed
+ 1), same as Kafka.

**Long polling.** Instead of clients calling in a tight loop, poll waits up to `max_wait_ms` on a
condition variable that every produce notifies. A version counter avoids the lost-wakeup race
(data arriving between "read found nothing" and "start waiting").

**Offset storage.** Commits are appended as JSON lines to `__consumer_offsets.log` (like Kafka's
internal compacted topic). On load, the last value per key wins; a torn last line is ignored; if
the file has grown much bigger than the number of keys, it is compacted by writing a temp file
and atomically renaming it.

**Retention.** A background thread deletes the oldest segments while they are older than
`retention_ms` or the partition is over `retention_bytes`. The active segment is never deleted,
so the next offset is never lost. Consumers whose committed offset was deleted jump to the oldest
available offset.

## Likely questions and answers

**Q: Why not just use a database table with an auto-increment id?**
A: A log gives sequential writes, cheap reads by offset, many independent readers without locks,
and replay. A table needs an index on every row, updates for "processed" flags, and contention on
the same rows.

**Q: How do you guarantee ordering?**
A: Only within a partition. One lock per partition serialises offset assignment, and the same key
always maps to the same partition. There is no global order across partitions, same as Kafka.

**Q: What happens if two producers write to the same partition at the same time?**
A: They queue on the partition's lock. Each batch gets a contiguous block of offsets. Batches to
different partitions run in parallel.

**Q: What if the broker crashes mid-write?**
A: The last frame is incomplete, its CRC fails at startup, and recovery truncates the file to the
last good frame. Records that were acknowledged were already flushed to the OS. With
`STREAMFORGE_FSYNC=1` they are also fsynced, which survives power loss at a big speed cost.

**Q: What is the difference between flush and fsync?**
A: `flush` moves data from Python's buffer to the OS page cache: safe if the process dies.
`fsync` forces the OS to write it to the disk: safe if the machine loses power.

**Q: A consumer is slow. What happens?**
A: Its lag grows (`GET /groups/{g}` shows lag per partition). If it stops heartbeating for longer
than its session timeout, it is removed and its partitions go to others. If it comes back, its
old generation is rejected.

**Q: More consumers than partitions?**
A: The extra consumers get no partitions and sit idle. Partitions are the unit of parallelism, so
you pick the partition count for the max consumer parallelism you expect.

**Q: Why does the server run with one worker?**
A: Partition locks and group state are in process memory. Two uvicorn workers would be two
separate brokers on the same files. Scaling out properly means multiple brokers each leading some
partitions, with a metadata service (ZooKeeper/KRaft in Kafka).

**Q: How would you add replication?**
A: Leader-follower per partition. Followers fetch from the leader like consumers; the leader
tracks which replicas are in sync (ISR) and only advances the "high watermark" (what consumers
may read) once all in-sync replicas have a record. Producers with `acks=all` wait for that.

**Q: Why HTTP and not a TCP protocol?**
A: Simpler to demo and test with Swagger. Kafka uses a binary protocol with batching, compression
and zero-copy `sendfile` from page cache to socket, which is a big part of its throughput.

**Q: Why is the dashboard plain JavaScript and not React?**
A: It is one page that only calls the public REST API, with no client-side state worth a
framework. Keeping it dependency-free means no build step: the backend serves one HTML file.
The point of the project is the broker; the dashboard is a window into it.

**Q: Why are route handlers `def` and not `async def`?**
A: The broker does blocking file I/O and blocks on condition variables during long polls. FastAPI
runs `def` handlers in a thread pool, so they don't freeze the event loop.

**Q: Time and space complexity of a read?**
A: O(log S) to find the segment, O(log I) to find the index entry, then O(index interval) bytes
of scanning, plus the size of the result. The index takes 8 bytes per ~4 KB of data.

**Q: What was hardest?**
A: Getting recovery right: deciding what to trust after a crash (the index can be ahead of the
data, the last frame can be torn) and testing it by deliberately corrupting files. And making
sure a consumer can never get stuck: reads always return at least one record even if it is
bigger than `max_bytes`.

## Numbers to remember

* 48 tests; CI on Python 3.11, 3.12, 3.13 plus a Docker build and container smoke test.
* Sparse index: 1 entry per 4 KB, 8 bytes each.
* Default segment 1 MiB, retention 7 days, session timeout 30 s, long-poll cap 10 s.
* Bench (in-process, 100-byte records, one run): ~330k rec/s produce, ~440k rec/s fetch.

## If asked "what would you do next?"

1. Replication with leader/follower and a high watermark.
2. Idempotent producer (producer id + sequence number) to drop duplicate retries.
3. Cooperative (incremental) rebalancing so only moved partitions pause.
4. Log compaction: keep only the latest record per key (for changelog topics).
5. A binary TCP protocol with batching and compression.
