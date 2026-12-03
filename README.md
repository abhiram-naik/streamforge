# StreamForge

[![CI](https://github.com/abhiram-naik/streamforge/actions/workflows/ci.yml/badge.svg)](https://github.com/abhiram-naik/streamforge/actions/workflows/ci.yml)

**A Kafka-style event streaming broker built from scratch in Python.** Topics are split into
partitions, each partition is an append-only log stored in segment files on disk, and consumer
groups share the partitions between them with committed offsets and at-least-once delivery.

**Live demo:** https://streamforge-nbhx.onrender.com (dashboard) · [API docs](https://streamforge-nbhx.onrender.com/docs) (free tier: first load after idle takes about 50 seconds)

> No Kafka, no database, no message-queue library. The storage engine, binary record format,
> crash recovery, partitioner, group coordinator and retention cleaner are all in this repo
> (about 2,100 lines of Python, plus 48 tests).

![StreamForge dashboard](docs/dashboard.png)

---

## Features

| Area | What it does |
| --- | --- |
| **Partitioned topics** | Each topic has 1-64 partitions. Records with the same key always go to the same partition (murmur2 hash), so per-key order is preserved. Keyless records are spread round-robin. |
| **Append-only segmented log** | Each partition is a list of segment files (`.log` + sparse `.index`). New segments roll at a size limit. Offsets are gap-free and assigned under a per-partition lock. |
| **Binary record format with CRC32** | Every record frame carries a checksum. On startup, a torn write at the end of the log (crash mid-append) is detected and truncated. |
| **Sparse offset index** | One index entry per ~4 KB of data. Finding an offset = binary search + a short scan. |
| **Consumer groups** | Join / heartbeat / poll / commit / leave. Partitions are split between members with a range assignor; any membership change triggers a rebalance with a new **generation**. |
| **At-least-once delivery** | Only committed offsets are durable. After a crash or rebalance the new owner resumes from the last commit, so uncommitted records are re-delivered, never skipped. |
| **Zombie fencing** | Polls and commits carry the generation. A consumer that missed a rebalance gets `ILLEGAL_GENERATION` and cannot overwrite the new owner's offsets. |
| **Session timeouts** | Members that stop heartbeating are removed and their partitions are reassigned. |
| **Long polling** | `max_wait_ms` makes a fetch or poll wait for new data instead of busy-looping. |
| **Retention** | Background cleaner deletes whole old segments by age (`retention_ms`) or size (`retention_bytes`). The active segment is never deleted. |
| **Durable restarts** | Topics, records and committed offsets are rebuilt from disk on startup. |
| **HTTP API + Swagger** | FastAPI with typed request/response models and consistent JSON errors (`{"error": "UNKNOWN_TOPIC", ...}`). |
| **Web dashboard** | A single page (plain HTML + JavaScript, no framework) served at `/`: live topic and partition view, message browser, a produce form, a "try a consumer" panel (join, poll, commit, leave) and consumer-group lag. It only uses the public API. |
| **Python client** | `Producer` and `Consumer` classes; the consumer heartbeats in the background and re-syncs after rebalances automatically. |

## Architecture

```mermaid
flowchart LR
    P[Producers] -->|POST /topics/t/records| API[FastAPI layer]
    C[Consumer group members] -->|join / poll / commit| API
    API --> B[Broker]
    B --> PART[Partitioner<br/>murmur2 / round-robin]
    B --> GC[Group coordinator<br/>assignment, generations,<br/>session timeouts]
    PART --> L0[Partition 0 log]
    PART --> L1[Partition 1 log]
    L0 --> S0[segment 0 .log/.index]
    L0 --> S1[segment 1200 .log/.index]
    GC --> OS[(Offset store<br/>__consumer_offsets.log)]
    H[Housekeeping thread] -->|retention + expiry| B
```

**Write path:** API → partitioner picks the partition → the partition lock is taken → offsets
assigned → frames encoded with CRC → appended to the active segment (rolling a new segment if
full) → sparse index updated → waiting long-pollers are woken.

**Read path:** find the segment by binary search on base offsets → find the byte position by
binary search on the sparse index → scan forward and decode frames.

### On-disk layout

```
data/
├── topics/
│   └── orders/
│       ├── topic.json                     # partitions + config (written atomically)
│       ├── 0/
│       │   ├── 00000000000000000000.log   # records 0..1199
│       │   ├── 00000000000000000000.index
│       │   ├── 00000000000000001200.log   # active segment
│       │   └── 00000000000000001200.index
│       └── 1/ ...
└── __consumer_offsets.log                 # one JSON line per commit, compacted on startup
```

### Record frame

```
| length u32 | crc32 u32 | offset u64 | timestamp i64 | key_len i32 | key | value_len i32 | value |
```

`key_len = -1` means no key. The CRC covers everything after the CRC field.

## Delivery guarantees

| Guarantee | How |
| --- | --- |
| Order within a partition | One lock per partition assigns offsets; readers see records in offset order. |
| Order per key | Same key → same partition (deterministic hash, not Python's randomised `hash()`). |
| No gaps or duplicate offsets | Tested with 8 concurrent producer threads (see `tests/test_broker.py`). |
| At-least-once consumption | Commit after processing. Uncommitted records are re-delivered after a crash or rebalance (`tests/test_groups.py`). |
| Durability | Data is flushed to the OS on every append. Set `STREAMFORGE_FSYNC=1` to also `fsync` (slower, survives power loss). |

## Quick start

```bash
git clone https://github.com/abhiram-naik/streamforge.git
cd streamforge
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

SEED_DEMO=1 uvicorn streamforge.main:app --reload       # Windows: set SEED_DEMO=1 first
```

Open http://localhost:8000 for the dashboard, or http://localhost:8000/docs for the API. With `SEED_DEMO=1` the broker starts with three demo topics
(`orders`, `payments`, `clickstream`) and a consumer group `analytics` that is half-way through
`orders`.

Or with Docker:

```bash
docker build -t streamforge .
docker run -p 8000:8000 -e SEED_DEMO=1 streamforge
```

### Try it with curl

```bash
# create a topic with 3 partitions
curl -X POST localhost:8000/topics -H 'content-type: application/json' \
  -d '{"name": "signups", "partitions": 3}'

# produce: same key -> same partition -> ordered
curl -X POST localhost:8000/topics/signups/records -H 'content-type: application/json' \
  -d '{"records": [{"key": "user-1", "value": {"step": 1}}, {"key": "user-1", "value": {"step": 2}}]}'

# read partition 0 from offset 0
curl 'localhost:8000/topics/signups/partitions/0/records?offset=0'

# consume as a group
curl -X POST localhost:8000/groups/mailer/join -H 'content-type: application/json' \
  -d '{"topics": ["signups"]}'
# -> {"member_id": "consumer-...", "generation": 1, "assignment": {"signups": [0, 1, 2]}}
curl -X POST localhost:8000/groups/mailer/poll -H 'content-type: application/json' \
  -d '{"member_id": "<id>", "generation": 1, "max_wait_ms": 5000}'
curl -X POST localhost:8000/groups/mailer/commit -H 'content-type: application/json' \
  -d '{"member_id": "<id>", "generation": 1}'
curl localhost:8000/groups/mailer       # members, committed offsets, lag
```

### Python client

```python
from streamforge.client import Producer, Consumer

Producer("http://localhost:8000").send("orders", {"order_id": 7}, key="user-42")

with Consumer("http://localhost:8000", group="billing", topics=["orders"]) as consumer:
    while True:
        for r in consumer.poll(max_wait_ms=5000):
            print(r["partition"], r["offset"], r["value"])
        consumer.commit()   # after processing -> at-least-once
```

Runnable versions: `python examples/producer.py` and `python examples/consumer.py`. Start two
consumers in two terminals to watch the partitions get split between them.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/topics` | List topics with per-partition offsets and sizes |
| POST | `/topics` | Create a topic (`partitions`, optional `retention_ms`, `retention_bytes`, `segment_bytes`) |
| GET | `/topics/{topic}` | Describe one topic |
| DELETE | `/topics/{topic}` | Delete a topic (admin) |
| POST | `/topics/{topic}/records` | Produce up to 500 records (`key`, `value`, optional `partition`) |
| GET | `/topics/{topic}/partitions/{p}/records` | Read from an offset (`offset`, `max_records`, `max_wait_ms`) |
| GET | `/groups` | List consumer groups |
| GET | `/groups/{group}` | Members, assignments, committed offsets and lag |
| POST | `/groups/{group}/join` | Join and get a member id, generation and assignment |
| POST | `/groups/{group}/heartbeat` | Keep the session alive; returns the latest assignment |
| POST | `/groups/{group}/poll` | Get records from your partitions (supports long polling) |
| POST | `/groups/{group}/commit` | Commit given offsets, or everything polled so far |
| POST | `/groups/{group}/leave` | Leave cleanly (triggers an immediate rebalance) |
| POST | `/groups/{group}/reset-offsets` | Replay from `earliest`, skip to `latest`, or jump to an offset (admin, group must be empty) |
| POST | `/admin/retention` | Run the retention cleaner now (admin) |
| GET | `/metrics` | Counters: records/bytes in and out, stored bytes, topics, groups |
| GET | `/health` | Liveness check |
| GET | `/` | Web dashboard |

Errors always look like `{"error": "<CODE>", "message": "...", "details": {...}}` with a matching
HTTP status (404 unknown topic/member/group, 409 stale generation or not the owner,
413 record too large, 416 offset out of range, 422 invalid request, 403 admin only).

## Configuration

| Env var | Default | Meaning |
| --- | --- | --- |
| `STREAMFORGE_DATA_DIR` | `./data` | Where logs and offsets are stored |
| `STREAMFORGE_SEGMENT_BYTES` | 1 MiB | Default segment size |
| `STREAMFORGE_RETENTION_MS` | 7 days | Default time-based retention |
| `STREAMFORGE_RETENTION_BYTES` | unlimited | Default size limit per partition |
| `STREAMFORGE_RETENTION_CHECK_S` | 30 | How often the retention cleaner runs |
| `STREAMFORGE_FSYNC` | `0` | `1` = fsync every append |
| `STREAMFORGE_MAX_TOPICS` | 1000 | Topic limit (the public demo uses 50) |
| `STREAMFORGE_ADMIN_TOKEN` | unset | If set, delete/reset/retention calls need header `X-Admin-Token` |
| `SEED_DEMO` | `0` | `1` = create demo topics on an empty broker |

## Performance

`scripts/bench.py` measures the storage engine in-process (no HTTP), 4 partitions, 100-byte
values, batches of 500. One run on the build machine (a cloud Linux container) gave:

```
produce: 200,000 records x 100 B in 0.61s = 328,127 rec/s
fetch:   200,000 records in 0.46s = 438,271 rec/s
```

Your numbers will differ with hardware and disk. Throughput over HTTP is much lower and is
dominated by JSON encoding and request overhead, not by the log.

## Testing

```bash
pytest -v        # 48 tests
ruff check .
```

What the tests cover:

* **Storage:** record encoding and CRC, segment rolling, reads across segments, sparse index
  lookups, records bigger than the read buffer, restart recovery, torn-write truncation,
  index entries pointing past lost data, time- and size-based retention.
* **Concurrency:** 8 threads × 300 records produced at the same time; every partition's offsets
  are gap-free and every key's records come out in the order they were sent.
* **Consumer groups:** range assignment, rebalance on join, session timeout, at-least-once
  re-delivery after a crash, resume from commits with no duplicates, zombie fencing,
  `auto_offset_reset`, lag and offset reset.
* **API and client:** the dashboard page, every endpoint, error codes, long polling, admin token, demo seeding, and
  the Python client surviving a rebalance.

CI runs lint and tests on Python 3.11, 3.12 and 3.13, builds the Docker image and smoke-tests
the running container.

## Project layout

```
streamforge/
├── record.py       binary frame format + CRC
├── segment.py      one .log + sparse .index file, crash recovery
├── log.py          PartitionLog: segments, rolling, reads, retention, long-poll wait
├── partitioner.py  murmur2 key hashing, round-robin
├── topic.py        topic metadata + partitions
├── offsets.py      committed offsets store (append-only, compacted)
├── groups.py       group coordinator: join, rebalance, poll, commit, fencing
├── broker.py       ties it together + housekeeping thread + metrics
├── demo.py         demo data for the live deployment
├── client.py       Python Producer / Consumer
├── api/            FastAPI app and schemas
└── web/index.html  dashboard (vanilla JS, calls the same REST API)
tests/              48 pytest tests
examples/           producer and consumer scripts
scripts/bench.py    storage micro-benchmark
```

## Known limitations (and what a production system does)

* **Single node, no replication.** Kafka replicates each partition to followers and only
  acknowledges writes once in-sync replicas have them. Here, losing the disk loses the data.
* **One process.** Partition locks and group state are in memory, so the server runs with one
  worker. Scaling out would need partition leadership spread across brokers.
* **Eager rebalancing.** Every membership change revokes all partitions (stop-the-world).
  Kafka now supports cooperative/incremental rebalancing.
* **HTTP + JSON** instead of a binary TCP protocol with batching and zero-copy `sendfile`.
* **The live demo is ephemeral.** Render's free tier has no persistent disk, so the demo resets
  to the seed data when it restarts. Run locally or with a Docker volume to keep data.

## License

MIT, see [LICENSE](LICENSE).
