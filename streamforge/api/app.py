"""FastAPI application: the HTTP face of the broker.

Route handlers are plain ``def`` (not ``async def``) on purpose: the broker does
blocking file I/O and long polls with thread conditions, so FastAPI runs each
request in its worker thread pool instead of blocking the event loop.
"""

from __future__ import annotations

import json
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, Query, Request
from fastapi.responses import FileResponse, JSONResponse

from .. import __version__
from ..broker import Broker, ProduceEntry
from ..errors import Forbidden, InvalidRequest, StreamForgeError
from ..log import LogConfig
from ..record import Record
from . import schemas as s

log = logging.getLogger("streamforge")

WEB_DIR = Path(__file__).resolve().parent.parent / "web"


# --------------------------------------------------------------- settings
def _env_int(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    return int(raw) if raw else None


def broker_from_env() -> Broker:
    defaults = LogConfig()
    config = LogConfig(
        segment_bytes=_env_int("STREAMFORGE_SEGMENT_BYTES") or defaults.segment_bytes,
        retention_ms=_env_int("STREAMFORGE_RETENTION_MS") or defaults.retention_ms,
        retention_bytes=_env_int("STREAMFORGE_RETENTION_BYTES") or defaults.retention_bytes,
        fsync=os.environ.get("STREAMFORGE_FSYNC", "0") == "1",
    )
    return Broker(
        os.environ.get("STREAMFORGE_DATA_DIR", "./data"),
        default_config=config,
        retention_check_interval_s=float(os.environ.get("STREAMFORGE_RETENTION_CHECK_S", "30")),
    )


# ---------------------------------------------------------------- encoding
def encode_value(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


def decode_value(raw: bytes) -> Any:
    try:
        return json.loads(raw)
    except ValueError:
        return raw.decode("utf-8", errors="replace")


def record_out(topic: str, partition: int, r: Record) -> s.RecordOut:
    return s.RecordOut(
        topic=topic,
        partition=partition,
        offset=r.offset,
        timestamp=r.timestamp,
        key=None if r.key is None else r.key.decode("utf-8", errors="replace"),
        value=decode_value(r.value),
    )


# --------------------------------------------------------------------- app
def create_app(broker: Broker | None = None, *, seed_demo: bool | None = None) -> FastAPI:
    owns_broker = broker is None
    max_topics = _env_int("STREAMFORGE_MAX_TOPICS") or 1000
    admin_token = os.environ.get("STREAMFORGE_ADMIN_TOKEN") or None
    if seed_demo is None:
        seed_demo = os.environ.get("SEED_DEMO", "0") == "1"

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        b = broker or broker_from_env()
        app.state.broker = b
        if seed_demo and not b.list_topics():
            from ..demo import seed

            seed(b)
        if owns_broker:
            b.start_background()
        yield
        if owns_broker:
            b.close()

    app = FastAPI(
        title="StreamForge",
        version=__version__,
        lifespan=lifespan,
        description=(
            "A Kafka-style event streaming broker built from scratch in Python.\n\n"
            "**Dashboard:** open [/](/) for the web UI.\n\n"
            "**Try it:** `GET /topics` lists the demo topics. Produce with "
            "`POST /topics/{topic}/records`, read a partition with "
            "`GET /topics/{topic}/partitions/{p}/records`, or consume as a group: "
            "`join` → `poll` → `commit`.\n\n"
            "Source: README on GitHub."
        ),
        openapi_tags=[
            {"name": "topics", "description": "Create, list and inspect topics and partitions."},
            {"name": "records", "description": "Produce records and read a partition by offset."},
            {"name": "consumer groups", "description": "Group membership, polling and offset commits (at-least-once)."},
            {"name": "ops", "description": "Health, metrics and maintenance."},
        ],
    )

    @app.exception_handler(StreamForgeError)
    async def handle_domain_error(_: Request, exc: StreamForgeError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.code, "message": exc.message, "details": exc.details},
        )

    def get_broker(request: Request) -> Broker:
        return request.app.state.broker

    def require_admin(x_admin_token: str | None = Header(None)) -> None:
        if admin_token and x_admin_token != admin_token:
            raise Forbidden("this operation needs the X-Admin-Token header on this server")

    errors = {404: {"model": s.ErrorBody}, 409: {"model": s.ErrorBody}, 422: {"model": s.ErrorBody}}

    # ------------------------------------------------------------------ ops
    @app.get("/", include_in_schema=False)
    def dashboard() -> FileResponse:
        """The web dashboard: one static page that calls this same API."""
        return FileResponse(WEB_DIR / "index.html")

    @app.get("/health", tags=["ops"])
    def health() -> dict:
        return {"status": "ok", "version": __version__}

    @app.get("/metrics", tags=["ops"])
    def metrics(b: Broker = Depends(get_broker)) -> dict:
        return b.stats()

    @app.post("/admin/retention", tags=["ops"], dependencies=[Depends(require_admin)])
    def run_retention(b: Broker = Depends(get_broker)) -> dict:
        """Run the retention cleaner now instead of waiting for the background thread."""
        return {"segments_deleted": b.run_retention()}

    # --------------------------------------------------------------- topics
    @app.get("/topics", tags=["topics"], response_model=list[s.TopicInfo])
    def list_topics(b: Broker = Depends(get_broker)):
        return [t.describe() for t in b.list_topics()]

    @app.post("/topics", tags=["topics"], status_code=201, response_model=s.TopicInfo, responses=errors)
    def create_topic(body: s.TopicCreate, b: Broker = Depends(get_broker)):
        if len(b.list_topics()) >= max_topics:
            raise InvalidRequest(f"this server allows at most {max_topics} topics")
        topic = b.create_topic(
            body.name,
            body.partitions,
            retention_ms=body.retention_ms,
            retention_bytes=body.retention_bytes,
            segment_bytes=body.segment_bytes,
        )
        return topic.describe()

    @app.get("/topics/{name}", tags=["topics"], response_model=s.TopicInfo, responses=errors)
    def describe_topic(name: str, b: Broker = Depends(get_broker)):
        return b.get_topic(name).describe()

    @app.delete("/topics/{name}", tags=["topics"], status_code=204, responses=errors,
                dependencies=[Depends(require_admin)])
    def delete_topic(name: str, b: Broker = Depends(get_broker)) -> None:
        b.delete_topic(name)

    # -------------------------------------------------------------- records
    @app.post("/topics/{name}/records", tags=["records"], response_model=s.ProduceResponse, responses=errors)
    def produce(name: str, body: s.ProduceRequest, b: Broker = Depends(get_broker)):
        """Append records. Same key → same partition → strictly ordered."""
        entries = [
            ProduceEntry(
                value=encode_value(r.value),
                key=None if r.key is None else r.key.encode(),
                partition=r.partition,
            )
            for r in body.records
        ]
        results = b.produce(name, entries)
        return {"topic": name, "results": [vars(r) for r in results]}

    @app.get("/topics/{name}/partitions/{partition}/records", tags=["records"],
             response_model=s.FetchResponse, responses={**errors, 416: {"model": s.ErrorBody}})
    def fetch(
        name: str,
        partition: int,
        offset: int = Query(0, ge=0),
        max_records: int = Query(100, ge=1, le=1000),
        max_wait_ms: int = Query(0, ge=0, le=10_000),
        b: Broker = Depends(get_broker),
    ):
        """Read one partition from an offset (no consumer group, nothing committed)."""
        records = b.fetch(name, partition, offset, max_records=max_records, max_wait_ms=max_wait_ms)
        end = b.get_topic(name).partition(partition).next_offset
        return {
            "records": [record_out(name, partition, r) for r in records],
            "next_offset": records[-1].offset + 1 if records else offset,
            "log_end_offset": end,
        }

    # ---------------------------------------------------------------- groups
    @app.get("/groups", tags=["consumer groups"])
    def list_groups(b: Broker = Depends(get_broker)) -> list[str]:
        return b.groups.list_groups()

    @app.get("/groups/{group_id}", tags=["consumer groups"], responses=errors)
    def describe_group(group_id: str, b: Broker = Depends(get_broker)) -> dict:
        """Members, their partitions, committed offsets and lag."""
        return b.groups.describe(group_id)

    @app.post("/groups/{group_id}/join", tags=["consumer groups"], response_model=s.GroupView, responses=errors)
    def join(group_id: str, body: s.JoinRequest, b: Broker = Depends(get_broker)):
        return b.groups.join(
            group_id,
            body.topics,
            member_id=body.member_id,
            client_id=body.client_id,
            session_timeout_ms=body.session_timeout_ms,
            auto_offset_reset=body.auto_offset_reset,
        )

    @app.post("/groups/{group_id}/heartbeat", tags=["consumer groups"], response_model=s.GroupView, responses=errors)
    def heartbeat(group_id: str, body: s.MemberRequest, b: Broker = Depends(get_broker)):
        """Keep the session alive and learn the latest generation and assignment."""
        return b.groups.heartbeat(group_id, body.member_id, body.generation)

    @app.post("/groups/{group_id}/leave", tags=["consumer groups"], status_code=204, responses=errors)
    def leave(group_id: str, body: s.LeaveRequest, b: Broker = Depends(get_broker)) -> None:
        b.groups.leave(group_id, body.member_id)

    @app.post("/groups/{group_id}/poll", tags=["consumer groups"], response_model=s.PollResponse, responses=errors)
    def poll(group_id: str, body: s.PollRequest, b: Broker = Depends(get_broker)):
        """Fetch the next records from this member's partitions. Commit after processing them."""
        items = b.groups.poll(
            group_id, body.member_id, body.generation, max_records=body.max_records, max_wait_ms=body.max_wait_ms
        )
        return {
            "generation": body.generation,
            "records": [record_out(i["topic"], i["partition"], i["record"]) for i in items],
        }

    @app.post("/groups/{group_id}/commit", tags=["consumer groups"], response_model=s.CommitResponse, responses=errors)
    def commit(group_id: str, body: s.CommitRequest, b: Broker = Depends(get_broker)):
        offsets = None
        if body.offsets is not None:
            offsets = {(o.topic, o.partition): o.offset for o in body.offsets}
        done = b.groups.commit(group_id, body.member_id, body.generation, offsets)
        return {"committed": [{"topic": t, "partition": p, "offset": o} for (t, p), o in sorted(done.items())]}

    @app.post("/groups/{group_id}/reset-offsets", tags=["consumer groups"], response_model=s.CommitResponse,
              responses=errors, dependencies=[Depends(require_admin)])
    def reset_offsets(group_id: str, body: s.ResetOffsetsRequest, b: Broker = Depends(get_broker)):
        """Rewind or fast-forward a group's offsets (replay!). The group must have no active members."""
        done = b.groups.reset_offsets(group_id, body.topic, body.to)
        return {"committed": [{"topic": t, "partition": p, "offset": o} for (t, p), o in sorted(done.items())]}

    return app
