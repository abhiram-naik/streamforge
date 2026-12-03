"""Request and response models for the HTTP API (they also drive the Swagger docs)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class ErrorBody(BaseModel):
    error: str = Field(examples=["UNKNOWN_TOPIC"])
    message: str
    details: dict[str, Any] = {}


# ------------------------------------------------------------------- topics
class TopicCreate(BaseModel):
    name: str = Field(examples=["orders"], description="Letters, digits, '.', '_' or '-'")
    partitions: int = Field(3, ge=1, le=64)
    retention_ms: int | None = Field(None, ge=1000, description="Delete segments older than this. Default 7 days.")
    retention_bytes: int | None = Field(None, ge=1024, description="Max bytes kept per partition. Default unlimited.")
    segment_bytes: int | None = Field(None, ge=1024, le=1024 * 1024 * 1024)


class PartitionInfo(BaseModel):
    partition: int
    log_start_offset: int
    log_end_offset: int
    segments: int
    size_bytes: int


class TopicInfo(BaseModel):
    name: str
    partitions: int
    config: dict[str, Any]
    partition_details: list[PartitionInfo]
    total_records: int


# ------------------------------------------------------------------ produce
class RecordIn(BaseModel):
    key: str | None = Field(None, description="Records with the same key go to the same partition, in order.")
    value: Any = Field(description="Any JSON value: object, array, string, number…")
    partition: int | None = Field(None, ge=0, description="Force a partition (overrides the key).")


class ProduceRequest(BaseModel):
    records: list[RecordIn] = Field(min_length=1, max_length=500)

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "records": [
                        {"key": "user-42", "value": {"event": "order_placed", "amount": 499}},
                        {"key": "user-42", "value": {"event": "order_paid"}},
                        {"value": "no key: round-robin partition"},
                    ]
                }
            ]
        }
    }


class ProduceAck(BaseModel):
    partition: int
    offset: int
    timestamp: int


class ProduceResponse(BaseModel):
    topic: str
    results: list[ProduceAck]


# -------------------------------------------------------------------- fetch
class RecordOut(BaseModel):
    topic: str
    partition: int
    offset: int
    timestamp: int
    key: str | None
    value: Any


class FetchResponse(BaseModel):
    records: list[RecordOut]
    next_offset: int = Field(description="Pass this as `offset` in your next fetch.")
    log_end_offset: int


# ------------------------------------------------------------------- groups
class JoinRequest(BaseModel):
    topics: list[str] = Field(min_length=1, examples=[["orders"]])
    member_id: str | None = Field(None, description="Omit on first join. Send it to update a subscription.")
    client_id: str = Field("consumer", max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    session_timeout_ms: int = Field(30_000, ge=1000, le=300_000)
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"


class MemberRequest(BaseModel):
    member_id: str
    generation: int


class LeaveRequest(BaseModel):
    member_id: str


class GroupView(BaseModel):
    group_id: str
    member_id: str
    generation: int
    assignment: dict[str, list[int]]
    members: int
    rebalanced: bool | None = None


class PollRequest(MemberRequest):
    max_records: int = Field(100, ge=1, le=1000)
    max_wait_ms: int = Field(0, ge=0, le=10_000, description="Long-poll: wait up to this long if there is no data.")


class PollResponse(BaseModel):
    generation: int
    records: list[RecordOut]


class OffsetCommit(BaseModel):
    topic: str
    partition: int = Field(ge=0)
    offset: int = Field(ge=0, description="The next offset to read (last processed + 1).")


class CommitRequest(MemberRequest):
    offsets: list[OffsetCommit] | None = Field(
        None, description="Omit to commit everything this member has polled so far."
    )


class CommitResponse(BaseModel):
    committed: list[OffsetCommit]


class ResetOffsetsRequest(BaseModel):
    topic: str
    to: Literal["earliest", "latest"] | int = "earliest"
