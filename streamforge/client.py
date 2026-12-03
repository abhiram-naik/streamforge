"""A small Python client for the StreamForge HTTP API.

    from streamforge.client import Producer, Consumer

    Producer("http://localhost:8000").send("orders", {"id": 1}, key="user-42")

    with Consumer("http://localhost:8000", group="billing", topics=["orders"]) as c:
        for record in c.poll(max_wait_ms=5000):
            process(record)
        c.commit()          # at-least-once: commit only after processing

The consumer handles group bookkeeping for you: it joins, sends heartbeats from
a background thread, and re-syncs automatically after a rebalance.
"""

from __future__ import annotations

import threading
from typing import Any

import httpx


class StreamForgeClientError(Exception):
    def __init__(self, status: int, body: dict) -> None:
        super().__init__(f"{status} {body.get('error')}: {body.get('message')}")
        self.status = status
        self.code = body.get("error")
        self.body = body


def _check(resp: httpx.Response) -> Any:
    if resp.status_code >= 400:
        try:
            body = resp.json()
        except ValueError:
            body = {"error": "HTTP_ERROR", "message": resp.text}
        raise StreamForgeClientError(resp.status_code, body)
    return resp.json() if resp.content else None


class Producer:
    def __init__(self, base_url: str, *, http: httpx.Client | None = None) -> None:
        self.http = http or httpx.Client(base_url=base_url, timeout=30)

    def send(self, topic: str, value: Any, *, key: str | None = None, partition: int | None = None) -> dict:
        return self.send_batch(topic, [{"key": key, "value": value, "partition": partition}])[0]

    def send_batch(self, topic: str, records: list[dict]) -> list[dict]:
        return _check(self.http.post(f"/topics/{topic}/records", json={"records": records}))["results"]


class Consumer:
    def __init__(
        self,
        base_url: str,
        *,
        group: str,
        topics: list[str],
        client_id: str = "py-consumer",
        session_timeout_ms: int = 30_000,
        auto_offset_reset: str = "earliest",
        heartbeat: bool = True,
        http: httpx.Client | None = None,
    ) -> None:
        self.http = http or httpx.Client(base_url=base_url, timeout=60)
        self.group = group
        self.topics = topics
        self._lock = threading.Lock()
        view = _check(
            self.http.post(
                f"/groups/{group}/join",
                json={
                    "topics": topics,
                    "client_id": client_id,
                    "session_timeout_ms": session_timeout_ms,
                    "auto_offset_reset": auto_offset_reset,
                },
            )
        )
        self.member_id: str = view["member_id"]
        self.generation: int = view["generation"]
        self.assignment: dict[str, list[int]] = view["assignment"]
        self._stop = threading.Event()
        self._hb: threading.Thread | None = None
        if heartbeat:
            interval = session_timeout_ms / 3000
            self._hb = threading.Thread(target=self._heartbeat_loop, args=(interval,), daemon=True)
            self._hb.start()

    def _member(self) -> dict:
        return {"member_id": self.member_id, "generation": self.generation}

    def refresh(self) -> None:
        """Heartbeat: keep the session alive and pick up a new assignment if any."""
        view = _check(self.http.post(f"/groups/{self.group}/heartbeat", json=self._member()))
        with self._lock:
            self.generation = view["generation"]
            self.assignment = view["assignment"]

    def _heartbeat_loop(self, interval: float) -> None:
        while not self._stop.wait(interval):
            try:
                self.refresh()
            except Exception:  # noqa: BLE001 - next poll will surface the error
                pass

    def _call(self, path: str, extra: dict) -> Any:
        for _ in range(2):
            try:
                return _check(self.http.post(f"/groups/{self.group}/{path}", json={**self._member(), **extra}))
            except StreamForgeClientError as e:
                if e.code != "ILLEGAL_GENERATION":
                    raise
                self.refresh()  # a rebalance happened: re-sync and retry once
        raise RuntimeError("could not re-sync with the group")

    def poll(self, *, max_records: int = 100, max_wait_ms: int = 0) -> list[dict]:
        return self._call("poll", {"max_records": max_records, "max_wait_ms": max_wait_ms})["records"]

    def commit(self, offsets: list[dict] | None = None) -> list[dict]:
        return self._call("commit", {"offsets": offsets})["committed"]

    def close(self) -> None:
        self._stop.set()
        try:
            _check(self.http.post(f"/groups/{self.group}/leave", json={"member_id": self.member_id}))
        except StreamForgeClientError:
            pass

    def __enter__(self) -> Consumer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
