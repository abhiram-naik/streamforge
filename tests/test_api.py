import threading
import time

from fastapi.testclient import TestClient

from streamforge.api import create_app
from streamforge.broker import Broker


def test_health_and_docs(client):
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/openapi.json").status_code == 200
    page = client.get("/")
    assert page.status_code == 200 and "text/html" in page.headers["content-type"]
    assert "StreamForge" in page.text


def test_topic_crud(client):
    r = client.post("/topics", json={"name": "orders", "partitions": 3})
    assert r.status_code == 201 and r.json()["partitions"] == 3
    assert client.post("/topics", json={"name": "orders"}).json()["error"] == "TOPIC_ALREADY_EXISTS"
    assert [t["name"] for t in client.get("/topics").json()] == ["orders"]
    assert client.delete("/topics/orders").status_code == 204
    r = client.get("/topics/orders")
    assert r.status_code == 404 and r.json()["error"] == "UNKNOWN_TOPIC"


def test_validation_errors(client):
    assert client.post("/topics", json={"name": "bad name"}).status_code == 422
    assert client.post("/topics", json={"name": "x", "partitions": 0}).status_code == 422
    client.post("/topics", json={"name": "t", "partitions": 1})
    assert client.post("/topics/t/records", json={"records": []}).status_code == 422


def test_produce_and_fetch_json_values(client):
    client.post("/topics", json={"name": "t", "partitions": 2})
    body = {"records": [
        {"key": "u1", "value": {"event": "signup", "n": 1}},
        {"key": "u1", "value": [1, 2, 3]},
        {"key": "u1", "value": "plain text"},
    ]}
    res = client.post("/topics/t/records", json=body).json()["results"]
    p = res[0]["partition"]
    assert {r["partition"] for r in res} == {p}
    assert [r["offset"] for r in res] == [0, 1, 2]

    page = client.get(f"/topics/t/partitions/{p}/records", params={"offset": 0}).json()
    assert [r["value"] for r in page["records"]] == [{"event": "signup", "n": 1}, [1, 2, 3], "plain text"]
    assert page["next_offset"] == 3 == page["log_end_offset"]
    assert client.get(f"/topics/t/partitions/{p}/records", params={"offset": 99}).status_code == 416
    assert client.get("/topics/t/partitions/7/records").json()["error"] == "UNKNOWN_PARTITION"


def test_consumer_group_flow_over_http(client):
    client.post("/topics", json={"name": "t", "partitions": 2})
    client.post("/topics/t/records", json={"records": [{"value": i} for i in range(10)]})

    j = client.post("/groups/g/join", json={"topics": ["t"]}).json()
    me = {"member_id": j["member_id"], "generation": j["generation"]}
    recs = client.post("/groups/g/poll", json={**me, "max_records": 4}).json()["records"]
    assert len(recs) == 4
    committed = client.post("/groups/g/commit", json=me).json()["committed"]
    assert sum(c["offset"] for c in committed) == 4

    d = client.get("/groups/g").json()
    assert d["total_lag"] == 6 and len(d["members"]) == 1
    assert client.get("/groups").json() == ["g"]

    stale = client.post("/groups/g/poll", json={**me, "generation": 0})
    assert stale.status_code == 409 and stale.json()["error"] == "ILLEGAL_GENERATION"
    assert client.post("/groups/g/leave", json={"member_id": j["member_id"]}).status_code == 204
    gone = client.post("/groups/g/poll", json=me)
    assert gone.status_code == 404 and gone.json()["error"] == "UNKNOWN_MEMBER"

    r = client.post("/groups/g/reset-offsets", json={"topic": "t", "to": "earliest"})
    assert r.status_code == 200
    assert client.get("/groups/g").json()["total_lag"] == 10


def test_long_poll_over_http(client):
    client.post("/topics", json={"name": "t", "partitions": 1})
    j = client.post("/groups/g/join", json={"topics": ["t"]}).json()
    me = {"member_id": j["member_id"], "generation": j["generation"]}
    def produce_later():
        time.sleep(0.3)
        client.post("/topics/t/records", json={"records": [{"value": "late"}]})

    producer = threading.Thread(target=produce_later)
    producer.start()
    started = time.monotonic()
    recs = client.post("/groups/g/poll", json={**me, "max_wait_ms": 5000}).json()["records"]
    producer.join()
    assert time.monotonic() - started < 4  # woke up on the produce, not on the timeout
    assert [r["value"] for r in recs] == ["late"]


def test_admin_token_protects_destructive_calls(tmp_path, monkeypatch):
    monkeypatch.setenv("STREAMFORGE_ADMIN_TOKEN", "s3cret")
    b = Broker(tmp_path)
    with TestClient(create_app(b, seed_demo=False)) as c:
        c.post("/topics", json={"name": "t"})
        assert c.delete("/topics/t").status_code == 403
        assert c.delete("/topics/t", headers={"X-Admin-Token": "s3cret"}).status_code == 204
    b.close()


def test_demo_seed(tmp_path):
    b = Broker(tmp_path)
    with TestClient(create_app(b, seed_demo=True)) as c:
        names = [t["name"] for t in c.get("/topics").json()]
        assert names == ["clickstream", "orders", "payments"]
        assert c.get("/groups/analytics").json()["total_lag"] > 0
    b.close()
