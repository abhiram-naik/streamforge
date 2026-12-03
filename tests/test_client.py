"""The Python client against the real app (in-process through TestClient)."""

from streamforge.client import Consumer, Producer


def test_producer_and_consumer(client):
    client.post("/topics", json={"name": "orders", "partitions": 3})
    producer = Producer("http://test", http=client)
    acks = [producer.send("orders", {"n": i}, key=f"user-{i % 2}") for i in range(6)]
    assert all(a["offset"] >= 0 for a in acks)

    c1 = Consumer("http://test", group="billing", topics=["orders"], heartbeat=False, http=client)
    first = c1.poll(max_records=2)
    c1.commit()

    # A second consumer joins: c1's generation is now stale. The client
    # re-syncs transparently on its next call.
    c2 = Consumer("http://test", group="billing", topics=["orders"], heartbeat=False, http=client)
    seen = first + c1.poll(max_records=100) + c2.poll(max_records=100)
    assert sorted(r["value"]["n"] for r in seen) == list(range(6))
    c1.close()
    c2.close()
