"""Seed demo data so the live deployment has something to explore.

Creates three topics with realistic-looking (clearly synthetic) events and a
consumer group ``analytics`` that has processed part of ``orders``, so
``GET /groups/analytics`` shows non-zero lag.
"""

from __future__ import annotations

import json
import random

from .broker import Broker, ProduceEntry

CITIES = ["Kharagpur", "Bengaluru", "Hyderabad", "Pune", "Delhi", "Mumbai"]
PAGES = ["/", "/search", "/product", "/cart", "/checkout"]


def _j(obj: object) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode()


def seed(broker: Broker, *, rng_seed: int = 7) -> None:
    rng = random.Random(rng_seed)
    small = {"retention_bytes": 2 * 1024 * 1024, "segment_bytes": 64 * 1024}
    broker.create_topic("orders", 3, **small)
    broker.create_topic("payments", 2, **small)
    broker.create_topic("clickstream", 4, **small)

    orders, payments, clicks = [], [], []
    for i in range(1, 121):
        user = f"user-{rng.randint(1, 20)}"
        order_id = f"ord-{1000 + i}"
        amount = rng.choice([199, 349, 499, 899, 1299, 2499])
        orders.append(ProduceEntry(_j({"event": "order_placed", "order_id": order_id, "amount": amount,
                                         "city": rng.choice(CITIES)}), key=user.encode()))
        if rng.random() < 0.85:
            orders.append(ProduceEntry(_j({"event": "order_paid", "order_id": order_id}), key=user.encode()))
            payments.append(ProduceEntry(_j({"order_id": order_id, "amount": amount, "status": "captured"}),
                                         key=order_id.encode()))
        for _ in range(3):
            clicks.append(ProduceEntry(_j({"user": user, "page": rng.choice(PAGES)}), key=user.encode()))

    broker.produce("orders", orders)
    broker.produce("payments", payments)
    broker.produce("clickstream", clicks)

    # A consumer group that is part-way through 'orders'.
    topic = broker.get_topic("orders")
    broker.offsets.commit(
        "analytics", {("orders", p): log.next_offset // 2 for p, log in enumerate(topic.partitions)}
    )
