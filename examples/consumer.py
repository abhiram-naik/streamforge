"""Consume 'orders' as part of group 'billing'. Start two copies to watch a rebalance."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streamforge.client import Consumer  # noqa: E402

url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
with Consumer(url, group="billing", topics=["orders"], client_id="billing") as consumer:
    print("assigned:", consumer.assignment)
    try:
        while True:
            records = consumer.poll(max_wait_ms=5000)
            for r in records:
                print(f"[{r['topic']}:{r['partition']}@{r['offset']}] key={r['key']} value={r['value']}")
            if records:
                consumer.commit()  # commit AFTER processing = at-least-once
    except KeyboardInterrupt:
        pass
