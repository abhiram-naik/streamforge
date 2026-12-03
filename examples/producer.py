"""Send a few order events. Run the server first: uvicorn streamforge.main:app"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streamforge.client import Producer  # noqa: E402

url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
producer = Producer(url)
for i in range(10):
    user = f"user-{i % 3}"
    ack = producer.send("orders", {"event": "order_placed", "n": i}, key=user)
    print(f"{user} -> partition {ack['partition']} offset {ack['offset']}")
