"""In-process micro-benchmark of the storage engine (no HTTP).

    python scripts/bench.py [records] [value_bytes] [batch]

Numbers depend heavily on the machine and disk; treat them as a rough guide.
"""

from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from streamforge.broker import Broker, ProduceEntry  # noqa: E402


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    size = int(sys.argv[2]) if len(sys.argv) > 2 else 100
    batch = int(sys.argv[3]) if len(sys.argv) > 3 else 500
    payload = b"x" * size
    with tempfile.TemporaryDirectory() as d:
        broker = Broker(d)
        broker.create_topic("bench", 4)
        entries = [ProduceEntry(payload, key=f"k{i % 1000}".encode()) for i in range(batch)]

        t0 = time.perf_counter()
        for _ in range(n // batch):
            broker.produce("bench", entries)
        write_s = time.perf_counter() - t0

        t0 = time.perf_counter()
        read = 0
        for p in range(4):
            offset = 0
            while True:
                recs = broker.fetch("bench", p, offset, max_records=1000)
                if not recs:
                    break
                read += len(recs)
                offset = recs[-1].offset + 1
        read_s = time.perf_counter() - t0
        total = (n // batch) * batch
        print(f"produce: {total:,} records x {size} B in {write_s:.2f}s = {total / write_s:,.0f} rec/s")
        print(f"fetch:   {read:,} records in {read_s:.2f}s = {read / read_s:,.0f} rec/s")
        broker.close()


if __name__ == "__main__":
    main()
