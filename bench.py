"""Throughput with N worker threads: python bench.py [jobs] [workers]"""

import os
import sys
import tempfile
import time

from jobq import Queue
from jobq.worker import run_pool, wait_until_empty


def main(n: int = 5000, workers: int = 4) -> None:
    db = os.path.join(tempfile.mkdtemp(), "bench.db")
    q = Queue(db)
    t = time.perf_counter()
    for i in range(n):
        q.enqueue("bench", {"type": "noop", "i": i})
    enqueue_s = time.perf_counter() - t

    t = time.perf_counter()
    pool = run_pool(db, "bench", {"noop": lambda p: None}, workers=workers, poll_interval=0.01, lease_seconds=60)
    assert wait_until_empty(db, "bench", timeout=600)
    process_s = time.perf_counter() - t
    for w in pool:
        w.stop()
    print(f"enqueue: {n / enqueue_s:,.0f} jobs/s (one transaction per job)")
    print(f"process: {n / process_s:,.0f} jobs/s with {workers} workers (claim + complete, each in its own transaction)")
    print(f"stats:   {q.stats()}")


if __name__ == "__main__":
    main(*(int(a) for a in sys.argv[1:3]))
