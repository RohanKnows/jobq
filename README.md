# jobq

[![CI](https://github.com/RohanKnows/jobq/actions/workflows/ci.yml/badge.svg)](https://github.com/RohanKnows/jobq/actions/workflows/ci.yml)

A background job queue that stores everything in a single SQLite file. It handles the parts that are easy to get wrong: workers crashing halfway through a job, retries, poison jobs, and the same request being submitted twice. No Redis, no broker, and no dependencies outside the Python standard library.

```python
from jobq import Queue, run_pool

q = Queue("jobs.db")
q.enqueue("emails", {"type": "welcome", "user_id": 42}, idempotency_key="welcome-42")
q.enqueue("emails", {"type": "report"}, delay=3600, priority=5)

def send_welcome(payload):
    ...  # do the work; raise to fail, return a value to store as the result

workers = run_pool("jobs.db", "emails", {"welcome": send_welcome, "report": build_report}, workers=4)
```

## Job lifecycle

```
queued ──claim──> running ──complete──> done
                     │
                     ├──fail──> queued again, after 2s, 4s, 8s ... (exponential backoff + jitter)
                     ├──fail, out of attempts──> dead   (dead-letter queue; retry_dead() to re-run)
                     └──worker dies, lease expires──> claimed by another worker
```

## Design choices

- **Leases instead of locks.** A worker doesn't hold a job forever. It leases it for, say, 30 seconds and keeps renewing the lease from a heartbeat thread while the handler runs. If the worker crashes, the lease expires and another worker takes over. If the original worker comes back later and tries to complete the job, it gets `LeaseLost` and can't overwrite the new owner's work.
- **At-least-once delivery.** A crash after the work is done but before `complete()` means the job runs again, so handlers should be safe to repeat. On the enqueue side, an `idempotency_key` (unique in the database) means a retried API call doesn't create a duplicate job.
- **No double claims.** `claim()` runs inside `BEGIN IMMEDIATE`, which takes SQLite's write lock before reading. Two workers can't both see the same job as free. The database runs in WAL mode, so reads (stats, status checks) don't block writers.
- **Backoff with jitter.** Retries wait `base × 2^(attempt−1)`, capped, ±10% random jitter. The jitter keeps a batch of failed jobs from all retrying at the same moment.
- **Dead-letter queue.** After `max_attempts`, a job is parked as `dead` with its last error and traceback, instead of retrying forever.

## HTTP API

`python -m jobq serve --db jobs.db --port 8080`

| | |
|---|---|
| `POST /jobs` | `{"queue": "emails", "payload": {...}, "delay": 0, "priority": 0, "idempotency_key": "..."}` → `201 {"id": 1}` |
| `GET /jobs/<id>` | job status, attempts, last error, result |
| `POST /jobs/<id>/retry` | move a dead job back to the queue |
| `GET /stats` | counts per queue and status |

## Performance

`python bench.py` on a laptop:

| Workload | 1 worker | 8 workers |
|---|---|---|
| Empty jobs (pure queue overhead) | ~1,500 jobs/s | ~1,500 jobs/s |
| Jobs doing 10 ms of I/O each | ~93 jobs/s | ~718 jobs/s |

Enqueueing runs at about 22k jobs/s.

**What the numbers show:**
- With empty jobs, adding workers doesn't help. SQLite allows one writer at a time, and every claim and complete is a write, so the database is the bottleneck.
- With real work, like an API call or sending an email, the time is spent in the handler, and workers scale close to linearly (7.7× with 8 workers).
- For thousands of tiny jobs per second, use Postgres with `SELECT ... FOR UPDATE SKIP LOCKED`, or a real broker.

## Tests

`pytest` (11 tests) covers:
- claim/complete;
- idempotency keys;
- priority and FIFO ordering;
- delayed jobs;
- lease expiry and takeover, with the old worker rejected;
- heartbeats;
- the backoff schedule and dead-lettering;
- worker error handling;
- the HTTP API.

There is also a concurrency test: 8 worker threads drain 400 jobs, and every job must run exactly once. Time-based tests use an injected fake clock, so they run instantly and never flake.
