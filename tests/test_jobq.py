import json
import threading
import time
import urllib.request

import pytest

from jobq import LeaseLost, Queue
from jobq.api import make_server
from jobq.worker import Worker, run_pool, wait_until_empty


class Clock:
    def __init__(self) -> None:
        self.t = 1_000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def q(tmp_path, clock):
    queue = Queue(str(tmp_path / "jobs.db"), clock=clock, jitter=0)
    yield queue
    queue.close()


def test_claim_complete(q):
    jid = q.enqueue("emails", {"type": "send", "to": "a@b.c"})
    job = q.claim("emails", "w1")
    assert job.id == jid and job.status == "running" and job.attempts == 1
    assert q.claim("emails", "w2") is None  # nobody else can take it
    q.complete(jid, "w1", {"ok": True})
    assert q.get(jid).status == "done" and q.get(jid).result == {"ok": True}


def test_idempotency_key_prevents_duplicates(q):
    a = q.enqueue("payments", {"order": 7}, idempotency_key="order-7")
    b = q.enqueue("payments", {"order": 7}, idempotency_key="order-7")
    assert a == b and q.stats()["payments"]["queued"] == 1


def test_priority_then_fifo(q, clock):
    low = q.enqueue("q", {"n": 1})
    clock.t += 1
    high = q.enqueue("q", {"n": 2}, priority=10)
    clock.t += 1
    low2 = q.enqueue("q", {"n": 3})
    assert [q.claim("q", "w").id for _ in range(3)] == [high, low, low2]


def test_delayed_jobs_wait(q, clock):
    jid = q.enqueue("q", {}, delay=60)
    assert q.claim("q", "w") is None
    clock.t += 61
    assert q.claim("q", "w").id == jid


def test_expired_lease_is_taken_over_and_old_owner_is_rejected(q, clock):
    jid = q.enqueue("q", {})
    q.claim("q", "w1", lease_seconds=30)
    clock.t += 31  # w1 crashed / stalled
    job = q.claim("q", "w2")
    assert job.id == jid and job.worker == "w2" and job.attempts == 2
    with pytest.raises(LeaseLost):
        q.complete(jid, "w1")  # the zombie worker can't overwrite w2's work
    q.complete(jid, "w2")


def test_heartbeat_keeps_the_lease(q, clock):
    jid = q.enqueue("q", {})
    q.claim("q", "w1", lease_seconds=30)
    for _ in range(5):
        clock.t += 20
        q.heartbeat(jid, "w1", 30)
        assert q.claim("q", "w2") is None


def test_retries_with_exponential_backoff_then_dead_letter(q, clock):
    jid = q.enqueue("q", {}, max_attempts=3)
    delays = []
    for _ in range(2):
        job = q.claim("q", "w")
        assert q.fail(job.id, "w", "boom") == "queued"
        delays.append(q.get(jid).run_at - clock.t)
        clock.t = q.get(jid).run_at
    assert delays == [2.0, 4.0]
    job = q.claim("q", "w")
    assert q.fail(job.id, "w", "boom") == "dead"
    assert q.get(jid).status == "dead" and "boom" in q.get(jid).last_error
    assert q.claim("q", "w") is None
    q.retry_dead(jid)
    assert q.claim("q", "w").id == jid


def test_backoff_is_capped(tmp_path):
    q = Queue(str(tmp_path / "x.db"), backoff_base=2, backoff_max=60, jitter=0)
    assert q.backoff(1) == 2 and q.backoff(3) == 8 and q.backoff(20) == 60


def test_worker_runs_handlers_and_records_failures(tmp_path):
    db = str(tmp_path / "jobs.db")
    q = Queue(db, backoff_base=0.01, jitter=0)
    ok = q.enqueue("q", {"type": "add", "a": 2, "b": 3})
    bad = q.enqueue("q", {"type": "explode"}, max_attempts=2)
    unknown = q.enqueue("q", {"type": "???"}, max_attempts=1)

    def explode(_):
        raise RuntimeError("kaboom")

    w = Worker(db, "q", {"add": lambda p: p["a"] + p["b"], "explode": explode}, poll_interval=0.01, backoff_base=0.01, jitter=0)
    deadline = time.time() + 5
    while time.time() < deadline and (q.get(bad).status != "dead" or q.get(ok).status != "done" or q.get(unknown).status != "dead"):
        w.run_once(Queue(db, backoff_base=0.01, jitter=0))
        time.sleep(0.02)
    assert q.get(ok).result == 5
    assert q.get(bad).status == "dead" and q.get(bad).attempts == 2 and "kaboom" in q.get(bad).last_error
    assert q.get(unknown).status == "dead"


def test_many_workers_process_every_job_exactly_once(tmp_path):
    db = str(tmp_path / "jobs.db")
    q = Queue(db)
    n = 400
    for i in range(n):
        q.enqueue("work", {"type": "record", "i": i})
    seen, lock = [], threading.Lock()

    def record(p):
        with lock:
            seen.append(p["i"])

    pool = run_pool(db, "work", {"record": record}, workers=8, poll_interval=0.01)
    assert wait_until_empty(db, "work", timeout=30)
    for w in pool:
        w.stop()
    assert sorted(seen) == list(range(n))  # no job lost, none run twice
    assert q.stats()["work"] == {"done": n}


def test_http_api(tmp_path):
    db = str(tmp_path / "jobs.db")
    server = make_server(db, port=0)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        def call(method, path, body=None):
            req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as r:
                return r.status, json.loads(r.read())

        status, body = call("POST", "/jobs", {"queue": "emails", "payload": {"type": "send"}, "idempotency_key": "k1"})
        assert status == 201
        assert call("POST", "/jobs", {"queue": "emails", "payload": {"type": "send"}, "idempotency_key": "k1"})[1] == body
        assert call("GET", f"/jobs/{body['id']}")[1]["status"] == "queued"
        assert call("GET", "/stats")[1] == {"emails": {"queued": 1}}
        with pytest.raises(urllib.error.HTTPError) as e:
            call("POST", "/jobs", {"queue": "emails"})
        assert e.value.code == 400
    finally:
        server.shutdown()
