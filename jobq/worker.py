"""Worker: pulls jobs from a queue and runs the handler registered for each job type."""

from __future__ import annotations

import logging
import socket
import threading
import time
import traceback
import uuid
from collections.abc import Callable

from .queue import LeaseLost, Queue

log = logging.getLogger("jobq.worker")
Handler = Callable[[dict], object]


class Worker:
    def __init__(self, db_path: str, queue: str, handlers: dict[str, Handler], lease_seconds: float = 30,
                 poll_interval: float = 0.5, name: str | None = None, **queue_kwargs) -> None:
        self.db_path, self.queue_name, self.handlers = db_path, queue, handlers
        self.lease_seconds, self.poll_interval = lease_seconds, poll_interval
        self.name = name or f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"
        self.queue_kwargs = queue_kwargs
        self._stop = threading.Event()
        self.processed = 0
        self._hb_queue: Queue | None = None  # separate connection used by the heartbeat thread

    def stop(self) -> None:
        """Graceful shutdown: finish the current job, then exit."""
        self._stop.set()

    def run_once(self, q: Queue) -> bool:
        job = q.claim(self.queue_name, self.name, self.lease_seconds)
        if job is None:
            return False
        handler = self.handlers.get(job.payload.get("type", ""))
        try:
            if handler is None:
                raise LookupError(f"no handler for job type {job.payload.get('type')!r}")
            result = self._run_with_heartbeat(q, job, handler)
        except LeaseLost:
            log.warning("lost lease on job %s; another worker owns it now", job.id)
            return True
        except Exception as e:
            status = q.fail(job.id, self.name, f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=5)}")
            log.warning("job %s failed (attempt %s): %s -> %s", job.id, job.attempts, e, status)
            return True
        try:
            q.complete(job.id, self.name, result)
            self.processed += 1
        except LeaseLost:
            log.warning("job %s finished after its lease expired; result discarded", job.id)
        return True

    def _run_with_heartbeat(self, q: Queue, job, handler: Handler):
        """Run the handler while a background thread keeps renewing the lease."""
        done = threading.Event()
        if self._hb_queue is None:
            self._hb_queue = Queue(self.db_path, **self.queue_kwargs)
        hb_queue = self._hb_queue

        def beat():
            while not done.wait(self.lease_seconds / 3):
                try:
                    hb_queue.heartbeat(job.id, self.name, self.lease_seconds)
                except LeaseLost:
                    return

        t = threading.Thread(target=beat, daemon=True)
        t.start()
        try:
            return handler(job.payload)
        finally:
            done.set()
            t.join()

    def run(self) -> None:
        q = Queue(self.db_path, **self.queue_kwargs)
        log.info("worker %s polling queue %r", self.name, self.queue_name)
        try:
            while not self._stop.is_set():
                if not self.run_once(q):
                    self._stop.wait(self.poll_interval)
        finally:
            q.close()
            if self._hb_queue is not None:
                self._hb_queue.close()


def run_pool(db_path: str, queue: str, handlers: dict[str, Handler], workers: int = 4, **kwargs) -> list[Worker]:
    """Start several worker threads. Returns the Worker objects; call .stop() on each to shut down."""
    pool = [Worker(db_path, queue, handlers, name=f"w{i}", **kwargs) for i in range(workers)]
    for w in pool:
        threading.Thread(target=w.run, daemon=True).start()
    return pool


def wait_until_empty(db_path: str, queue: str, timeout: float = 30) -> bool:
    q = Queue(db_path)
    try:
        deadline = time.time() + timeout
        while time.time() < deadline:
            s = q.stats().get(queue, {})
            if not s.get("queued") and not s.get("running"):
                return True
            time.sleep(0.05)
        return False
    finally:
        q.close()
