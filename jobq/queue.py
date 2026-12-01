"""A durable job queue stored in SQLite.

Delivery is at-least-once: a worker *leases* a job for a while. If it crashes or stops
heartbeating, the lease expires and another worker picks the job up. Handlers should
therefore be idempotent, and callers can pass an idempotency key so the same job is
never enqueued twice.

Job lifecycle:
    queued --claim--> running --complete--> done
                         |--fail--> queued (retry later, exponential backoff)
                         |--fail (out of attempts)--> dead   (dead-letter queue)
                         '--lease expires--> picked up again by another worker
"""

from __future__ import annotations

import json
import random
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    queue           TEXT    NOT NULL,
    payload         TEXT    NOT NULL,
    status          TEXT    NOT NULL DEFAULT 'queued',   -- queued | running | done | dead
    priority        INTEGER NOT NULL DEFAULT 0,
    run_at          REAL    NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL DEFAULT 5,
    lease_until     REAL,
    worker          TEXT,
    idempotency_key TEXT    UNIQUE,
    last_error      TEXT,
    result          TEXT,
    created_at      REAL    NOT NULL,
    updated_at      REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ready ON jobs (queue, status, priority DESC, run_at);
"""


class LeaseLost(Exception):
    """The worker no longer owns the job (its lease expired and someone else took it)."""


@dataclass
class Job:
    id: int
    queue: str
    payload: dict
    status: str
    priority: int
    attempts: int
    max_attempts: int
    run_at: float
    lease_until: float | None
    worker: str | None
    last_error: str | None
    result: object

    @classmethod
    def from_row(cls, r: sqlite3.Row) -> Job:
        return cls(
            r["id"], r["queue"], json.loads(r["payload"]), r["status"], r["priority"], r["attempts"],
            r["max_attempts"], r["run_at"], r["lease_until"], r["worker"], r["last_error"],
            json.loads(r["result"]) if r["result"] else None,
        )


class Queue:
    def __init__(
        self,
        path: str,
        clock: Callable[[], float] = time.time,
        backoff_base: float = 2.0,
        backoff_max: float = 3600.0,
        jitter: float = 0.1,
    ) -> None:
        self.path, self.clock = path, clock
        self.backoff_base, self.backoff_max, self.jitter = backoff_base, backoff_max, jitter
        # One connection per Queue object; create one Queue per thread/process.
        self.db = sqlite3.connect(path, timeout=30, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")  # readers don't block the writer
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    def _tx(self):
        return _Tx(self.db)

    # ------------- producer side -------------
    def enqueue(
        self,
        queue: str,
        payload: dict,
        *,
        delay: float = 0,
        priority: int = 0,
        max_attempts: int = 5,
        idempotency_key: str | None = None,
    ) -> int:
        """Add a job. With an idempotency key, enqueuing the same key again returns the original job id."""
        now = self.clock()
        with self._tx():
            if idempotency_key is not None:
                row = self.db.execute("SELECT id FROM jobs WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
                if row:
                    return row["id"]
            cur = self.db.execute(
                "INSERT INTO jobs (queue, payload, priority, run_at, max_attempts, idempotency_key, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (queue, json.dumps(payload), priority, now + delay, max_attempts, idempotency_key, now, now),
            )
            return cur.lastrowid

    # ------------- consumer side -------------
    def claim(self, queue: str, worker: str, lease_seconds: float = 30) -> Job | None:
        """Atomically take the next ready job: highest priority first, then oldest run_at.
        A running job whose lease has expired counts as ready (its worker is presumed dead)."""
        now = self.clock()
        with self._tx():
            row = self.db.execute(
                "SELECT id FROM jobs WHERE queue = ? AND ("
                "  (status = 'queued' AND run_at <= ?) OR (status = 'running' AND lease_until < ?)"
                ") ORDER BY priority DESC, run_at, id LIMIT 1",
                (queue, now, now),
            ).fetchone()
            if row is None:
                return None
            self.db.execute(
                "UPDATE jobs SET status = 'running', worker = ?, lease_until = ?, attempts = attempts + 1, updated_at = ? "
                "WHERE id = ?",
                (worker, now + lease_seconds, now, row["id"]),
            )
            return self.get(row["id"])

    def heartbeat(self, job_id: int, worker: str, lease_seconds: float = 30) -> None:
        """Extend the lease for long-running work."""
        now = self.clock()
        with self._tx():
            self._check_owner(job_id, worker, now)
            self.db.execute("UPDATE jobs SET lease_until = ?, updated_at = ? WHERE id = ?", (now + lease_seconds, now, job_id))

    def complete(self, job_id: int, worker: str, result: object = None) -> None:
        now = self.clock()
        with self._tx():
            self._check_owner(job_id, worker, now)
            self.db.execute(
                "UPDATE jobs SET status = 'done', result = ?, lease_until = NULL, updated_at = ? WHERE id = ?",
                (json.dumps(result), now, job_id),
            )

    def fail(self, job_id: int, worker: str, error: str) -> str:
        """Record a failure. Returns the new status: 'queued' (will retry) or 'dead'."""
        now = self.clock()
        with self._tx():
            job = self._check_owner(job_id, worker, now)
            if job["attempts"] >= job["max_attempts"]:
                status, run_at = "dead", job["run_at"]
            else:
                status, run_at = "queued", now + self.backoff(job["attempts"])
            self.db.execute(
                "UPDATE jobs SET status = ?, run_at = ?, last_error = ?, lease_until = NULL, worker = NULL, updated_at = ? "
                "WHERE id = ?",
                (status, run_at, error[:2000], now, job_id),
            )
            return status

    def backoff(self, attempts: int) -> float:
        """Exponential backoff with jitter: base * 2^(attempts-1), capped, +/- jitter."""
        delay = min(self.backoff_max, self.backoff_base * 2 ** (attempts - 1))
        return delay * (1 + random.uniform(-self.jitter, self.jitter))

    def _check_owner(self, job_id: int, worker: str, now: float) -> sqlite3.Row:
        job = self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if job is None:
            raise KeyError(job_id)
        if job["status"] != "running" or job["worker"] != worker:
            raise LeaseLost(f"job {job_id} is not owned by {worker}")
        return job

    # ------------- admin -------------
    def get(self, job_id: int) -> Job | None:
        row = self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return Job.from_row(row) if row else None

    def retry_dead(self, job_id: int) -> None:
        """Move a job out of the dead-letter queue for another round of attempts."""
        now = self.clock()
        with self._tx():
            n = self.db.execute(
                "UPDATE jobs SET status = 'queued', attempts = 0, run_at = ?, updated_at = ? WHERE id = ? AND status = 'dead'",
                (now, now, job_id),
            ).rowcount
            if n == 0:
                raise ValueError(f"job {job_id} is not dead")

    def stats(self) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        for r in self.db.execute("SELECT queue, status, COUNT(*) AS n FROM jobs GROUP BY queue, status"):
            out.setdefault(r["queue"], {})[r["status"]] = r["n"]
        return out


class _Tx:
    """BEGIN IMMEDIATE takes the write lock up front, so two workers can never claim the same job."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db

    def __enter__(self):
        self.db.execute("BEGIN IMMEDIATE")
        return self.db

    def __exit__(self, exc_type, exc, tb):
        self.db.execute("ROLLBACK" if exc_type else "COMMIT")
        return False
