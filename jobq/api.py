"""Minimal HTTP API (standard library only).

POST /jobs                {"queue": "emails", "payload": {...}, "delay": 0, "priority": 0, "idempotency_key": "..."}
GET  /jobs/<id>
POST /jobs/<id>/retry     move a dead job back to the queue
GET  /stats
"""

from __future__ import annotations

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .queue import Queue

_local = threading.local()


def make_server(db_path: str, host: str = "127.0.0.1", port: int = 8080) -> ThreadingHTTPServer:
    def queue() -> Queue:
        if not hasattr(_local, "q") or _local.path != db_path:
            _local.q, _local.path = Queue(db_path), db_path
        return _local.q

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code: int, body: object) -> None:
            data = json.dumps(body, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self) -> dict:
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n) or b"{}")

        def do_GET(self) -> None:
            if self.path == "/stats":
                return self._send(200, queue().stats())
            m = re.fullmatch(r"/jobs/(\d+)", self.path)
            if m:
                job = queue().get(int(m.group(1)))
                return self._send(200, job.__dict__) if job else self._send(404, {"error": "not found"})
            self._send(404, {"error": "not found"})

        def do_POST(self) -> None:
            try:
                if self.path == "/jobs":
                    b = self._body()
                    if "queue" not in b or not isinstance(b.get("payload"), dict):
                        return self._send(400, {"error": "need 'queue' and an object 'payload'"})
                    job_id = queue().enqueue(
                        b["queue"], b["payload"], delay=float(b.get("delay", 0)), priority=int(b.get("priority", 0)),
                        max_attempts=int(b.get("max_attempts", 5)), idempotency_key=b.get("idempotency_key"),
                    )
                    return self._send(201, {"id": job_id})
                m = re.fullmatch(r"/jobs/(\d+)/retry", self.path)
                if m:
                    queue().retry_dead(int(m.group(1)))
                    return self._send(200, {"id": int(m.group(1)), "status": "queued"})
                self._send(404, {"error": "not found"})
            except (ValueError, json.JSONDecodeError) as e:
                self._send(400, {"error": str(e)})

        def log_message(self, *args) -> None:  # keep test output quiet
            pass

    return ThreadingHTTPServer((host, port), Handler)
