"""Offline unit tests for the MidBox Python SDK using a local mock HTTP server."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from midbox import MidBoxClient


class _MockMidBox:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _send(self, status: int, payload: Any) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = json.loads(self.rfile.read(length)) if length else None
                parent.requests.append((self.command, self.path, body))

                if self.path.startswith("/api/services"):
                    self._send(
                        200,
                        {
                            "project": "slot-a",
                            "mounted_dirs": {"data-root": "/tmp/slot-a/data"},
                            "services": [
                                {
                                    "meta": {"type": "postgres", "default_port": 5432},
                                    "state": "running",
                                    "host": "127.0.0.1",
                                    "port": 5433,
                                    "options": {"username": "postgres", "database": "iris_test"},
                                },
                                {
                                    "meta": {"type": "redis", "default_port": 6379},
                                    "state": "running",
                                    "host": "127.0.0.1",
                                    "port": 6380,
                                    "options": {},
                                },
                                {
                                    "meta": {"type": "nats", "default_port": 4222},
                                    "state": "running",
                                    "host": "127.0.0.1",
                                    "port": 4223,
                                    "options": {},
                                },
                            ],
                        },
                    )
                    return
                if self.path.endswith("/fork"):
                    self._send(201, {"source": "default", "target": body["target"], "snapshot": body["snapshot"]})
                    return
                if self.path.startswith("/api/world/diff"):
                    self._send(200, {"changed": True, "from": body["from"], "to": body["to"]})
                    return
                if self.path.startswith("/api/world/canaries"):
                    self._send(200, {"clean": True, "total_hits": 0, "hits": []})
                    return
                if self.path.endswith("/export"):
                    self._send(200, {"archive_path": body["out_path"], "sha256": "abc"})
                    return
                if self.path.startswith("/api/world/snapshots/import"):
                    self._send(201, {"snapshot": {"name": body["name"] or "imported"}})
                    return
                if self.path == "/api/world/snapshots" or self.path.startswith("/api/world/snapshots?"):
                    self._send(201, {"snapshot": {"name": body["name"]}})
                    return
                if self.path.endswith("/apply"):
                    self._send(200, {"active_snapshot": "w1"})
                    return
                if self.path.startswith("/api/projects/"):
                    self._send(200, {"deleted": True})
                    return
                self._send(200, {"ok": True})

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle
            do_DELETE = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        host, port = self.server.server_address
        self.addr = f"{host}:{port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def test_fork_sandbox_env_and_cleanup() -> None:
    mock = _MockMidBox()
    try:
        client = MidBoxClient(addr=mock.addr)
        with client.fork_sandbox("default", snapshot="w1", name="slot-a") as slot:
            assert slot.dsn == "postgresql://postgres@127.0.0.1:5433/iris_test"
            assert slot.async_dsn == "postgresql+asyncpg://postgres@127.0.0.1:5433/iris_test"
            assert slot.redis_url == "redis://127.0.0.1:6380/0"
            assert slot.nats_url == "nats://127.0.0.1:4223"
            assert slot.env()["MIDBOX_MOUNT_DATA_ROOT"] == "/tmp/slot-a/data"
        assert any(m == "DELETE" and "/api/projects/slot-a" in p for m, p, _ in mock.requests)
    finally:
        mock.close()


def test_fork_sandbox_keep_on_fail_preserves_world_snapshot() -> None:
    mock = _MockMidBox()
    try:
        client = MidBoxClient(addr=mock.addr)
        slot_ref = None
        try:
            with client.fork_sandbox("default", snapshot="w1", name="slot-fail", keep_on_fail=True) as slot:
                slot_ref = slot
                raise AssertionError("boom")
        except AssertionError:
            pass
        assert slot_ref is not None and slot_ref.preserved_snapshot is not None
        assert slot_ref.preserved_snapshot.startswith("fail-slot-fail-")
        assert not any(m == "DELETE" and "/api/projects/slot-fail" in p for m, p, _ in mock.requests)
        assert any(m == "POST" and p.startswith("/api/world/snapshots?project=slot-fail") for m, p, _ in mock.requests)
    finally:
        mock.close()


def test_phase3_diff_canary_export_import() -> None:
    mock = _MockMidBox()
    try:
        client = MidBoxClient(addr=mock.addr)
        assert client.diff("w1", "active")["changed"] is True
        assert client.scan_canaries(["secret-canary"])["clean"] is True
        assert client.export_snapshot("w1", "/tmp/w1.tar.gz")["sha256"] == "abc"
        assert client.import_snapshot("/tmp/w1.tar.gz", name="w1-copy")["snapshot"]["name"] == "w1-copy"
    finally:
        mock.close()
