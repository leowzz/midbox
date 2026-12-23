"""Lifecycle context managers for ephemeral MidBox instances and forked namespace slots."""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid
from typing import TYPE_CHECKING, Any, Callable, Iterable

if TYPE_CHECKING:
    from .client import MidBoxClient


class MidBoxSandbox:
    """Manages an ephemeral MidBox daemon bound to the current process lifetime."""

    def __init__(self, *, addr: str, client: MidBoxClient, binary: str = "midbox", info: dict[str, Any] | None = None) -> None:
        self.addr = addr
        self.client = client
        self.binary = binary
        self.info = info or {}
        self._closed = False

    @classmethod
    def ephemeral(
        cls,
        *,
        enable: Iterable[str] = ("postgres",),
        binary: str = "midbox",
        manifest: str | None = None,
        profile: str | None = None,
        wait: str = "20s",
        timeout: float = 30.0,
    ) -> MidBoxSandbox:
        from .client import MidBoxClient

        cmd = [binary, "up", "--ephemeral", "--owner-pid", str(os.getpid()), "--wait", wait, "--json"]
        enable_list = [s for s in enable if s]
        if enable_list and not manifest and not profile:
            cmd.extend(["--enable", ",".join(enable_list)])
        if manifest:
            cmd.extend(["--manifest", manifest])
        if profile:
            cmd.extend(["--profile", profile])

        proc = subprocess.run(cmd, check=False, capture_output=True, text=True)
        if proc.returncode != 0:
            raise RuntimeError(f"midbox up --ephemeral failed (exit {proc.returncode}): {proc.stderr or proc.stdout}")
        info = json.loads(proc.stdout)
        addr = str(info["addr"])
        client = MidBoxClient(addr=addr, timeout=timeout)
        return cls(addr=addr, client=client, binary=binary, info=info)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        subprocess.run([self.binary, "down", "--addr", self.addr, "--json"], check=False, capture_output=True, text=True)

    def __enter__(self) -> MidBoxClient:
        return self.client

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ForkedSlot:
    """Isolated namespace forked from a source namespace (optionally at a world/native snapshot)."""

    def __init__(
        self,
        client: MidBoxClient,
        *,
        source: str,
        snapshot: str | None = None,
        name: str | None = None,
        keep_on_fail: bool = False,
        fail_snapshot_prefix: str = "fail",
        on_before_reset: Callable[[], Any] | None = None,
    ) -> None:
        self.client = client
        self.source = source
        self.snapshot = snapshot
        self.ns = name or f"slot-{uuid.uuid4().hex[:8]}"
        self.keep_on_fail = keep_on_fail
        self.fail_snapshot_prefix = fail_snapshot_prefix
        self.on_before_reset = on_before_reset
        self.preserved_snapshot: str | None = None
        self.fork_info: dict[str, Any] = {}
        self._entered = False
        self._cleaned = False

    def __enter__(self) -> ForkedSlot:
        self.fork_info = self.client.fork_ns(self.source, self.ns, snapshot=self.snapshot, start=True, activate=False)
        self._entered = True
        return self

    def env(self, *, services: Iterable[str] | None = None, include_all: bool = False) -> dict[str, str]:
        return self.client.env(ns=self.ns, services=services, include_all=include_all)

    @property
    def dsn(self) -> str:
        return self.env().get("POSTGRES_URL", "")

    @property
    def async_dsn(self) -> str:
        return self.env().get("POSTGRES_ASYNC_URL", "")

    @property
    def redis_url(self) -> str:
        return self.env().get("REDIS_URL", "")

    @property
    def nats_url(self) -> str:
        return self.env().get("NATS_URL", "")

    @property
    def nacos_url(self) -> str:
        return self.env().get("NACOS_URL", "")

    @property
    def nacos_server_addr(self) -> str:
        return self.env().get("NACOS_SERVER_ADDR", "")

    @property
    def llmproxy_url(self) -> str:
        return self.env().get("LLMPROXY_URL", "")

    @property
    def llmproxy_openai_base_url(self) -> str:
        return self.env().get("LLMPROXY_OPENAI_BASE_URL", "")

    @property
    def livekit_url(self) -> str:
        return self.env().get("LIVEKIT_URL", "")

    @property
    def livekit_http_url(self) -> str:
        return self.env().get("LIVEKIT_HTTP_URL", "")

    @property
    def mounts(self) -> dict[str, str]:
        return self.client.list_mounts(ns=self.ns)

    def reset(self, snapshot: str | None = None, *, service: str = "world") -> dict[str, Any]:
        target = snapshot or self.snapshot
        if not target:
            raise ValueError("no snapshot name specified for reset()")
        if self.on_before_reset is not None:
            self.on_before_reset()
        return self.client.apply_snapshot(target, service=service, ns=self.ns)

    def preserve_failure(self) -> str:
        snap_name = f"{self.fail_snapshot_prefix}-{self.ns}-{int(time.time())}"
        self.client.create_snapshot(snap_name, service="world", desc=f"Auto-captured failure state for {self.ns}", overwrite=True, ns=self.ns)
        self.preserved_snapshot = snap_name
        return snap_name

    def close(self, *, failed: bool = False) -> None:
        if not self._entered or self._cleaned:
            return
        self._cleaned = True
        if failed and self.keep_on_fail:
            try:
                self.preserve_failure()
            except Exception:
                pass
            return
        try:
            self.client.delete_ns(self.ns, purge=True)
        except Exception:
            pass

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close(failed=exc_type is not None)
