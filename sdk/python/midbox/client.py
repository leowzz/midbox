"""Pure stdlib HTTP client for the MidBox control-plane API."""

from __future__ import annotations

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Iterable

from .sandbox import ForkedSlot


class MidBoxError(RuntimeError):
    """Raised when a MidBox control-plane request fails."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def _normalize_base_url(addr: str | None) -> str:
    raw = (addr or os.environ.get("MIDBOX_ADDR") or "127.0.0.1:20480").strip()
    if raw.startswith("http://") or raw.startswith("https://"):
        return raw.rstrip("/")
    if raw.startswith(":"):
        return f"http://127.0.0.1{raw}"
    return f"http://{raw}".rstrip("/")


def _connect_host(host: str) -> str:
    h = (host or "").strip()
    if h in ("", "0.0.0.0", "::"):
        return "127.0.0.1"
    return h


def _mount_env_key(alias: str) -> str:
    cleaned = re.sub(r"[^A-Z0-9]+", "_", alias.upper()).strip("_")
    return f"MIDBOX_MOUNT_{cleaned}"


def _build_env_map(console_url: str, payload: dict[str, Any], services: Iterable[str] | None, include_all: bool) -> dict[str, str]:
    wanted = set(services) if services else None
    out: dict[str, str] = {"MIDBOX_CONSOLE_URL": console_url}
    project = payload.get("project")
    if project:
        out["MIDBOX_NS"] = str(project)

    for svc in sorted(payload.get("services") or [], key=lambda s: (s.get("meta") or {}).get("type", "")):
        if not include_all and svc.get("state") != "running":
            continue
        meta = svc.get("meta") or {}
        svc_type = meta.get("type") or ""
        if wanted is not None and svc_type not in wanted:
            continue
        host = _connect_host(str(svc.get("host") or ""))
        port = int(svc.get("port") or meta.get("default_port") or 0)
        opts = svc.get("options") or {}
        host_port = f"{host}:{port}"

        if svc_type == "postgres":
            user = str(opts.get("username") or "postgres")
            db = str(opts.get("database") or "midbox")
            pwd = str(opts.get("password") or "")
            auth = f"{urllib.parse.quote(user)}:{urllib.parse.quote(pwd)}@" if pwd else f"{urllib.parse.quote(user)}@"
            pg_url = f"postgresql://{auth}{host_port}/{urllib.parse.quote(db)}"
            out.update(
                {
                    "POSTGRES_HOST": host,
                    "POSTGRES_PORT": str(port),
                    "POSTGRES_USER": user,
                    "POSTGRES_PASSWORD": pwd,
                    "POSTGRES_DB": db,
                    "POSTGRES_URL": pg_url,
                    "POSTGRES_ASYNC_URL": f"postgresql+asyncpg://{auth}{host_port}/{urllib.parse.quote(db)}",
                    "DATABASE_URL": pg_url,
                }
            )
        elif svc_type == "redis":
            out.update({"REDIS_URL": f"redis://{host_port}/0", "REDIS_HOST": host, "REDIS_PORT": str(port)})
        elif svc_type == "nats":
            out["NATS_URL"] = f"nats://{host_port}"
        elif svc_type == "nacos":
            out.update({
                "NACOS_HOST": host,
                "NACOS_PORT": str(port),
                "NACOS_SERVER_ADDR": host_port,
                "NACOS_URL": f"http://{host_port}",
                "NACOS_NAMESPACE": "public",
            })
            extra = (svc.get("metrics") or {}).get("extra") or {}
            running = svc.get("state") == "running"
            grpc_port = extra.get("grpc_port") if (running and "grpc_port" in extra) else opts.get("grpc_port", 0)
            if grpc_port in (None, "", 0, "0") and port > 0 and port + 1000 <= 65535:
                grpc_port = port + 1000
            if grpc_port not in (None, "", 0, "0") and int(grpc_port) > 0:
                out["NACOS_GRPC_PORT"] = str(int(grpc_port))
        elif svc_type == "s3":
            ep = f"http://{host_port}"
            out.update(
                {
                    "S3_ENDPOINT": ep,
                    "AWS_ENDPOINT_URL": ep,
                    "AWS_ACCESS_KEY_ID": str(opts.get("access_key") or "midbox"),
                    "AWS_SECRET_ACCESS_KEY": str(opts.get("secret_key") or "midboxsecret"),
                    "AWS_REGION": str(opts.get("region") or "us-east-1"),
                }
            )
        elif svc_type == "kafka":
            out["KAFKA_BROKERS"] = host_port
        elif svc_type == "es":
            out["ELASTICSEARCH_URL"] = f"http://{host_port}"
        elif svc_type == "mongo":
            db = str(opts.get("default_db") or "test")
            out["MONGODB_URI"] = f"mongodb://{host_port}/{urllib.parse.quote(db)}"
        elif svc_type == "mqtt":
            out.update({"MQTT_URL": f"mqtt://{host_port}", "MQTT_WS_URL": f"ws://{host_port}/mqtt"})
        elif svc_type == "smtp":
            out.update({"SMTP_HOST": host, "SMTP_PORT": str(port), "SMTP_URL": f"smtp://{host_port}"})
        elif svc_type == "webhook":
            out.update({"WEBHOOK_HOST": host, "WEBHOOK_PORT": str(port), "WEBHOOK_URL": f"http://{host_port}"})
        elif svc_type == "llmproxy":
            base = f"http://{host_port}"
            out.update({
                "LLMPROXY_HOST": host,
                "LLMPROXY_PORT": str(port),
                "LLMPROXY_URL": base,
                "LLMPROXY_OPENAI_BASE_URL": f"{base}/v1",
            })
        elif svc_type == "livekit":
            api_key = str(opts.get("api_key") or "devkey")
            api_secret = str(opts.get("api_secret") or "secret")
            out.update({
                "LIVEKIT_HOST": host,
                "LIVEKIT_PORT": str(port),
                "LIVEKIT_URL": f"ws://{host_port}",
                "LIVEKIT_HTTP_URL": f"http://{host_port}",
                "LIVEKIT_API_KEY": api_key,
                "LIVEKIT_API_SECRET": api_secret,
            })
            extra = (svc.get("metrics") or {}).get("extra") or {}
            running = svc.get("state") == "running"
            tcp_port = extra.get("rtc_tcp_port") if (running and "rtc_tcp_port" in extra) else opts.get("rtc_tcp_port", 7881)
            if tcp_port not in (None, "", 0, "0"):
                out["LIVEKIT_RTC_TCP_PORT"] = str(int(tcp_port))
            udp_port = extra.get("rtc_udp_port") if (running and "rtc_udp_port" in extra) else opts.get("rtc_udp_port", 7882)
            if udp_port not in (None, "", 0, "0"):
                out["LIVEKIT_RTC_UDP_PORT"] = str(int(udp_port))
        elif svc_type == "rabbitmq":
            vhost = str(opts.get("vhost") or "/").strip("/")
            path = f"/{urllib.parse.quote(vhost)}" if vhost else "/"
            url = f"amqp://{host_port}{path}"
            out.update({"AMQP_URL": url, "RABBITMQ_URL": url})
        elif svc_type == "otlp":
            out.update({"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://{host_port}", "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"})

    for alias, path in (payload.get("mounted_dirs") or {}).items():
        out[_mount_env_key(str(alias))] = str(path)
    return out


class MidBoxClient:
    """Thin HTTP client wrapping MidBox control-plane endpoints."""

    def __init__(
        self,
        addr: str | None = None,
        ns: str | None = None,
        timeout: float = 15.0,
        token: str | None = None,
    ) -> None:
        self.base_url = _normalize_base_url(addr)
        self.ns = ns or os.environ.get("MIDBOX_NS") or None
        self.timeout = timeout
        self.token = token if token is not None else os.environ.get("MIDBOX_CONSOLE_TOKEN")

    def _ns(self, ns: str | None) -> str | None:
        return ns if ns is not None else self.ns

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, str] | None = None,
        body: Any = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        if query:
            filtered = {k: v for k, v in query.items() if v is not None and v != ""}
            if filtered:
                url = f"{url}?{urllib.parse.urlencode(filtered)}"

        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["X-Midbox-Token"] = self.token

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            msg = raw.decode("utf-8", errors="replace").strip() or exc.reason
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict) and parsed.get("error"):
                    msg = str(parsed["error"])
            except Exception:
                pass
            raise MidBoxError(msg, status=exc.code) from exc
        except urllib.error.URLError as exc:
            raise MidBoxError(f"cannot reach midbox at {self.base_url}: {exc.reason}") from exc

        if not raw:
            return None
        return json.loads(raw)

    def _proj_query(self, ns: str | None) -> dict[str, str] | None:
        target = self._ns(ns)
        return {"project": target} if target else None

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/api/health")

    def overview(self) -> dict[str, Any]:
        return self._request("GET", "/api/overview")

    def list_services(self, ns: str | None = None) -> dict[str, Any]:
        return self._request("GET", "/api/services", query=self._proj_query(ns))

    def env(self, ns: str | None = None, services: Iterable[str] | None = None, include_all: bool = False) -> dict[str, str]:
        payload = self.list_services(ns=ns)
        return _build_env_map(self.base_url, payload, services, include_all)

    def start(self, services: str | Iterable[str], ns: str | None = None) -> dict[str, Any]:
        if isinstance(services, str):
            if services == "all":
                return self._request("POST", "/api/services/start-all", query=self._proj_query(ns))
            return self._request("POST", f"/api/services/{urllib.parse.quote(services)}/start", query=self._proj_query(ns))
        return {s: self._request("POST", f"/api/services/{urllib.parse.quote(s)}/start", query=self._proj_query(ns)) for s in services}

    def start_enabled(self, ns: str | None = None) -> dict[str, Any]:
        return self._request("POST", "/api/services/start-enabled", query=self._proj_query(ns))

    def stop(self, services: str | Iterable[str], ns: str | None = None) -> dict[str, Any]:
        if isinstance(services, str):
            if services == "all":
                return self._request("POST", "/api/services/stop-all", query=self._proj_query(ns))
            return self._request("POST", f"/api/services/{urllib.parse.quote(services)}/stop", query=self._proj_query(ns))
        return {s: self._request("POST", f"/api/services/{urllib.parse.quote(s)}/stop", query=self._proj_query(ns)) for s in services}

    def set_config(
        self,
        service: str,
        *,
        options: dict[str, Any] | None = None,
        host: str | None = None,
        port: int | None = None,
        enable: bool = False,
        ns: str | None = None,
    ) -> dict[str, Any]:
        payload = self.list_services(ns=ns)
        target = next((s for s in payload.get("services") or [] if (s.get("meta") or {}).get("type") == service), None)
        if target is None:
            raise MidBoxError(f"unknown service {service!r}")
        merged = dict(target.get("options") or {})
        if options:
            merged.update(options)
        res = self._request(
            "PUT",
            f"/api/services/{urllib.parse.quote(service)}/config",
            query=self._proj_query(ns),
            body={
                "host": host if host is not None else target.get("host"),
                "port": port if port is not None else target.get("port"),
                "options": merged,
            },
        )
        if enable:
            self.start(service, ns=ns)
        return res

    def list_ns(self) -> dict[str, Any]:
        return self._request("GET", "/api/projects")

    def create_ns(
        self,
        name: str,
        *,
        desc: str = "",
        enabled: Iterable[str] | None = None,
        start: bool = False,
        activate: bool = False,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/projects",
            body={
                "name": name,
                "description": desc,
                "enabled_services": list(enabled) if enabled else [],
                "start": start,
                "activate": activate,
            },
        )

    def use_ns(self, name: str) -> dict[str, Any]:
        return self._request("POST", f"/api/projects/{urllib.parse.quote(name)}/activate")

    def fork_ns(
        self,
        src: str,
        dst: str,
        *,
        snapshot: str | None = None,
        desc: str = "",
        start: bool = True,
        activate: bool = False,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/projects/{urllib.parse.quote(src)}/fork",
            body={
                "target": dst,
                "snapshot": snapshot or "",
                "description": desc,
                "start": start,
                "activate": activate,
            },
        )

    def delete_ns(self, name: str, *, purge: bool = True) -> dict[str, Any]:
        return self._request("DELETE", f"/api/projects/{urllib.parse.quote(name)}", query={"purge": "true" if purge else "false"})

    def _resolve_ns_name(self, ns: str | None) -> str:
        target = self._ns(ns)
        if target:
            return target
        return str(self.overview()["active_project"])

    def list_mounts(self, ns: str | None = None) -> dict[str, str]:
        target = self._resolve_ns_name(ns)
        res = self._request("GET", f"/api/projects/{urllib.parse.quote(target)}/mounts")
        return dict(res.get("mounted_dirs") or {})

    def mount_dir(self, alias: str, path: str, ns: str | None = None) -> dict[str, Any]:
        target = self._resolve_ns_name(ns)
        return self._request("PUT", f"/api/projects/{urllib.parse.quote(target)}/mounts/{urllib.parse.quote(alias)}", body={"path": path})

    def unmount_dir(self, alias: str, ns: str | None = None) -> dict[str, Any]:
        target = self._resolve_ns_name(ns)
        return self._request("DELETE", f"/api/projects/{urllib.parse.quote(target)}/mounts/{urllib.parse.quote(alias)}")

    def list_snapshots(self, service: str = "world", ns: str | None = None) -> dict[str, Any]:
        if service == "world":
            return self._request("GET", "/api/world/snapshots", query=self._proj_query(ns))
        return self.inspect(service, "snapshots.list", ns=ns)

    def create_snapshot(
        self,
        name: str,
        *,
        service: str = "world",
        desc: str = "",
        overwrite: bool = False,
        ns: str | None = None,
    ) -> dict[str, Any]:
        if service == "world":
            return self._request(
                "POST",
                "/api/world/snapshots",
                query=self._proj_query(ns),
                body={"name": name, "description": desc, "overwrite": overwrite},
            )
        return self.inspect(service, "snapshots.create", {"name": name, "description": desc, "overwrite": overwrite}, ns=ns)

    def apply_snapshot(self, name: str, *, service: str = "world", ns: str | None = None) -> dict[str, Any]:
        if service == "world":
            return self._request("POST", f"/api/world/snapshots/{urllib.parse.quote(name)}/apply", query=self._proj_query(ns))
        return self.inspect(service, "snapshots.apply", {"name": name}, ns=ns)

    def delete_snapshot(self, name: str, *, service: str = "world", ns: str | None = None) -> dict[str, Any]:
        if service == "world":
            return self._request("DELETE", f"/api/world/snapshots/{urllib.parse.quote(name)}", query=self._proj_query(ns))
        return self.inspect(service, "snapshots.delete", {"name": name}, ns=ns)

    def export_snapshot(self, name: str, out_path: str, *, ns: str | None = None) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/world/snapshots/{urllib.parse.quote(name)}/export",
            query=self._proj_query(ns),
            body={"out_path": out_path},
        )

    def import_snapshot(
        self,
        archive_path: str,
        *,
        name: str = "",
        overwrite: bool = False,
        ns: str | None = None,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/world/snapshots/import",
            query=self._proj_query(ns),
            body={"archive_path": archive_path, "name": name, "overwrite": overwrite},
        )

    def diff(self, from_snap: str, to_snap: str = "active", *, ns: str | None = None) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/world/diff",
            query=self._proj_query(ns),
            body={"from": from_snap, "to": to_snap},
        )

    def scan_canaries(self, canaries: Iterable[str], *, limit: int = 50, ns: str | None = None) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/world/canaries",
            query=self._proj_query(ns),
            body={"canaries": list(canaries), "limit": limit},
        )

    def inspect(self, service: str, action: str, params: dict[str, Any] | None = None, ns: str | None = None) -> Any:
        return self._request(
            "POST",
            f"/api/services/{urllib.parse.quote(service)}/inspect",
            query=self._proj_query(ns),
            body={"action": action, "params": params or {}},
        )

    def pg(self, sql: str, *, db: str | None = None, limit: int = 500, ns: str | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {"sql": sql, "limit": limit}
        if db:
            params["database"] = db
        return self.inspect("postgres", "query", params, ns=ns)

    def redis(self, command: str, *, db: int = 0, ns: str | None = None) -> Any:
        return self.inspect("redis", "exec", {"db": db, "command": command}, ns=ns)

    def fork_sandbox(
        self,
        source: str,
        *,
        snapshot: str | None = None,
        name: str | None = None,
        keep_on_fail: bool = False,
        fail_snapshot_prefix: str = "fail",
        on_before_reset: Callable[[], Any] | None = None,
    ) -> ForkedSlot:
        return ForkedSlot(
            self,
            source=source,
            snapshot=snapshot,
            name=name,
            keep_on_fail=keep_on_fail,
            fail_snapshot_prefix=fail_snapshot_prefix,
            on_before_reset=on_before_reset,
        )
