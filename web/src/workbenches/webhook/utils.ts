import type { SnippetKind, WebhookRequestDetail, WebhookTarget } from "./types";

export function formatShortTime(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

export function formatDuration(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function statusBadgeClass(code: number): string {
  if (code >= 500) return "bg-err-soft text-err";
  if (code >= 400) return "bg-warn-soft text-warn";
  if (code >= 300) return "bg-badge-list-bg text-badge-list-fg";
  return "bg-ok-soft text-ok";
}

export function methodBadgeClass(method: string): string {
  switch (method.toUpperCase()) {
    case "POST":
      return "bg-badge-zset-bg text-badge-zset-fg";
    case "PUT":
    case "PATCH":
      return "bg-badge-set-bg text-badge-set-fg";
    case "DELETE":
      return "bg-err-soft text-err";
    case "GET":
      return "bg-badge-string-bg text-badge-string-fg";
    default:
      return "bg-subtle text-muted";
  }
}

export function parseHeaderLines(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/)) {
    const idx = line.indexOf(":");
    if (idx <= 0) continue;
    const key = line.slice(0, idx).trim();
    const val = line.slice(idx + 1).trim();
    if (key) out[key] = val;
  }
  return out;
}

export function formatHeaderLines(headers?: Record<string, string>): string {
  if (!headers) return "";
  return Object.entries(headers)
    .map(([k, v]) => `${k}: ${v}`)
    .join("\n");
}

function normalizePathPrefix(raw?: string): string {
  const s = (raw ?? "").trim();
  if (!s) return "";
  const prefixed = s.startsWith("/") ? s : `/${s}`;
  return prefixed.length > 1 ? prefixed.replace(/\/+$/, "") : prefixed;
}

function pathMatchesPrefix(reqPath: string, prefix: string): boolean {
  if (!prefix) return false;
  if (prefix === "/") return true;
  return reqPath === prefix || reqPath.startsWith(`${prefix}/`);
}

export function buildTargetUrlPreview(
  target: Pick<WebhookTarget, "base_url" | "strip_prefix" | "rewrite_prefix">,
  reqPath: string,
  rawQuery = "",
): string {
  const rawBase = (target.base_url ?? "").trim().replace(/\/+$/, "");
  if (!rawBase) return "";
  try {
    const u = new URL(rawBase);
    let p = reqPath.trim() || "/";
    if (!p.startsWith("/")) p = `/${p}`;

    const strip = normalizePathPrefix(target.strip_prefix);
    if (strip && pathMatchesPrefix(p, strip)) {
      p = strip === "/" ? "" : p.slice(strip.length);
      if (!p) p = "/";
      else if (!p.startsWith("/")) p = `/${p}`;
    }

    const rewrite = normalizePathPrefix(target.rewrite_prefix);
    if (rewrite) {
      const rw = rewrite.replace(/\/+$/, "");
      p = p === "/" ? rw || "/" : `${rw}${p}`;
    }

    const basePath = u.pathname.replace(/\/+$/, "");
    if (basePath && basePath !== "/") {
      u.pathname = p === "/" ? basePath : `${basePath}${p}`;
    } else {
      u.pathname = p;
    }

    if (!u.search && rawQuery) {
      u.search = rawQuery.startsWith("?") ? rawQuery : `?${rawQuery}`;
    }
    return u.toString();
  } catch {
    return rawBase;
  }
}

export function shellQuote(val: string): string {
  return `'${val.replace(/'/g, `'\\''`)}'`;
}

export function buildCurlCommand(detail: WebhookRequestDetail, baseUrl: string): string {
  const scheme = detail.tls ? "https" : "http";
  const host = detail.host || baseUrl.replace(/^https?:\/\//, "");
  const query = detail.raw_query ? `?${detail.raw_query}` : "";
  const url = `${scheme}://${host}${detail.path}${query}`;

  const parts: string[] = [`curl -X ${detail.method} ${shellQuote(url)}`];
  if (detail.headers) {
    const keys = Object.keys(detail.headers).sort();
    for (const k of keys) {
      const lower = k.toLowerCase();
      if (lower === "host" || lower === "content-length") continue;
      for (const v of detail.headers[k] ?? []) {
        parts.push(`  -H ${shellQuote(`${k}: ${v}`)}`);
      }
    }
  }
  if (detail.body_text) {
    parts.push(`  --data-raw ${shellQuote(detail.body_text)}`);
  }
  return parts.join(" \\\n");
}

export function buildWebhookSnippets(baseUrl: string): Record<SnippetKind, { label: string; code: string }> {
  return {
    curl: {
      label: "cURL",
      code: `# Send any webhook directly — no pre-registration needed
curl -X POST ${baseUrl}/hooks/orders \\
  -H "Content-Type: application/json" \\
  -H "X-Webhook-Signature: sha256=demo" \\
  -d '{"event":"order.paid","order_id":"ord_1001","amount":4900}'

# HTTPS works on the exact same port (MidBox Dev Root CA)
curl -k -X POST ${baseUrl.replace("http://", "https://")}/hooks/orders \\
  -H "Content-Type: application/json" \\
  -d '{"event":"order.paid","tls":true}'`,
    },
    agent: {
      label: "CLI / Agent Wait",
      code: `# 1. Inject WEBHOOK_URL into your app environment
eval "$(midbox env --format export)"

# 2. Block in CI or an AI Agent until a matching callback arrives
midbox webhook wait --path /hooks/orders --method POST --wait 15s --json

# 3. Test retries: fail the first 2 hits with 503, then return 200
midbox webhook rule add --name "Flaky downstream" \\
  --path /hooks/orders --fail-first 2 --fail-status 503 --status 200

# 4. Save a persistent destination target & replay in one short command
midbox webhook target add --name billing --url http://127.0.0.1:8081 \\
  --path /hooks/orders --strip /hooks/orders --rewrite /api/callbacks
midbox webhook replay last`,
    },
    go: {
      label: "Go (net/http)",
      code: `package main

import (
	"bytes"
	"net/http"
	"os"
)

func main() {
	base := os.Getenv("WEBHOOK_URL")
	if base == "" {
		base = "${baseUrl}"
	}
	payload := []byte(\`{"event":"invoice.paid","amount":2900}\`)
	resp, err := http.Post(base+"/hooks/billing", "application/json", bytes.NewReader(payload))
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
}`,
    },
    node: {
      label: "Node.js (fetch)",
      code: `const base = process.env.WEBHOOK_URL || "${baseUrl}";

const res = await fetch(\`\${base}/hooks/billing\`, {
  method: "POST",
  headers: {
    "Content-Type": "application/json",
    "X-Event-Type": "invoice.paid",
  },
  body: JSON.stringify({ event: "invoice.paid", amount: 2900 }),
});

console.log(res.status, await res.text());`,
    },
    python: {
      label: "Python (urllib)",
      code: `import json, os, urllib.request

base = os.environ.get("WEBHOOK_URL", "${baseUrl}")
data = json.dumps({"event": "invoice.paid", "amount": 2900}).encode()
req = urllib.request.Request(
    f"{base}/hooks/billing",
    data=data,
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(req) as resp:
    print(resp.status, resp.read().decode())`,
    },
  };
}
