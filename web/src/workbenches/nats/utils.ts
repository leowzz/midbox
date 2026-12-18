import { formatBytes } from "@/api/client";
import type { HeaderPair, SnippetLang, WorkbenchTab } from "./types";

export function resolveNatsTab(t?: string): WorkbenchTab {
  if (t === "subscriptions" || t === "subs") return "subscriptions";
  if (t === "clients") return "clients";
  if (t === "quickstart" || t === "runtime") return "quickstart";
  return "stream";
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function formatClock(iso: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export function formatLocalTimestamp(iso?: string): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

export function formatHexDump(
  b64: string,
  fallbackText: string,
  emptyLabel = "(empty payload · 0 bytes)",
): string {
  let bytes: Uint8Array;
  try {
    const raw = atob(b64 || "");
    bytes = new Uint8Array(raw.length);
    for (let i = 0; i < raw.length; i++) {
      bytes[i] = raw.charCodeAt(i);
    }
  } catch {
    bytes = new TextEncoder().encode(fallbackText || "");
  }
  if (bytes.length === 0) return emptyLabel;

  const lines: string[] = [];
  for (let offset = 0; offset < bytes.length; offset += 16) {
    const slice = bytes.subarray(offset, offset + 16);
    const hexParts: string[] = [];
    const asciiParts: string[] = [];
    for (let i = 0; i < 16; i++) {
      if (i < slice.length) {
        const b = slice[i];
        hexParts.push(b.toString(16).padStart(2, "0"));
        asciiParts.push(b >= 32 && b <= 126 ? String.fromCharCode(b) : ".");
      } else {
        hexParts.push("  ");
      }
    }
    const addr = offset.toString(16).padStart(4, "0");
    lines.push(
      `${addr}  ${hexParts.slice(0, 8).join(" ")}  ${hexParts.slice(8).join(" ")}  |${asciiParts.join("")}|`,
    );
  }
  return lines.join("\n");
}

export function compactPreview(
  payload: string,
  isBinary: boolean,
  size: number,
  formatBinary: (size: string) => string,
  emptyLabel: string,
): string {
  if (isBinary) return formatBinary(formatBytes(size));
  const clean = payload.replace(/\s+/g, " ").trim();
  if (!clean) return emptyLabel;
  return clean.length > 140 ? `${clean.slice(0, 140)}…` : clean;
}

export function pairsToHeaderMap(pairs: HeaderPair[]): Record<string, string> | undefined {
  const out: Record<string, string> = {};
  let count = 0;
  for (const p of pairs) {
    const k = p.key.trim();
    if (!k) continue;
    out[k] = p.value;
    count++;
  }
  return count > 0 ? out : undefined;
}

export function headerMapToPairs(headers?: Record<string, string>): HeaderPair[] {
  if (!headers) return [];
  return Object.entries(headers).map(([key, value], idx) => ({
    id: Date.now() + idx,
    key,
    value,
  }));
}

export function buildNatsSnippet(
  snippetLang: SnippetLang,
  host: string,
  port: number,
  configuredToken: string,
  configuredUser: string,
): string {
  const effectiveHost = host || "127.0.0.1";
  const effectivePort = port || 4222;
  const url = configuredToken
    ? `nats://${configuredToken}@${effectiveHost}:${effectivePort}`
    : configuredUser
      ? `nats://${configuredUser}:<password>@${effectiveHost}:${effectivePort}`
      : `nats://${effectiveHost}:${effectivePort}`;

  switch (snippetLang) {
    case "cli":
      return `# Subscribe to all orders events (wildcards * and >)
nats -s "${url}" sub "orders.>"

# Publish a JSON event with NATS headers
nats -s "${url}" pub orders.created '{"order_id":"ORD-10482","amount_cents":14900}' \\
  -H "X-Trace-Id:trc-001" -H "Content-Type:application/json"

# Queue group worker pool & Request-Reply
nats -s "${url}" reply --queue workers rpc.pricing.quote '{"price":42,"currency":"USD"}'
nats -s "${url}" req rpc.pricing.quote '{"sku":"MIDBOX-PRO-01","qty":1}'`;

    case "go":
      return `package main

import (
\t"fmt"
\t"time"
\t"github.com/nats-io/nats.go"
)

func main() {
\tnc, err := nats.Connect("${url}", nats.Name("go-worker"))
\tif err != nil {
\t\tpanic(err)
\t}
\tdefer nc.Close()

\t// Queue group responder
\t_, _ = nc.QueueSubscribe("rpc.pricing.quote", "workers", func(m *nats.Msg) {
\t\t_ = m.Respond([]byte(\`{"price":42,"currency":"USD"}\`))
\t})
\t_ = nc.Flush()

\t// Request with headers (returns nats.ErrNoResponders instantly if no subscriber)
\tmsg := nats.NewMsg("rpc.pricing.quote")
\tmsg.Header.Set("X-Trace-Id", "trc-go-1")
\tmsg.Data = []byte(\`{"sku":"MIDBOX-PRO-01","qty":2}\`)
\treply, err := nc.RequestMsg(msg, 2*time.Second)
\tif err != nil {
\t\tpanic(err)
\t}
\tfmt.Printf("Reply: %s\\n", reply.Data)
}`;

    case "python":
      return `import asyncio
import nats

async def main():
    nc = await nats.connect("${url}", name="py-service")

    async def on_quote(msg):
        print("Received:", msg.subject, msg.headers, msg.data.decode())
        await msg.respond(b'{"price":42,"currency":"USD"}')

    await nc.subscribe("rpc.pricing.quote", queue="workers", cb=on_quote)
    await nc.flush()

    resp = await nc.request(
        "rpc.pricing.quote",
        b'{"sku":"MIDBOX-PRO-01","qty":1}',
        headers={"X-Caller": "py-service"},
        timeout=2.0,
    )
    print("Reply:", resp.data.decode())
    await nc.drain()

asyncio.run(main())`;

    case "js":
      return `import { connect, headers, StringCodec } from "nats";

const sc = StringCodec();
const nc = await connect({ servers: "${url}", name: "node-service" });

const sub = nc.subscribe("orders.>");
(async () => {
  for await (const m of sub) {
    console.log(m.subject, sc.decode(m.data), m.headers?.get("X-Trace-Id"));
  }
})();

const h = headers();
h.set("X-Trace-Id", "trc-js-1");
nc.publish("orders.created", sc.encode(JSON.stringify({ order_id: "ORD-10502" })), { headers: h });
await nc.flush();`;
  }
}
