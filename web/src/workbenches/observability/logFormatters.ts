import { formatBytes } from "@/api/client";
import { getEngineVisual } from "@/workbenches/theme";
import type { LogAttrPill, OtlpLogRecord } from "./types";

export function formatLogTimestamp(ns?: number, includeDate = false): string {
  if (!ns || ns <= 0) return "—";
  const ms = Math.floor(ns / 1e6);
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return "—";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const mmm = String(d.getMilliseconds()).padStart(3, "0");
  if (!includeDate) {
    return `${hh}:${mm}:${ss}.${mmm}`;
  }
  const mon = String(d.getMonth() + 1).padStart(2, "0");
  const day = String(d.getDate()).padStart(2, "0");
  return `${mon}-${day} ${hh}:${mm}:${ss}.${mmm}`;
}

export function formatFullLocalTime(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const ms = Math.floor(ns / 1e6);
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return "-";
  const mmm = String(d.getMilliseconds()).padStart(3, "0");
  return `${d.toLocaleString()}.${mmm}`;
}

export function localDateKey(ns?: number): string | null {
  if (!ns || ns <= 0) return null;
  const d = new Date(Math.floor(ns / 1e6));
  if (Number.isNaN(d.getTime())) return null;
  return `${d.getFullYear()}-${d.getMonth()}-${d.getDate()}`;
}

const KNOWN_MIDBOX_ENGINES: Record<string, string> = {
  redis: "Redis",
  postgres: "PostgreSQL",
  mysql: "MySQL",
  kafka: "Kafka",
  es: "ES",
  mongo: "MongoDB",
  s3: "S3",
  mqtt: "MQTT",
  smtp: "SMTP",
  webhook: "Webhook",
  rabbitmq: "RabbitMQ",
  nats: "NATS",
  otlp: "OTLP",
  vector: "Vector",
};

function getAttrString(attrs: Record<string, unknown> | undefined, key: string): string {
  if (!attrs) return "";
  const v = attrs[key];
  if (v === null || v === undefined) return "";
  const s = String(v).trim();
  return s;
}

export function extractLogComponent(row: OtlpLogRecord): { value: string; sourceKey?: string } {
  for (const key of ["midbox.service", "component", "subsystem"] as const) {
    const v = getAttrString(row.attributes, key);
    if (v) return { value: v, sourceKey: key };
  }
  const scope = (row.scope_name ?? "").trim();
  return scope ? { value: scope } : { value: "" };
}

export function getComponentDisplay(comp: string): {
  isMidbox: boolean;
  label: string;
  colorVar: string;
} {
  const lower = comp.toLowerCase();
  if (lower in KNOWN_MIDBOX_ENGINES) {
    const vis = getEngineVisual(lower);
    return {
      isMidbox: true,
      label: vis.navLabel ?? KNOWN_MIDBOX_ENGINES[lower],
      colorVar: vis.colorVar,
    };
  }
  return {
    isMidbox: false,
    label: comp,
    colorVar: "var(--engine-default)",
  };
}

export function extractLogEvent(row: OtlpLogRecord): { value: string; sourceKey?: string } {
  for (const key of [
    "midbox.event",
    "midbox.lifecycle.op",
    "event.name",
    "http.route",
  ] as const) {
    const v = getAttrString(row.attributes, key);
    if (v) return { value: v, sourceKey: key };
  }
  return { value: "" };
}

const HIGH_SIGNAL_ATTR_PRIORITY: Record<string, number> = Object.fromEntries(
  [
    "err",
    "error",
    "status",
    "code",
    "reply_code",
    "trigger",
    "duration_ms",
    "before_bytes",
    "after_bytes",
    "size_bytes",
    "bytes",
    "commands",
    "keys",
    "topic",
    "queue",
    "exchange",
    "bucket",
    "index",
    "db",
    "collection",
    "group_id",
    "client_id",
    "subject",
    "port",
    "remote_addr",
    "deleted",
    "expired",
    "evicted",
    "midbox.suppressed_count",
    "midbox.project",
  ].map((k, idx) => [k, idx]),
);

function parseFiniteNumber(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (typeof v === "string" && v.trim() !== "") {
    const n = Number(v);
    if (Number.isFinite(n)) return n;
  }
  return null;
}

function formatPillDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "0ms";
  if (ms < 1) return `${Math.round(ms * 1000)}µs`;
  if (ms < 1000) {
    return Number.isInteger(ms) ? `${ms}ms` : `${Number(ms.toFixed(1))}ms`;
  }
  const sec = ms / 1000;
  return `${Number(sec.toFixed(sec >= 10 ? 1 : 2))}s`;
}

function truncateText(s: string, maxLen: number): string {
  return s.length > maxLen ? `${s.slice(0, maxLen - 1)}…` : s;
}

function formatLogAttrPill(key: string, value: unknown): LogAttrPill | null {
  if (value === null || value === undefined || value === "") return null;

  const rawVal =
    typeof value === "object" ? JSON.stringify(value) : String(value).trim();
  if (!rawVal) return null;

  if (key === "midbox.project") {
    if (rawVal === "default") return null;
    return {
      key,
      text: `ns=${truncateText(rawVal, 20)}`,
      title: `${key}=${rawVal}`,
      tone: "neutral",
    };
  }

  if (key === "midbox.suppressed_count") {
    const n = parseFiniteNumber(value);
    if (n !== null && n <= 0) return null;
    const countStr = n !== null ? String(Math.round(n)) : rawVal;
    return {
      key,
      text: `suppressed=+${countStr}`,
      title: `${key}=${rawVal}`,
      tone: "warn",
    };
  }

  if (key === "err" || key === "error") {
    return {
      key,
      text: `${key}=${truncateText(rawVal, 32)}`,
      title: `${key}=${rawVal}`,
      tone: "error",
    };
  }

  if (key === "duration_ms") {
    const n = parseFiniteNumber(value);
    if (n !== null) {
      return {
        key,
        text: `duration=${formatPillDurationMs(n)}`,
        title: `${key}=${rawVal}`,
        tone: "neutral",
      };
    }
  }

  if (key === "bytes" || key.endsWith("_bytes")) {
    const n = parseFiniteNumber(value);
    if (n !== null) {
      const shortKey = key === "bytes" ? "bytes" : key.slice(0, -"_bytes".length);
      return {
        key,
        text: `${shortKey}=${formatBytes(Math.max(0, n))}`,
        title: `${key}=${rawVal}`,
        tone: "neutral",
      };
    }
  }

  return {
    key,
    text: `${key}=${truncateText(rawVal, 24)}`,
    title: `${key}=${rawVal}`,
    tone: "neutral",
  };
}

export function extractKeyAttributes(
  row: OtlpLogRecord,
  maxPills = 4,
): { pills: LogAttrPill[]; remaining: number; remainingTitle: string } {
  const attrs = row.attributes;
  if (!attrs) return { pills: [], remaining: 0, remainingTitle: "" };

  const comp = extractLogComponent(row);
  const ev = extractLogEvent(row);
  const skip = new Set<string>([
    "midbox.service",
    "midbox.event",
    "midbox.lifecycle.op",
  ]);
  if (comp.sourceKey) skip.add(comp.sourceKey);
  if (ev.sourceKey) skip.add(ev.sourceKey);

  const entries: Array<{ key: string; pill: LogAttrPill; priority: number }> = [];
  for (const [key, val] of Object.entries(attrs)) {
    if (skip.has(key)) continue;
    const pill = formatLogAttrPill(key, val);
    if (!pill) continue;
    const prio =
      key in HIGH_SIGNAL_ATTR_PRIORITY
        ? HIGH_SIGNAL_ATTR_PRIORITY[key]
        : Number.MAX_SAFE_INTEGER;
    entries.push({ key, pill, priority: prio });
  }

  entries.sort((a, b) => {
    if (a.priority !== b.priority) return a.priority - b.priority;
    return a.key.localeCompare(b.key);
  });

  const shown = entries.slice(0, maxPills).map((e) => e.pill);
  const rest = entries.slice(maxPills);
  return {
    pills: shown,
    remaining: rest.length,
    remainingTitle: rest.map((e) => e.pill.title).join("\n"),
  };
}
