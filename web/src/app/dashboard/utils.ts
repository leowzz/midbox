import { formatBytes } from "@/api/client";
import type { DashboardLogRecord, DashboardServiceEntry, EngineMetricKey } from "./types";

export function formatRetentionHours(hours: number | undefined, offLabel: string): string {
  if (hours === undefined || hours === null || Number.isNaN(hours)) return "7d";
  if (hours <= 0) return offLabel;
  if (hours % 24 === 0) return `${hours / 24}d`;
  return `${hours}h`;
}

export function formatTimeShort(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const d = new Date(Math.floor(ns / 1e6));
  if (Number.isNaN(d.getTime())) return "-";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

export function formatTimePrecise(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const d = new Date(Math.floor(ns / 1e6));
  if (Number.isNaN(d.getTime())) return "-";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const mmm = String(d.getMilliseconds()).padStart(3, "0");
  return `${hh}:${mm}:${ss}.${mmm}`;
}

export function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "0ms";
  if (ms < 1) return `${(ms * 1000).toFixed(0)}µs`;
  if (ms < 1000) return `${ms.toFixed(ms < 10 ? 2 : 1)}ms`;
  return `${(ms / 1000).toFixed(2)}s`;
}

export function formatCompactCount(val: number): string {
  if (!Number.isFinite(val)) return "0";
  const abs = Math.abs(val);
  if (abs >= 1_000_000) return `${(val / 1_000_000).toFixed(1)}M`;
  if (abs >= 10_000) return `${(val / 1_000).toFixed(1)}K`;
  if (Number.isInteger(val)) return val.toLocaleString();
  return val.toFixed(1);
}

export function formatRate(val: number): string {
  if (!Number.isFinite(val)) return "0";
  if (val === 0) return "0";
  if (val < 1) return val.toFixed(2);
  if (val < 100) return Number.isInteger(val) ? String(val) : val.toFixed(1);
  return Math.round(val).toLocaleString();
}

export function formatEngineMetricValue(val: number, metric: EngineMetricKey): string {
  if (!Number.isFinite(val)) return "-";
  if (metric === "storage_bytes" || metric === "memory_bytes") return formatBytes(Math.max(0, val));
  if (metric === "cpu_percent") return `${val.toFixed(1)}%`;
  if (metric === "ops_per_sec") return `${formatRate(val)} ops/s`;
  return Math.round(val).toLocaleString();
}

export function formatAxisValue(val: number, metric: EngineMetricKey | "mb" | "count"): string {
  if (!Number.isFinite(val)) return "0";
  if (metric === "storage_bytes" || metric === "memory_bytes") return formatBytes(Math.max(0, val));
  if (metric === "cpu_percent") return `${val >= 10 ? val.toFixed(0) : val.toFixed(1)}%`;
  if (metric === "mb") return val >= 100 ? `${val.toFixed(0)}` : `${val.toFixed(1)}`;
  if (metric === "ops_per_sec") {
    if (val >= 1000) return `${(val / 1000).toFixed(1)}k`;
    return val < 10 && !Number.isInteger(val) ? val.toFixed(1) : `${Math.round(val)}`;
  }
  return formatCompactCount(Math.round(val));
}

export function severityBadgeClass(sev: string): string {
  switch (sev.toUpperCase()) {
    case "FATAL":
    case "ERROR":
      return "bg-err-soft text-err";
    case "WARN":
    case "WARNING":
      return "bg-warn-soft text-warn";
    case "INFO":
      return "bg-ok-soft text-ok";
    default:
      return "bg-subtle text-muted";
  }
}

export function getLogAttrString(log: DashboardLogRecord, key: string): string | null {
  const val = log.attributes?.[key];
  if (typeof val !== "string") return null;
  const trimmed = val.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export function mapToKeyValueRows(obj?: Record<string, unknown>): Array<{ key: string; value: string }> {
  if (!obj) return [];
  return Object.entries(obj)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([k, v]) => ({
      key: k,
      value:
        v === null || v === undefined
          ? "-"
          : typeof v === "object"
            ? JSON.stringify(v)
            : String(v),
    }));
}

export function serviceEntryKey(entry: DashboardServiceEntry): string {
  return entry.project ? `${entry.project}::${entry.service}` : entry.service;
}
