import { formatBytes } from "@/api/client";
import type { OtlpMetricPoint, OtlpTab, TimeWindowKey } from "./types";

export const TIME_WINDOW_OPTIONS: Array<{ id: TimeWindowKey; label: string }> = [
  { id: "15m", label: "15m" },
  { id: "1h", label: "1h" },
  { id: "6h", label: "6h" },
  { id: "24h", label: "24h" },
  { id: "7d", label: "7d" },
  { id: "all", label: "All" },
];

export function resolveOtlpTab(tab?: string): OtlpTab {
  if (tab === "metrics") return "metrics";
  if (tab === "logs") return "logs";
  if (tab === "quickstart" || tab === "runtime") return "quickstart";
  return "traces";
}

export function formatRetentionLabel(hours?: number, unlimitedLabel = "Unlimited"): string {
  if (hours === undefined || hours === null || Number.isNaN(hours)) return "7d";
  if (hours <= 0) return unlimitedLabel;
  if (hours % 24 === 0) return `${hours / 24}d`;
  return `${hours}h`;
}

export function formatNanoTime(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const ms = Math.floor(ns / 1e6);
  const d = new Date(ms);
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

export function isByteUnit(unit?: string): boolean {
  return unit === "By" || unit === "B" || unit === "bytes";
}

export function formatMetricUnit(unit?: string): string {
  if (!unit || unit === "1") return "";
  if (unit === "By") return "bytes";
  return unit;
}

export function formatMetricNumber(val: number, unit?: string): string {
  if (!Number.isFinite(val)) return "-";
  if (isByteUnit(unit)) {
    return formatBytes(Math.max(0, val));
  }
  const formatted =
    Math.abs(val) >= 1000
      ? val.toLocaleString(undefined, { maximumFractionDigits: 1 })
      : Math.abs(val) < 1 && val !== 0
        ? val.toFixed(3)
        : Number.isInteger(val)
          ? String(val)
          : val.toFixed(2);
  const displayUnit = formatMetricUnit(unit);
  if (!displayUnit) return formatted;
  return `${formatted} ${displayUnit}`;
}

export function metricPointSeriesDescriptor(
  point: OtlpMetricPoint,
  multiProject: boolean,
  defaultLabel: string,
): { key: string; label: string } {
  const attrs = point.attributes;
  if (!attrs || Object.keys(attrs).length === 0) {
    return { key: "__default__", label: defaultLabel };
  }
  const entries = Object.entries(attrs).sort(([a], [b]) => a.localeCompare(b));
  const key = entries.map(([k, v]) => `${k}=${String(v)}`).join("\u001f");
  if (attrs["midbox.service"] !== undefined && attrs["midbox.service"] !== null) {
    const svc = String(attrs["midbox.service"]);
    const proj = attrs["midbox.project"] ? String(attrs["midbox.project"]) : "";
    return { key, label: multiProject && proj ? `${proj}/${svc}` : svc };
  }
  const label = entries.map(([k, v]) => `${k}=${String(v)}`).join(", ");
  return { key, label };
}

export function shortId(id?: string, len = 10): string {
  if (!id) return "-";
  return id.length > len ? id.slice(0, len) : id;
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
