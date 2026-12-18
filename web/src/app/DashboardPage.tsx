import { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import {
  Activity,
  ArrowUpRight,
  Copy,
  FileText,
  GitBranch,
  Loader2,
  Pause,
  Play,
  RefreshCw,
  SlidersHorizontal,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import type { OverviewResponse, ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import {
  Button,
  EngineDot,
  SegmentedTabs,
  SlideDrawer,
  StatusDot,
  StatusPill,
} from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";

// --- Self-Monitoring Dashboard API Types ---

interface DashboardPoint {
  timestamp_ns: number;
  value: number;
}

interface DashboardSeries {
  name: string;
  unit?: string;
  latest: number;
  min: number;
  max: number;
  points: DashboardPoint[];
}

interface DashboardServiceEntry {
  service: string;
  project: string;
  ops_per_sec: number;
  ops_total: number;
  connections: number;
  errors_total: number;
  storage_bytes: number;
  items: number;
  last_seen_ns?: number;
  series: Record<string, DashboardPoint[]>;
}

interface DashboardTraceSummary {
  trace_id: string;
  service: string;
  services: string[];
  root_span: string;
  start_time_unix_nano: number;
  end_time_unix_nano: number;
  duration_ms: number;
  span_count: number;
  error_count: number;
  has_error: boolean;
  status: string;
}

interface DashboardWaterfallSpan {
  trace_id: string;
  span_id: string;
  parent_span_id?: string;
  name: string;
  kind?: string;
  service: string;
  start_time_unix_nano: number;
  end_time_unix_nano: number;
  duration_ms: number;
  status_code: string;
  status_message?: string;
  attributes?: Record<string, unknown>;
  depth: number;
}

interface DashboardTraceDetail {
  trace_id: string;
  service: string;
  services: string[];
  root_span: string;
  start_time_unix_nano: number;
  end_time_unix_nano: number;
  duration_ms: number;
  span_count: number;
  has_error: boolean;
  spans: DashboardWaterfallSpan[];
}

interface DashboardLogRecord {
  time_unix_nano: number;
  observed_time_unix_nano?: number;
  severity_number: number;
  severity_text: string;
  body: string;
  service: string;
  scope_name?: string;
  trace_id?: string;
  span_id?: string;
  attributes?: Record<string, unknown>;
  resource_attributes?: Record<string, unknown>;
}

interface DashboardTotals {
  running_services: number;
  total_ops: number;
  total_ops_per_sec: number;
  total_connections: number;
  total_errors: number;
  total_storage_bytes: number;
  total_items: number;
  midbox_traces: number;
  midbox_logs: number;
}

interface SelfDashboardResponse {
  self_monitor: boolean;
  scrape_interval_sec: number;
  retention_hours?: number;
  window?: string;
  otlp_addr: string;
  process: Record<string, DashboardSeries>;
  services: DashboardServiceEntry[];
  recent_traces: DashboardTraceSummary[];
  recent_logs: DashboardLogRecord[];
  totals: DashboardTotals;
}

type EngineMetricKey = "ops_per_sec" | "storage_bytes" | "items" | "connections" | "errors_total";
type TimeWindowKey = "15m" | "1h" | "6h" | "24h" | "7d" | "all";

function formatRetentionHours(hours: number | undefined, offLabel: string): string {
  if (hours === undefined || hours === null || Number.isNaN(hours)) return "7d";
  if (hours <= 0) return offLabel;
  if (hours % 24 === 0) return `${hours / 24}d`;
  return `${hours}h`;
}

// --- Formatting Helpers ---

function formatTimeShort(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const d = new Date(Math.floor(ns / 1e6));
  if (Number.isNaN(d.getTime())) return "-";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

function formatTimePrecise(ns?: number): string {
  if (!ns || ns <= 0) return "-";
  const d = new Date(Math.floor(ns / 1e6));
  if (Number.isNaN(d.getTime())) return "-";
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  const mmm = String(d.getMilliseconds()).padStart(3, "0");
  return `${hh}:${mm}:${ss}.${mmm}`;
}

function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "0ms";
  if (ms < 1) return `${(ms * 1000).toFixed(0)}µs`;
  if (ms < 1000) return `${ms.toFixed(ms < 10 ? 2 : 1)}ms`;
  return `${(ms / 1000).toFixed(2)}s`;
}

function formatCompactCount(val: number): string {
  if (!Number.isFinite(val)) return "0";
  const abs = Math.abs(val);
  if (abs >= 1_000_000) return `${(val / 1_000_000).toFixed(1)}M`;
  if (abs >= 10_000) return `${(val / 1_000).toFixed(1)}K`;
  if (Number.isInteger(val)) return val.toLocaleString();
  return val.toFixed(1);
}

function formatRate(val: number): string {
  if (!Number.isFinite(val)) return "0";
  if (val === 0) return "0";
  if (val < 1) return val.toFixed(2);
  if (val < 100) return Number.isInteger(val) ? String(val) : val.toFixed(1);
  return Math.round(val).toLocaleString();
}

function formatEngineMetricValue(val: number, metric: EngineMetricKey): string {
  if (!Number.isFinite(val)) return "-";
  if (metric === "storage_bytes") return formatBytes(Math.max(0, val));
  if (metric === "ops_per_sec") return `${formatRate(val)} ops/s`;
  return Math.round(val).toLocaleString();
}

function formatAxisValue(val: number, metric: EngineMetricKey | "mb" | "count"): string {
  if (!Number.isFinite(val)) return "0";
  if (metric === "storage_bytes") return formatBytes(Math.max(0, val));
  if (metric === "mb") return val >= 100 ? `${val.toFixed(0)}` : `${val.toFixed(1)}`;
  if (metric === "ops_per_sec") {
    if (val >= 1000) return `${(val / 1000).toFixed(1)}k`;
    return val < 10 && !Number.isInteger(val) ? val.toFixed(1) : `${Math.round(val)}`;
  }
  return formatCompactCount(Math.round(val));
}

function severityBadgeClass(sev: string): string {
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

function mapToKeyValueRows(obj?: Record<string, unknown>): Array<{ key: string; value: string }> {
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

function serviceEntryKey(entry: DashboardServiceEntry): string {
  return entry.project ? `${entry.project}::${entry.service}` : entry.service;
}

function AttrKeyValueTable({
  rows,
  keyHeader = "Key",
  valueHeader = "Value",
}: {
  rows: Array<{ key: string; value: string }>;
  keyHeader?: string;
  valueHeader?: string;
}) {
  return (
    <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
      <table className="w-full border-collapse font-mono text-[12px]">
        <thead>
          <tr>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] whitespace-nowrap">
              {keyHeader}
            </th>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
              {valueHeader}
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.key} className="hover:bg-hover/60 transition-colors">
              <td className="px-3 py-2 border-b border-line/70 align-top text-muted whitespace-nowrap pr-4">
                {row.key}
              </td>
              <td className="px-3 py-2 border-b border-line/70 align-top text-ink break-words">
                {row.value}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// --- Inline KPI Sparkline ---

function MiniSparkline({
  points,
  stroke = "var(--accent)",
}: {
  points: DashboardPoint[];
  stroke?: string;
}) {
  const gradId = useId().replace(/:/g, "");
  const w = 104;
  const h = 30;
  const padY = 4;

  if (points.length === 0) {
    return (
      <svg viewBox={`0 0 ${w} ${h}`} className="w-[104px] h-[30px] shrink-0 opacity-45" aria-hidden="true">
        <line
          x1="2"
          x2={w - 2}
          y1={h / 2}
          y2={h / 2}
          stroke="var(--border-strong)"
          strokeDasharray="2 3"
          strokeWidth="1.2"
        />
      </svg>
    );
  }

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (minV === maxV) {
    const d = minV === 0 ? 1 : Math.abs(minV) * 0.2;
    minV = Math.max(0, minV - d);
    maxV = maxV + d;
  }
  const rangeV = maxV - minV || 1;
  const innerH = h - padY * 2;

  const coords = points.map((p, i) => {
    const x = points.length === 1 ? w / 2 : 2 + (i / (points.length - 1)) * (w - 6);
    const y = padY + innerH - ((p.value - minV) / rangeV) * innerH;
    return { x, y };
  });

  const line = coords
    .map((c, i) => `${i === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(" ");
  const area =
    coords.length > 1
      ? `${line} L${coords[coords.length - 1].x.toFixed(1)},${h} L${coords[0].x.toFixed(1)},${h} Z`
      : "";
  const last = coords[coords.length - 1];

  return (
    <svg viewBox={`0 0 ${w} ${h}`} className="w-[104px] h-[30px] shrink-0" aria-hidden="true">
      <defs>
        <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={stroke} stopOpacity="0.18" />
          <stop offset="100%" stopColor={stroke} stopOpacity="0.01" />
        </linearGradient>
      </defs>
      {area && <path d={area} fill={`url(#${gradId})`} />}
      {coords.length > 1 && (
        <path
          d={line}
          fill="none"
          stroke={stroke}
          strokeWidth="1.75"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      )}
      <circle cx={last.x} cy={last.y} r="2.4" fill={stroke} />
    </svg>
  );
}

// --- Interactive Single-Series Area Chart (Process Memory / Goroutines) ---

function AreaTrendChart({
  title,
  points,
  formatVal,
  formatAxis,
  stroke = "var(--accent)",
  warming = false,
  integer = false,
}: {
  title: string;
  points: DashboardPoint[];
  formatVal: (v: number) => string;
  formatAxis: (v: number) => string;
  stroke?: string;
  warming?: boolean;
  integer?: boolean;
}) {
  const { t } = useI18n();
  const gradId = useId().replace(/:/g, "");
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const width = 560;
  const height = 140;
  const padL = 46;
  const padR = 14;
  const padT = 12;
  const padB = 24;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  if (points.length === 0) {
    return (
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between text-[12px]">
          <span className="font-medium text-ink">{title}</span>
          <span className="font-mono text-[11px] text-faint tnum">
            {warming ? t("dashboard.collectingSample") : t("dashboard.noSamples")}
          </span>
        </div>
        <div className="h-[132px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12px] text-faint">
          {warming ? (
            <span className="inline-flex items-center gap-2">
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
              <span>{t("dashboard.waitingTelemetry")}</span>
            </span>
          ) : (
            t("dashboard.noSamplesYet")
          )}
        </div>
      </div>
    );
  }

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (integer) {
    if (minV === maxV) {
      const base = Math.round(minV);
      if (base <= 0) {
        minV = 0;
        maxV = 2;
      } else {
        const pad = Math.max(1, Math.ceil(base * 0.15));
        minV = Math.max(0, base - pad);
        maxV = base + pad;
      }
    } else {
      const span = maxV - minV;
      minV = Math.max(0, Math.floor(minV - span * 0.1));
      maxV = Math.ceil(maxV + span * 0.1);
    }
    if (maxV - minV < 2) {
      maxV = minV + 2;
    }
    if ((maxV - minV) % 2 !== 0) {
      maxV += 1;
    }
  } else if (minV === maxV) {
    const pad = minV === 0 ? 1 : Math.abs(minV) * 0.15;
    minV = Math.max(0, minV - pad);
    maxV = maxV + pad;
  } else {
    const span = maxV - minV;
    minV = Math.max(0, minV - span * 0.1);
    maxV = maxV + span * 0.1;
  }
  const rangeV = maxV - minV || 1;
  const midV = (minV + maxV) / 2;

  const minTs = points[0].timestamp_ns;
  const maxTs = points[points.length - 1].timestamp_ns;
  const rangeTs = maxTs - minTs;

  const coords = points.map((p, idx) => {
    const x =
      points.length === 1
        ? padL + innerW / 2
        : rangeTs > 0
          ? padL + ((p.timestamp_ns - minTs) / rangeTs) * innerW
          : padL + (idx / (points.length - 1)) * innerW;
    const y = padT + innerH - ((p.value - minV) / rangeV) * innerH;
    return { x, y, point: p };
  });

  const linePath = coords
    .map((c, idx) => `${idx === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(" ");
  const areaPath =
    coords.length > 1
      ? `${linePath} L${coords[coords.length - 1].x.toFixed(1)},${(padT + innerH).toFixed(1)} L${coords[0].x.toFixed(1)},${(padT + innerH).toFixed(1)} Z`
      : "";

  const activeIdx = hoverIdx !== null && hoverIdx < coords.length ? hoverIdx : null;
  const hovered = activeIdx !== null ? coords[activeIdx] : null;
  const latest = coords[coords.length - 1];

  const handlePointerMove = (e: React.MouseEvent<SVGRectElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    if (rect.width <= 0) return;
    const relX = ((e.clientX - rect.left) / rect.width) * innerW + padL;
    let best = 0;
    let bestDist = Infinity;
    for (let i = 0; i < coords.length; i++) {
      const d = Math.abs(coords[i].x - relX);
      if (d < bestDist) {
        bestDist = d;
        best = i;
      }
    }
    setHoverIdx(best);
  };

  const tooltipLeftPct = hovered ? (hovered.x / width) * 100 : 0;
  const flipTooltip = tooltipLeftPct > 62;

  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between gap-2 text-[12px]">
        <span className="font-medium text-ink">{title}</span>
        <span className="font-mono text-[11.5px] text-muted tnum">
          {hovered
            ? `${formatVal(hovered.point.value)} @ ${formatTimeShort(hovered.point.timestamp_ns)}`
            : formatVal(latest.point.value)}
        </span>
      </div>

      <div className="relative rounded-[8px] border border-line bg-subtle/40 px-1.5 pt-1 pb-0.5">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-[132px] select-none block"
          role="img"
          aria-label={t("dashboard.trendChartAria", { title })}
        >
          <defs>
            <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={stroke} stopOpacity="0.16" />
              <stop offset="100%" stopColor={stroke} stopOpacity="0.01" />
            </linearGradient>
          </defs>

          {[
            { y: padT, label: formatAxis(maxV) },
            { y: padT + innerH / 2, label: formatAxis(midV) },
            { y: padT + innerH, label: formatAxis(minV) },
          ].map((tick) => (
            <g key={tick.y}>
              <line
                x1={padL}
                x2={width - padR}
                y1={tick.y}
                y2={tick.y}
                stroke="var(--border)"
                strokeDasharray="3 3"
                strokeWidth="1"
              />
              <text
                x={padL - 7}
                y={tick.y + 3.5}
                textAnchor="end"
                fill="var(--text-subtle)"
                fontSize="10"
                fontFamily="var(--font-mono)"
              >
                {tick.label}
              </text>
            </g>
          ))}

          {areaPath && <path d={areaPath} fill={`url(#${gradId})`} />}
          {coords.length > 1 && (
            <path
              d={linePath}
              fill="none"
              stroke={stroke}
              strokeWidth="1.9"
              strokeLinejoin="round"
              strokeLinecap="round"
            />
          )}

          {hovered && (
            <line
              x1={hovered.x}
              x2={hovered.x}
              y1={padT}
              y2={padT + innerH}
              stroke="var(--border-strong)"
              strokeDasharray="2 2"
              strokeWidth="1"
            />
          )}

          {hovered ? (
            <circle
              cx={hovered.x}
              cy={hovered.y}
              r="4"
              fill={stroke}
              stroke="var(--surface)"
              strokeWidth="1.8"
            />
          ) : (
            <circle cx={latest.x} cy={latest.y} r="3" fill={stroke} />
          )}

          <text
            x={padL}
            y={height - 5}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatTimeShort(points[0].timestamp_ns)}
          </text>
          {points.length > 2 && (
            <text
              x={padL + innerW / 2}
              y={height - 5}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(points[Math.floor(points.length / 2)].timestamp_ns)}
            </text>
          )}
          {points.length > 1 && (
            <text
              x={width - padR}
              y={height - 5}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(points[points.length - 1].timestamp_ns)}
            </text>
          )}

          <rect
            x={padL}
            y={padT}
            width={innerW}
            height={innerH}
            fill="transparent"
            className="cursor-crosshair"
            onMouseMove={handlePointerMove}
            onMouseLeave={() => setHoverIdx(null)}
          />
        </svg>

        {hovered && (
          <div
            style={{
              left: `${Math.min(96, Math.max(4, tooltipLeftPct))}%`,
              transform: flipTooltip ? "translate(-105%, 0)" : "translate(6%, 0)",
            }}
            className="pointer-events-none absolute top-2 z-20 bg-surface border border-line-strong rounded-[7px] px-2.5 py-1.5 shadow-md font-mono text-[11px] tnum whitespace-nowrap"
          >
            <div className="text-faint text-[10px]">{formatTimeShort(hovered.point.timestamp_ns)}</div>
            <div className="text-ink font-semibold mt-0.5">{formatVal(hovered.point.value)}</div>
          </div>
        )}
      </div>
    </div>
  );
}

// --- Interactive Multi-Series Engine Chart ---

interface EngineChartSeries {
  key: string;
  service: string;
  label: string;
  color: string;
  latest: number;
  points: DashboardPoint[];
}

function MultiEngineTrendChart({
  seriesList,
  metric,
  warming,
  onSelectKey,
  selectedKey,
}: {
  seriesList: EngineChartSeries[];
  metric: EngineMetricKey;
  warming: boolean;
  selectedKey: string | null;
  onSelectKey: (key: string | null) => void;
}) {
  const { t } = useI18n();
  const gradId = useId().replace(/:/g, "");
  const [hoverTs, setHoverTs] = useState<number | null>(null);

  const visibleSeries = useMemo(
    () => (selectedKey ? seriesList.filter((s) => s.key === selectedKey) : seriesList),
    [seriesList, selectedKey],
  );

  const allPoints = useMemo(() => {
    const pts: DashboardPoint[] = [];
    for (const s of visibleSeries) {
      for (const p of s.points) pts.push(p);
    }
    return pts;
  }, [visibleSeries]);

  const width = 560;
  const height = 226;
  const padL = metric === "storage_bytes" ? 62 : 48;
  const padR = 14;
  const padT = 14;
  const padB = 26;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  if (allPoints.length === 0) {
    return (
      <div className="h-[226px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12px] text-faint">
        {warming ? (
          <span className="inline-flex items-center gap-2">
            <Loader2 className="w-3.5 h-3.5 animate-spin" />
            <span>{t("dashboard.collectingEngineTelemetry")}</span>
          </span>
        ) : (
          t("dashboard.noEngineSamples")
        )}
      </div>
    );
  }

  let minTs = allPoints[0].timestamp_ns;
  let maxTs = allPoints[0].timestamp_ns;
  let minV = allPoints[0].value;
  let maxV = allPoints[0].value;
  for (const p of allPoints) {
    if (p.timestamp_ns < minTs) minTs = p.timestamp_ns;
    if (p.timestamp_ns > maxTs) maxTs = p.timestamp_ns;
    if (p.value < minV) minV = p.value;
    if (p.value > maxV) maxV = p.value;
  }

  // Anchor bottom at 0 for rate/count/storage charts when values are non-negative.
  const isIntegerMetric =
    metric === "items" || metric === "connections" || metric === "errors_total";
  if (minV >= 0) minV = 0;
  if (isIntegerMetric) {
    if (maxV <= 2) {
      maxV = 2;
    } else {
      maxV = Math.ceil(maxV * 1.1);
      if (maxV % 2 !== 0) maxV += 1;
    }
  } else if (minV === maxV) {
    if (metric === "storage_bytes") {
      maxV = minV === 0 ? 1024 : maxV * 1.25;
    } else {
      maxV = minV === 0 ? 2 : maxV * 1.25;
    }
  } else {
    maxV = maxV + (maxV - minV) * 0.1;
  }

  const rangeTs = maxTs - minTs;
  const rangeV = maxV - minV || 1;
  const midV = (minV + maxV) / 2;

  const xForTs = (ts: number) =>
    rangeTs > 0 ? padL + ((ts - minTs) / rangeTs) * innerW : padL + innerW / 2;
  const yForVal = (val: number) => padT + innerH - ((val - minV) / rangeV) * innerH;

  const plotted = visibleSeries.map((s) => {
    const coords = s.points.map((p) => ({
      x: xForTs(p.timestamp_ns),
      y: yForVal(p.value),
      point: p,
    }));
    const linePath = coords
      .map((c, idx) => `${idx === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
      .join(" ");
    const areaPath =
      visibleSeries.length === 1 && coords.length > 1
        ? `${linePath} L${coords[coords.length - 1].x.toFixed(1)},${(padT + innerH).toFixed(1)} L${coords[0].x.toFixed(1)},${(padT + innerH).toFixed(1)} Z`
        : "";
    return { ...s, coords, linePath, areaPath };
  });

  // Collect sorted unique timestamps for crisp snapping on pointer move.
  const uniqueTimestamps = Array.from(new Set(allPoints.map((p) => p.timestamp_ns))).sort(
    (a, b) => a - b,
  );

  const handlePointerMove = (e: React.MouseEvent<SVGRectElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    if (rect.width <= 0 || uniqueTimestamps.length === 0) return;
    const frac = Math.min(1, Math.max(0, (e.clientX - rect.left) / rect.width));
    const targetTs = rangeTs > 0 ? minTs + frac * rangeTs : uniqueTimestamps[0];
    let bestTs = uniqueTimestamps[0];
    let bestDist = Infinity;
    for (const ts of uniqueTimestamps) {
      const d = Math.abs(ts - targetTs);
      if (d < bestDist) {
        bestDist = d;
        bestTs = ts;
      }
    }
    setHoverTs(bestTs);
  };

  const hoverSnapshot =
    hoverTs !== null
      ? plotted
          .map((s) => {
            if (s.coords.length === 0) return null;
            let best = s.coords[0];
            let bestDist = Math.abs(best.point.timestamp_ns - hoverTs);
            for (const c of s.coords) {
              const d = Math.abs(c.point.timestamp_ns - hoverTs);
              if (d < bestDist) {
                bestDist = d;
                best = c;
              }
            }
            return {
              key: s.key,
              label: s.label,
              color: s.color,
              coord: best,
            };
          })
          .filter((item): item is NonNullable<typeof item> => item !== null)
          .sort((a, b) => b.coord.point.value - a.coord.point.value)
      : null;

  const hoverX = hoverTs !== null ? xForTs(hoverTs) : null;
  const hoverPct = hoverX !== null ? (hoverX / width) * 100 : 0;
  const flipTooltip = hoverPct > 58;

  return (
    <div className="flex flex-col gap-2.5">
      <div className="relative rounded-[8px] border border-line bg-subtle/40 px-1.5 pt-1 pb-0.5">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-[226px] select-none block"
          role="img"
          aria-label={t("dashboard.engineTrendChartAria")}
        >
          {visibleSeries.length === 1 && (
            <defs>
              <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={visibleSeries[0].color} stopOpacity="0.18" />
                <stop offset="100%" stopColor={visibleSeries[0].color} stopOpacity="0.01" />
              </linearGradient>
            </defs>
          )}

          {[
            { y: padT, label: formatAxisValue(maxV, metric) },
            { y: padT + innerH / 2, label: formatAxisValue(midV, metric) },
            { y: padT + innerH, label: formatAxisValue(minV, metric) },
          ].map((tick) => (
            <g key={tick.y}>
              <line
                x1={padL}
                x2={width - padR}
                y1={tick.y}
                y2={tick.y}
                stroke="var(--border)"
                strokeDasharray="3 3"
                strokeWidth="1"
              />
              <text
                x={padL - 7}
                y={tick.y + 3.5}
                textAnchor="end"
                fill="var(--text-subtle)"
                fontSize="10"
                fontFamily="var(--font-mono)"
              >
                {tick.label}
              </text>
            </g>
          ))}

          {plotted.map((s) => (
            <g key={s.key}>
              {s.areaPath && <path d={s.areaPath} fill={`url(#${gradId})`} />}
              {s.coords.length > 1 ? (
                <path
                  d={s.linePath}
                  fill="none"
                  stroke={s.color}
                  strokeWidth="1.9"
                  strokeLinejoin="round"
                  strokeLinecap="round"
                />
              ) : (
                s.coords.length === 1 && (
                  <circle cx={s.coords[0].x} cy={s.coords[0].y} r="3.2" fill={s.color} />
                )
              )}
            </g>
          ))}

          {hoverX !== null && (
            <line
              x1={hoverX}
              x2={hoverX}
              y1={padT}
              y2={padT + innerH}
              stroke="var(--border-strong)"
              strokeDasharray="2 2"
              strokeWidth="1"
            />
          )}

          {hoverSnapshot &&
            hoverSnapshot.map((item) => (
              <circle
                key={item.key}
                cx={item.coord.x}
                cy={item.coord.y}
                r="3.8"
                fill={item.color}
                stroke="var(--surface)"
                strokeWidth="1.6"
              />
            ))}

          <text
            x={padL}
            y={height - 6}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatTimeShort(minTs)}
          </text>
          {rangeTs > 0 && (
            <text
              x={padL + innerW / 2}
              y={height - 6}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(Math.round((minTs + maxTs) / 2))}
            </text>
          )}
          {rangeTs > 0 && (
            <text
              x={width - padR}
              y={height - 6}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(maxTs)}
            </text>
          )}

          <rect
            x={padL}
            y={padT}
            width={innerW}
            height={innerH}
            fill="transparent"
            className="cursor-crosshair"
            onMouseMove={handlePointerMove}
            onMouseLeave={() => setHoverTs(null)}
          />
        </svg>

        {hoverSnapshot && hoverTs !== null && (
          <div
            style={{
              left: `${Math.min(96, Math.max(4, hoverPct))}%`,
              transform: flipTooltip ? "translate(-105%, 0)" : "translate(6%, 0)",
            }}
            className="pointer-events-none absolute top-2 z-20 bg-surface border border-line-strong rounded-[8px] px-2.5 py-2 shadow-md font-mono text-[11px] tnum min-w-[148px]"
          >
            <div className="text-faint text-[10px] mb-1">{formatTimeShort(hoverTs)}</div>
            <div className="flex flex-col gap-1">
              {hoverSnapshot.slice(0, 8).map((item) => (
                <div key={item.key} className="flex items-center justify-between gap-3">
                  <span className="inline-flex items-center gap-1.5 text-muted truncate">
                    <EngineDot colorVar={item.color} size={6} />
                    <span>{item.label}</span>
                  </span>
                  <span className="text-ink font-semibold whitespace-nowrap">
                    {formatEngineMetricValue(item.coord.point.value, metric)}
                  </span>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>

      {/* Interactive color legend */}
      {seriesList.length > 0 && (
        <div className="flex items-center flex-wrap gap-x-3 gap-y-1.5 text-[11.5px]">
          {seriesList.map((s) => {
            const active = selectedKey === null || selectedKey === s.key;
            return (
              <button
                key={s.key}
                type="button"
                onClick={() => onSelectKey(selectedKey === s.key ? null : s.key)}
                className={`inline-flex items-center gap-1.5 bg-transparent border-0 p-0 cursor-pointer transition-opacity ${
                  active ? "opacity-100 text-ink" : "opacity-40 text-muted hover:opacity-80"
                }`}
              >
                <EngineDot colorVar={s.color} size={7} />
                <span className="font-medium">{s.label}</span>
                <span className="font-mono text-muted tnum">
                  {formatEngineMetricValue(s.latest, metric)}
                </span>
              </button>
            );
          })}
        </div>
      )}
    </div>
  );
}

// --- Main Dashboard Page ---

interface DashboardPageProps {
  overview: OverviewResponse | null;
  activeProject: string;
  services: ServiceSnapshot[];
  onRefreshAll: () => Promise<void>;
  onOpenService: (type: string, tab?: string) => void;
  onConfigure: (svc: ServiceSnapshot) => void;
  onCopy: (text: string, label?: string) => void;
  onToast: (msg: string, isError?: boolean) => void;
}

export function DashboardPage({
  overview,
  activeProject,
  services,
  onRefreshAll,
  onOpenService,
  onConfigure,
  onCopy,
  onToast,
}: DashboardPageProps) {
  const { t } = useI18n();
  const engineMetricTabs = useMemo<Array<{ id: EngineMetricKey; label: string }>>(
    () => [
      { id: "ops_per_sec", label: t("dashboard.metricOps") },
      { id: "storage_bytes", label: t("dashboard.metricStorage") },
      { id: "items", label: t("dashboard.metricItems") },
      { id: "connections", label: t("dashboard.metricConnections") },
      { id: "errors_total", label: t("dashboard.metricErrors") },
    ],
    [t],
  );
  const timeWindowTabs = useMemo<Array<{ id: TimeWindowKey; label: string }>>(
    () => [
      { id: "15m", label: "15m" },
      { id: "1h", label: "1h" },
      { id: "6h", label: "6h" },
      { id: "24h", label: "24h" },
      { id: "7d", label: "7d" },
      { id: "all", label: t("dashboard.windowAll") },
    ],
    [t],
  );
  const otlp = useMemo(() => services.find((s) => s.meta.type === "otlp") ?? null, [services]);
  const otlpRunning = otlp?.state === "running";
  const selfMonitorConfiguredOff =
    otlp?.options?.self_monitor === false || otlp?.metrics?.extra?.self_monitor === false;

  const [data, setData] = useState<SelfDashboardResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [warming, setWarming] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [actionBusy, setActionBusy] = useState<"enable-start" | "enable-self-mon" | null>(null);

  const [selectedMetric, setSelectedMetric] = useState<EngineMetricKey>("ops_per_sec");
  const [selectedEngineKey, setSelectedEngineKey] = useState<string | null>(null);
  const [timeWindow, setTimeWindow] = useState<TimeWindowKey>("all");

  // SlideDrawer detail state for traces & logs
  const [drawerTrace, setDrawerTrace] = useState<DashboardTraceDetail | null>(null);
  const [drawerTraceSummary, setDrawerTraceSummary] = useState<DashboardTraceSummary | null>(null);
  const [drawerTraceLoading, setDrawerTraceLoading] = useState(false);
  const [drawerLog, setDrawerLog] = useState<DashboardLogRecord | null>(null);

  const reqSeqRef = useRef(0);
  const warmupTimerRef = useRef<number | undefined>(undefined);
  const warmupTriedRef = useRef(false);

  const clearWarmupTimer = useCallback(() => {
    if (warmupTimerRef.current !== undefined) {
      window.clearTimeout(warmupTimerRef.current);
      warmupTimerRef.current = undefined;
    }
  }, []);

  const fetchDashboard = useCallback(
    async (opts?: { silent?: boolean; allowWarmupRetry?: boolean }) => {
      if (!otlpRunning || selfMonitorConfiguredOff) return;
      const reqId = ++reqSeqRef.current;
      if (!opts?.silent) setLoading(true);
      try {
        const res = await api.inspectService<SelfDashboardResponse>(
          activeProject,
          "otlp",
          "self_dashboard",
          { limit: 120, recent_limit: 15, window: timeWindow },
        );
        if (reqId !== reqSeqRef.current) return;
        setData(res);

        const memPts = res.process?.["midbox.process.memory_mb"]?.points?.length ?? 0;
        const hasSamples = memPts > 0 || (res.services?.length ?? 0) > 0;
        if (!hasSamples && res.self_monitor && opts?.allowWarmupRetry && !warmupTriedRef.current) {
          warmupTriedRef.current = true;
          setWarming(true);
          clearWarmupTimer();
          warmupTimerRef.current = window.setTimeout(() => {
            void fetchDashboard({ silent: true, allowWarmupRetry: false });
          }, 800);
        } else {
          setWarming(false);
        }
      } catch (err) {
        if (reqId !== reqSeqRef.current) return;
        setWarming(false);
        if (!opts?.silent) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (reqId === reqSeqRef.current) {
          setLoading(false);
        }
      }
    },
    [activeProject, clearWarmupTimer, onToast, otlpRunning, selfMonitorConfiguredOff, timeWindow],
  );

  // Initial fetch & reset when OTLP state or active project changes.
  useEffect(() => {
    clearWarmupTimer();
    warmupTriedRef.current = false;
    if (!otlpRunning || selfMonitorConfiguredOff) {
      setData(null);
      setWarming(false);
      return;
    }
    void fetchDashboard({ allowWarmupRetry: true });
    return clearWarmupTimer;
  }, [activeProject, otlpRunning, selfMonitorConfiguredOff, fetchDashboard, clearWarmupTimer]);

  // 5-second live polling when active.
  useEffect(() => {
    if (!autoRefresh || !otlpRunning || selfMonitorConfiguredOff) return;
    if (data && data.self_monitor === false) return;
    const id = window.setInterval(() => {
      void fetchDashboard({ silent: true, allowWarmupRetry: false });
    }, 5000);
    return () => window.clearInterval(id);
  }, [autoRefresh, data, fetchDashboard, otlpRunning, selfMonitorConfiguredOff]);

  const handleEnableAndStartOtlp = async () => {
    if (!otlp) {
      onToast(t("dashboard.otlpNotRegistered"), true);
      return;
    }
    setActionBusy("enable-start");
    try {
      if (otlp.options?.self_monitor === false) {
        await api.updateServiceConfig(activeProject, "otlp", {
          host: otlp.host,
          port: otlp.port,
          options: { ...(otlp.options ?? {}), self_monitor: true },
        });
      }
      await api.serviceAction(activeProject, "otlp", "start");
      onToast(t("dashboard.otlpStarted"));
      warmupTriedRef.current = false;
      setWarming(true);
      await onRefreshAll();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      await onRefreshAll();
    } finally {
      setActionBusy(null);
    }
  };

  const handleEnableSelfMonitor = async () => {
    if (!otlp) return;
    setActionBusy("enable-self-mon");
    try {
      await api.updateServiceConfig(activeProject, "otlp", {
        host: otlp.host,
        port: otlp.port,
        options: { ...(otlp.options ?? {}), self_monitor: true },
      });
      onToast(t("dashboard.selfMonEnabled"));
      warmupTriedRef.current = false;
      setWarming(true);
      await onRefreshAll();
      void fetchDashboard({ allowWarmupRetry: true });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setActionBusy(null);
    }
  };

  const openTraceDrawer = async (trace: DashboardTraceSummary) => {
    setDrawerTraceSummary(trace);
    setDrawerTrace(null);
    setDrawerTraceLoading(true);
    try {
      const detail = await api.inspectService<DashboardTraceDetail>(activeProject, "otlp", "trace", {
        trace_id: trace.trace_id,
      });
      setDrawerTrace(detail);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDrawerTraceLoading(false);
    }
  };

  const selfMonitorDisabled =
    otlpRunning && (selfMonitorConfiguredOff || (data !== null && data.self_monitor === false));

  // Map service type -> snapshot for quick display names & live state lookup.
  const serviceMap = useMemo(() => {
    const m = new Map<string, ServiceSnapshot>();
    for (const s of services) m.set(s.meta.type, s);
    return m;
  }, [services]);

  const monitoredServices = data?.services ?? [];
  const multiProject = useMemo(() => {
    const set = new Set(monitoredServices.map((s) => s.project).filter(Boolean));
    return set.size > 1;
  }, [monitoredServices]);

  const engineChartSeries = useMemo<EngineChartSeries[]>(() => {
    return monitoredServices.map((entry) => {
      const key = serviceEntryKey(entry);
      const vis = getEngineVisual(entry.service);
      const snap = serviceMap.get(entry.service);
      const baseName = vis.navLabel ?? snap?.meta.display_name ?? entry.service;
      const label = multiProject && entry.project ? `${baseName} (${entry.project})` : baseName;
      const latestMap: Record<EngineMetricKey, number> = {
        ops_per_sec: entry.ops_per_sec,
        storage_bytes: entry.storage_bytes,
        items: entry.items,
        connections: entry.connections,
        errors_total: entry.errors_total,
      };
      return {
        key,
        service: entry.service,
        label,
        color: vis.colorVar,
        latest: latestMap[selectedMetric] ?? 0,
        points: entry.series?.[selectedMetric] ?? [],
      };
    });
  }, [monitoredServices, multiProject, selectedMetric, serviceMap]);

  // Clear engine filter if that engine disappeared after namespace switch.
  useEffect(() => {
    if (selectedEngineKey && !engineChartSeries.some((s) => s.key === selectedEngineKey)) {
      setSelectedEngineKey(null);
    }
  }, [engineChartSeries, selectedEngineKey]);

  // --- Guard State 1: OTLP is NOT running ---
  if (!otlpRunning) {
    const otlpAddr = otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318";
    return (
      <div className="flex-1 overflow-y-auto px-4 py-6 md:px-8 md:py-10 grid place-items-center">
        <div className="w-full max-w-[520px] bg-surface border border-line rounded-[12px] p-6 shadow-sm flex flex-col gap-4">
          <div className="flex items-start justify-between gap-3">
            <div className="flex items-center gap-3 min-w-0">
              <div className="w-10 h-10 rounded-[10px] bg-subtle border border-line grid place-items-center shrink-0">
                <EngineLogo type="otlp" size={22} />
              </div>
              <div className="min-w-0">
                <h1 className="m-0 text-[16px] font-semibold tracking-[-0.02em] text-ink">
                  {t("dashboard.title")}
                </h1>
                <div className="text-[12px] font-mono text-muted mt-0.5 tnum">
                  {t("dashboard.guardStoppedSubtitle", { addr: otlpAddr })}
                </div>
              </div>
            </div>
            <StatusPill state={otlp?.state ?? "stopped"} />
          </div>

          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {t("dashboard.guardStoppedDescPrefix")}
            <strong className="text-ink font-medium">
              {t("dashboard.guardStoppedDescHighlight")}
            </strong>
            {t("dashboard.guardStoppedDescSuffix")}
          </p>

          {otlp?.last_error && (
            <div className="text-[12px] text-err bg-err-soft px-3 py-2 rounded-[8px] font-mono break-words">
              {otlp.last_error}
            </div>
          )}

          <div className="flex items-center gap-2 flex-wrap pt-1">
            <Button
              variant="primary"
              disabled={actionBusy !== null || !otlp}
              onClick={() => void handleEnableAndStartOtlp()}
            >
              {actionBusy === "enable-start" ? (
                <Loader2 className="w-3.5 h-3.5 animate-spin" />
              ) : (
                <Play className="w-3.5 h-3.5 fill-current" />
              )}
              <span>
                {actionBusy === "enable-start"
                  ? t("dashboard.startingOtlp")
                  : t("dashboard.enableAndStartOtlp")}
              </span>
            </Button>
            {otlp && (
              <Button onClick={() => onConfigure(otlp)}>
                <SlidersHorizontal className="w-3.5 h-3.5" />
                <span>{t("dashboard.configureOtlp")}</span>
              </Button>
            )}
            <Button variant="subtle" onClick={() => onOpenService("otlp")}>
              <span>{t("dashboard.openOtlp")}</span>
              <ArrowUpRight className="w-3.5 h-3.5" />
            </Button>
          </div>
        </div>
      </div>
    );
  }

  // --- Guard State 2: OTLP running, but self_monitor === false ---
  if (selfMonitorDisabled) {
    const otlpAddr = otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318";
    return (
      <div className="flex-1 overflow-y-auto px-4 py-6 md:px-8 md:py-10 grid place-items-center">
        <div className="w-full max-w-[520px] bg-surface border border-line rounded-[12px] p-6 shadow-sm flex flex-col gap-4">
          <div className="flex items-start justify-between gap-3">
            <div className="flex items-center gap-3 min-w-0">
              <div className="w-10 h-10 rounded-[10px] bg-subtle border border-line grid place-items-center shrink-0">
                <EngineLogo type="otlp" size={22} />
              </div>
              <div className="min-w-0">
                <h1 className="m-0 text-[16px] font-semibold tracking-[-0.02em] text-ink">
                  {t("dashboard.guardDisabledTitle")}
                </h1>
                <div className="text-[12px] font-mono text-muted mt-0.5 tnum">
                  {t("dashboard.guardDisabledSubtitle", { addr: otlpAddr })}
                </div>
              </div>
            </div>
            <StatusPill state="neutral" label={t("dashboard.guardDisabledBadge")} />
          </div>

          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {t("dashboard.guardDisabledDescPrefix")}
            <strong className="text-ink font-medium">
              {t("dashboard.guardDisabledDescHighlight")}
            </strong>
            {t("dashboard.guardDisabledDescSuffix")}
          </p>

          <div className="flex items-center gap-2 flex-wrap pt-1">
            <Button
              variant="primary"
              disabled={actionBusy !== null}
              onClick={() => void handleEnableSelfMonitor()}
            >
              {actionBusy === "enable-self-mon" ? (
                <Loader2 className="w-3.5 h-3.5 animate-spin" />
              ) : (
                <Activity className="w-3.5 h-3.5" />
              )}
              <span>
                {actionBusy === "enable-self-mon"
                  ? t("dashboard.enabling")
                  : t("dashboard.enableSelfMon")}
              </span>
            </Button>
            {otlp && (
              <Button onClick={() => onConfigure(otlp)}>
                <SlidersHorizontal className="w-3.5 h-3.5" />
                <span>{t("dashboard.configureOtlp")}</span>
              </Button>
            )}
            <Button variant="subtle" onClick={() => onOpenService("otlp")}>
              <span>{t("dashboard.openOtlp")}</span>
              <ArrowUpRight className="w-3.5 h-3.5" />
            </Button>
          </div>
        </div>
      </div>
    );
  }

  // --- Active State ---
  const memSeries = data?.process?.["midbox.process.memory_mb"];
  const goroutineSeries = data?.process?.["midbox.process.goroutines"];
  const runningSeries = data?.process?.["midbox.services.running"];

  const memLatest =
    memSeries && memSeries.points.length > 0 ? memSeries.latest : (overview?.memory_mb ?? 0);
  const goroutinesLatest =
    goroutineSeries && goroutineSeries.points.length > 0 ? Math.round(goroutineSeries.latest) : 0;

  const runningInNs = services.filter((s) => s.state === "running").length;
  const totalInNs = services.length || overview?.total_services || 0;
  const scrapeSec =
    data?.scrape_interval_sec ||
    Number(otlp?.metrics?.extra?.scrape_interval_sec) ||
    Number(otlp?.options?.scrape_interval_sec) ||
    5;
  const retentionHours =
    data?.retention_hours !== undefined
      ? data.retention_hours
      : otlp?.metrics?.extra?.retention_hours !== undefined
        ? Number(otlp.metrics.extra.retention_hours)
        : otlp?.options?.retention_hours !== undefined
          ? Number(otlp.options.retention_hours)
          : 168;
  const otlpAddr = data?.otlp_addr || (otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318");

  const totals = data?.totals;
  const totalOpsPerSec = totals?.total_ops_per_sec ?? overview?.ops_per_sec ?? 0;
  const totalOps = totals?.total_ops ?? 0;
  const totalErrors = totals?.total_errors ?? 0;
  const recentTraces = data?.recent_traces ?? [];
  const recentLogs = data?.recent_logs ?? [];

  const isWarming = warming || (loading && data === null);

  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-[26px]">
      <div className="w-full max-w-[1240px] mx-auto flex flex-col gap-5">
        {/* Header Bar */}
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex items-center gap-2.5 flex-wrap">
            <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em] text-ink">
              {t("dashboard.title")}
            </h1>
            <StatusPill
              state="running"
              label={t("dashboard.statusBadge", {
                sec: scrapeSec,
                retention: formatRetentionHours(retentionHours, t("common.off")),
                addr: otlpAddr,
              })}
            />
            {isWarming && (
              <span className="inline-flex items-center gap-1.5 text-[11.5px] font-mono text-muted px-2 py-0.5 rounded-full bg-subtle border border-line">
                <Loader2 className="w-3 h-3 animate-spin" />
                <span>{t("dashboard.warmingUp")}</span>
              </span>
            )}
          </div>

          <div className="flex items-center gap-2 flex-wrap">
            <SegmentedTabs
              items={timeWindowTabs}
              value={timeWindow}
              onChange={(id) => setTimeWindow(id as TimeWindowKey)}
            />
            <Button
              size="sm"
              variant={autoRefresh ? "default" : "subtle"}
              onClick={() => setAutoRefresh((v) => !v)}
              title={
                autoRefresh ? t("dashboard.pauseAutoRefresh") : t("dashboard.resumeAutoRefresh")
              }
            >
              {autoRefresh ? (
                <>
                  <Pause className="w-3.5 h-3.5" />
                  <span>{t("dashboard.live5s")}</span>
                </>
              ) : (
                <>
                  <Play className="w-3.5 h-3.5" />
                  <span>{t("common.paused")}</span>
                </>
              )}
            </Button>
            <Button
              size="sm"
              disabled={loading}
              onClick={() => void fetchDashboard({ allowWarmupRetry: false })}
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              <span>{t("common.refresh")}</span>
            </Button>
            <Button size="sm" onClick={() => onOpenService("otlp")}>
              <span>{t("dashboard.openOtlp")}</span>
              <ArrowUpRight className="w-3.5 h-3.5" />
            </Button>
            {otlp && (
              <Button size="sm" onClick={() => onConfigure(otlp)}>
                <SlidersHorizontal className="w-3.5 h-3.5" />
                <span>{t("common.configure")}</span>
              </Button>
            )}
          </div>
        </div>

        {/* Core KPI Row (4 high-contrast cards pinned at top) */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 tnum">
          {/* 1. Process Memory */}
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
            <div className="flex flex-col gap-1 min-w-0">
              <span className="text-[11.5px] text-muted font-medium">
                {t("dashboard.processMemory")}
              </span>
              <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink whitespace-nowrap">
                {memLatest.toFixed(1)}{" "}
                <span className="text-[11.5px] font-normal text-muted">MB</span>
              </strong>
              <span className="text-[11px] font-mono text-faint">
                {memSeries && memSeries.points.length > 0
                  ? t("dashboard.minMax", {
                      min: memSeries.min.toFixed(1),
                      max: memSeries.max.toFixed(1),
                    })
                  : t("dashboard.waitingScrape")}
              </span>
            </div>
            <MiniSparkline points={memSeries?.points ?? []} stroke="var(--accent)" />
          </div>

          {/* 2. Goroutines */}
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
            <div className="flex flex-col gap-1 min-w-0">
              <span className="text-[11.5px] text-muted font-medium">
                {t("dashboard.goroutines")}
              </span>
              <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink">
                {goroutineSeries && goroutineSeries.points.length > 0
                  ? goroutinesLatest.toLocaleString()
                  : "—"}
              </strong>
              <span className="text-[11px] font-mono text-faint">
                {goroutineSeries && goroutineSeries.points.length > 0
                  ? t("dashboard.minMax", {
                      min: Math.round(goroutineSeries.min),
                      max: Math.round(goroutineSeries.max),
                    })
                  : t("dashboard.waitingScrape")}
              </span>
            </div>
            <MiniSparkline points={goroutineSeries?.points ?? []} stroke="var(--engine-otlp)" />
          </div>

          {/* 3. Active Engines */}
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
            <div className="flex flex-col gap-1 min-w-0">
              <span className="text-[11.5px] text-muted font-medium">
                {t("dashboard.activeEngines")}
              </span>
              <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink">
                {runningInNs} / {totalInNs}
              </strong>
              <span className="text-[11px] font-mono text-faint truncate">
                ns:{activeProject}
                {totals ? ` · ${t("dashboard.scrapedCount", { count: totals.running_services })}` : ""}
              </span>
            </div>
            <MiniSparkline points={runningSeries?.points ?? []} stroke="var(--green-dot)" />
          </div>

          {/* 4. Throughput & Errors */}
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col justify-between gap-1.5">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[11.5px] text-muted font-medium">
                {t("dashboard.throughputAndErrors")}
              </span>
              <span
                className={`text-[10.5px] font-mono font-semibold px-2 py-[1px] rounded-full ${
                  totalErrors > 0 ? "bg-err-soft text-err" : "bg-subtle text-muted"
                }`}
              >
                {t("dashboard.errorCount", { count: Math.round(totalErrors).toLocaleString() })}
              </span>
            </div>
            <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink flex items-baseline gap-1.5">
              <span>{formatRate(totalOpsPerSec)}</span>
              <span className="text-[11.5px] font-normal text-muted">ops/s</span>
            </strong>
            <span className="text-[11px] font-mono text-faint">
              {t("dashboard.totalOpsAndConns", {
                ops: Math.round(totalOps).toLocaleString(),
                conns: Math.round(totals?.total_connections ?? overview?.connections ?? 0),
              })}
            </span>
          </div>
        </div>

        {/* Host & Engine Trend Charts (2-col desktop, 1-col mobile) */}
        <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
          {/* Left: Process Memory & Goroutines */}
          <section className="bg-surface border border-line rounded-[12px] p-4 shadow-xs flex flex-col gap-3.5 min-w-0">
            <div className="flex items-center justify-between gap-2">
              <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
                {t("dashboard.hostProcess")}
              </h2>
              <span className="text-[11px] font-mono text-faint tnum">
                {t("dashboard.samplesCount", { count: memSeries?.points.length ?? 0 })}
              </span>
            </div>

            <AreaTrendChart
              title={t("dashboard.memoryAllocChart")}
              points={memSeries?.points ?? []}
              formatVal={(v) => `${v.toFixed(2)} MB`}
              formatAxis={(v) => formatAxisValue(v, "mb")}
              stroke="var(--accent)"
              warming={isWarming}
            />

            <AreaTrendChart
              title={t("dashboard.goroutines")}
              points={goroutineSeries?.points ?? []}
              formatVal={(v) => `${Math.round(v).toLocaleString()}`}
              formatAxis={(v) => formatAxisValue(v, "count")}
              stroke="var(--engine-otlp)"
              warming={isWarming}
              integer
            />
          </section>

          {/* Right: Per-Engine Metric Trends */}
          <section className="bg-surface border border-line rounded-[12px] p-4 shadow-xs flex flex-col gap-3 min-w-0">
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
                {t("dashboard.engineMetrics")}
              </h2>
              <SegmentedTabs
                items={engineMetricTabs}
                value={selectedMetric}
                onChange={(id) => setSelectedMetric(id as EngineMetricKey)}
              />
            </div>

            {/* Engine Filter Pills */}
            <div className="flex items-center gap-1.5 flex-wrap">
              <button
                type="button"
                onClick={() => setSelectedEngineKey(null)}
                className={`inline-flex items-center gap-1.5 h-[25px] px-2.5 rounded-full text-[11.5px] font-medium border cursor-pointer transition-colors ${
                  selectedEngineKey === null
                    ? "bg-accent text-accent-fg border-accent"
                    : "bg-subtle text-muted border-line hover:text-ink hover:border-line-strong"
                }`}
              >
                {t("dashboard.allEngines", { count: engineChartSeries.length })}
              </button>
              {engineChartSeries.map((s) => {
                const active = selectedEngineKey === s.key;
                return (
                  <button
                    key={s.key}
                    type="button"
                    onClick={() => setSelectedEngineKey(active ? null : s.key)}
                    className={`inline-flex items-center gap-1.5 h-[25px] px-2.5 rounded-full text-[11.5px] font-medium border cursor-pointer transition-colors ${
                      active
                        ? "bg-accent text-accent-fg border-accent"
                        : "bg-surface text-muted border-line hover:text-ink hover:border-line-strong"
                    }`}
                  >
                    <EngineDot colorVar={s.color} size={6} />
                    <span>{s.label}</span>
                  </button>
                );
              })}
            </div>

            <MultiEngineTrendChart
              seriesList={engineChartSeries}
              metric={selectedMetric}
              warming={isWarming}
              selectedKey={selectedEngineKey}
              onSelectKey={setSelectedEngineKey}
            />
          </section>
        </div>

        {/* Middleware Telemetry Matrix Table */}
        <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden">
          <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
            <div className="flex items-center gap-2">
              <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
                {t("dashboard.middlewareTelemetry")}
              </h2>
              <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
                {monitoredServices.length}
              </span>
            </div>
            {totals && (
              <span className="text-[11.5px] font-mono text-faint tnum">
                {t("dashboard.totalStorageAndItems", {
                  storage: formatBytes(totals.total_storage_bytes),
                  items: Math.round(totals.total_items).toLocaleString(),
                })}
              </span>
            )}
          </div>

          {monitoredServices.length === 0 ? (
            <div className="px-4 py-8 text-center text-[12.5px] text-faint">
              {isWarming
                ? t("dashboard.collectingMiddlewareMetrics")
                : t("dashboard.noMiddlewareMetrics")}
            </div>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full border-collapse font-mono text-[12.5px] tnum">
                <thead>
                  <tr>
                    <th className="text-left px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("dashboard.colService")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("common.opsPerSec")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("dashboard.colTotalOps")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("common.connections")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("common.errors")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("common.items")}
                    </th>
                    <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                      {t("common.storage")}
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {monitoredServices.map((row) => {
                    const snap = serviceMap.get(row.service);
                    const vis = getEngineVisual(row.service);
                    const displayName = vis.navLabel ?? snap?.meta.display_name ?? row.service;
                    const key = serviceEntryKey(row);
                    return (
                      <tr
                        key={key}
                        onClick={() => onOpenService(row.service)}
                        className="cursor-pointer hover:bg-hover/70 transition-colors"
                      >
                        <td className="px-4 py-2.5 border-b border-line/70 font-sans">
                          <div className="flex items-center gap-2.5">
                            <EngineLogo type={row.service} size={17} />
                            <span className="font-medium text-ink">{displayName}</span>
                            {multiProject && row.project && (
                              <span className="text-[10.5px] font-mono text-faint px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line">
                                {row.project}
                              </span>
                            )}
                            {snap && <StatusDot state={snap.state} />}
                          </div>
                        </td>
                        <td className="px-4 py-2.5 border-b border-line/70 text-right text-ink font-semibold">
                          {formatRate(row.ops_per_sec)}
                        </td>
                        <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                          {Math.round(row.ops_total).toLocaleString()}
                        </td>
                        <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                          {Math.round(row.connections).toLocaleString()}
                        </td>
                        <td
                          className={`px-4 py-2.5 border-b border-line/70 text-right ${
                            row.errors_total > 0 ? "text-err font-semibold" : "text-faint"
                          }`}
                        >
                          {Math.round(row.errors_total).toLocaleString()}
                        </td>
                        <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                          {Math.round(row.items).toLocaleString()}
                        </td>
                        <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                          {formatBytes(row.storage_bytes)}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </section>

        {/* Recent Self-Traces & Lifecycle Logs (2-col grid) */}
        <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
          {/* Left: Recent midbox Traces */}
          <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden flex flex-col min-w-0">
            <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
              <div className="flex items-center gap-2 min-w-0">
                <GitBranch className="w-3.5 h-3.5 text-muted shrink-0" />
                <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink truncate">
                  {t("dashboard.recentTraces")}
                </h2>
                <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
                  {totals?.midbox_traces ?? recentTraces.length}
                </span>
              </div>
              <Button size="xs" variant="subtle" onClick={() => onOpenService("otlp", "traces")}>
                <span>{t("dashboard.allTraces")}</span>
                <ArrowUpRight className="w-3 h-3" />
              </Button>
            </div>

            {recentTraces.length === 0 ? (
              <div className="px-4 py-8 text-center text-[12.5px] text-faint">
                {t("dashboard.noTraces")}
              </div>
            ) : (
              <div className="divide-y divide-line/70">
                {recentTraces.map((tr) => (
                  <button
                    key={tr.trace_id}
                    type="button"
                    onClick={() => void openTraceDrawer(tr)}
                    className="w-full flex items-center justify-between gap-3 px-4 py-2.5 text-left bg-transparent border-0 cursor-pointer hover:bg-hover/70 transition-colors"
                  >
                    <div className="min-w-0 flex-1 flex items-center gap-2">
                      <span
                        className={`text-[10px] font-mono font-semibold px-1.5 py-[1px] rounded-[4px] shrink-0 ${
                          tr.has_error ? "bg-err-soft text-err" : "bg-ok-soft text-ok"
                        }`}
                      >
                        {tr.status}
                      </span>
                      <span className="font-mono text-[12px] text-ink truncate" title={tr.root_span}>
                        {tr.root_span}
                      </span>
                    </div>
                    <div className="flex items-center gap-3 shrink-0 font-mono text-[11.5px] tnum text-muted">
                      <span className="text-faint">{tr.span_count}sp</span>
                      <span className="text-ink font-medium w-[58px] text-right">
                        {formatDurationMs(tr.duration_ms)}
                      </span>
                      <span className="text-faint w-[62px] text-right">
                        {formatTimeShort(tr.start_time_unix_nano)}
                      </span>
                    </div>
                  </button>
                ))}
              </div>
            )}
          </section>

          {/* Right: Recent midbox Logs */}
          <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden flex flex-col min-w-0">
            <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
              <div className="flex items-center gap-2 min-w-0">
                <FileText className="w-3.5 h-3.5 text-muted shrink-0" />
                <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink truncate">
                  {t("dashboard.recentLogs")}
                </h2>
                <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
                  {totals?.midbox_logs ?? recentLogs.length}
                </span>
              </div>
              <Button size="xs" variant="subtle" onClick={() => onOpenService("otlp", "logs")}>
                <span>{t("dashboard.allLogs")}</span>
                <ArrowUpRight className="w-3 h-3" />
              </Button>
            </div>

            {recentLogs.length === 0 ? (
              <div className="px-4 py-8 text-center text-[12.5px] text-faint">
                {t("dashboard.noLogs")}
              </div>
            ) : (
              <div className="divide-y divide-line/70">
                {recentLogs.map((log, idx) => (
                  <button
                    key={`${log.time_unix_nano}-${idx}`}
                    type="button"
                    onClick={() => setDrawerLog(log)}
                    className="w-full flex items-center justify-between gap-3 px-4 py-2.5 text-left bg-transparent border-0 cursor-pointer hover:bg-hover/70 transition-colors"
                  >
                    <div className="min-w-0 flex-1 flex items-center gap-2">
                      <span
                        className={`text-[10px] font-mono font-semibold px-1.5 py-[1px] rounded-[4px] shrink-0 ${severityBadgeClass(log.severity_text)}`}
                      >
                        {log.severity_text || "INFO"}
                      </span>
                      <span className="font-mono text-[12px] text-ink truncate" title={log.body}>
                        {log.body}
                      </span>
                    </div>
                    <span className="font-mono text-[11.5px] tnum text-faint shrink-0">
                      {formatTimeShort(log.time_unix_nano)}
                    </span>
                  </button>
                ))}
              </div>
            )}
          </section>
        </div>
      </div>

      {/* Trace Inspector SlideDrawer */}
      <SlideDrawer
        open={drawerTraceSummary !== null}
        title={drawerTraceSummary?.root_span || t("dashboard.traceDetail")}
        subtitle={drawerTraceSummary ? `trace_id: ${drawerTraceSummary.trace_id}` : undefined}
        size="lg"
        onClose={() => {
          setDrawerTraceSummary(null);
          setDrawerTrace(null);
        }}
        headerActions={
          drawerTraceSummary && (
            <Button
              size="xs"
              variant="default"
              onClick={() => {
                setDrawerTraceSummary(null);
                setDrawerTrace(null);
                onOpenService("otlp", "traces");
              }}
            >
              <span>{t("dashboard.otlpTraces")}</span>
              <ArrowUpRight className="w-3 h-3" />
            </Button>
          )
        }
      >
        {drawerTraceLoading ? (
          <div className="py-10 grid place-items-center text-[12.5px] text-muted">
            <span className="inline-flex items-center gap-2">
              <Loader2 className="w-4 h-4 animate-spin" />
              <span>{t("dashboard.loadingSpans")}</span>
            </span>
          </div>
        ) : drawerTrace ? (
          <div className="flex flex-col gap-4">
            <div className="flex items-center gap-2 flex-wrap font-mono text-[12px] tnum">
              <StatusPill
                state={drawerTrace.has_error ? "error" : "running"}
                label={drawerTrace.has_error ? "ERROR" : "OK"}
              />
              <span className="text-ink font-semibold">
                {formatDurationMs(drawerTrace.duration_ms)}
              </span>
              <span className="text-faint">·</span>
              <span className="text-muted">
                {t("dashboard.spansCount", { count: drawerTrace.span_count })}
              </span>
              <span className="text-faint">·</span>
              <span className="text-muted">{formatTimePrecise(drawerTrace.start_time_unix_nano)}</span>
              <button
                type="button"
                onClick={() => onCopy(drawerTrace.trace_id, t("dashboard.copiedTraceId"))}
                className="ml-auto inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-muted hover:text-ink cursor-pointer text-[11px]"
              >
                <Copy className="w-3 h-3" />
                <span>{t("dashboard.copyId")}</span>
              </button>
            </div>

            <div className="border border-line rounded-[8px] overflow-hidden divide-y divide-line/70">
              {drawerTrace.spans.map((sp) => {
                const totalNs = Math.max(
                  1,
                  drawerTrace.end_time_unix_nano - drawerTrace.start_time_unix_nano,
                );
                const offsetPct = Math.max(
                  0,
                  Math.min(
                    100,
                    ((sp.start_time_unix_nano - drawerTrace.start_time_unix_nano) / totalNs) * 100,
                  ),
                );
                const widthPct = Math.max(
                  1.5,
                  Math.min(
                    100 - offsetPct,
                    ((sp.end_time_unix_nano - sp.start_time_unix_nano) / totalNs) * 100,
                  ),
                );
                const isErr = sp.status_code === "ERROR";
                const attrRows = mapToKeyValueRows(sp.attributes);
                return (
                  <div key={sp.span_id} className="px-3.5 py-2.5 flex flex-col gap-2 bg-surface">
                    <div className="flex items-center justify-between gap-2">
                      <div
                        className="flex items-center gap-1.5 min-w-0"
                        style={{ paddingLeft: `${Math.min(sp.depth, 6) * 12}px` }}
                      >
                        {sp.depth > 0 && <span className="text-faint font-mono text-[11px]">└</span>}
                        <span
                          className={`font-mono text-[12px] font-medium truncate ${
                            isErr ? "text-err" : "text-ink"
                          }`}
                        >
                          {sp.name}
                        </span>
                      </div>
                      <span className="font-mono text-[11.5px] tnum text-muted shrink-0">
                        {formatDurationMs(sp.duration_ms)}
                      </span>
                    </div>
                    <div className="relative h-2 rounded-full bg-subtle overflow-hidden">
                      <div
                        style={{ left: `${offsetPct}%`, width: `${widthPct}%` }}
                        className={`absolute inset-y-0 rounded-full ${
                          isErr ? "bg-err" : "bg-accent"
                        }`}
                      />
                    </div>
                    {sp.status_message && (
                      <div className="text-[11.5px] font-mono text-err bg-err-soft px-2.5 py-1.5 rounded-[6px]">
                        {sp.status_message}
                      </div>
                    )}
                    {attrRows.length > 0 && (
                      <AttrKeyValueTable
                        rows={attrRows}
                        keyHeader={t("common.attribute")}
                        valueHeader={t("common.value")}
                      />
                    )}
                  </div>
                );
              })}
            </div>
          </div>
        ) : (
          <div className="py-8 text-center text-[12.5px] text-faint">
            {t("dashboard.traceEvicted")}
          </div>
        )}
      </SlideDrawer>

      {/* Log Record Inspector SlideDrawer */}
      <SlideDrawer
        open={drawerLog !== null}
        title={t("dashboard.logRecord")}
        subtitle={drawerLog ? formatTimePrecise(drawerLog.time_unix_nano) : undefined}
        size="md"
        onClose={() => setDrawerLog(null)}
        headerActions={
          <Button
            size="xs"
            variant="default"
            onClick={() => {
              setDrawerLog(null);
              onOpenService("otlp", "logs");
            }}
          >
            <span>{t("dashboard.otlpLogs")}</span>
            <ArrowUpRight className="w-3 h-3" />
          </Button>
        }
      >
        {drawerLog && (
          <div className="flex flex-col gap-4">
            <div className="flex items-center gap-2 flex-wrap">
              <span
                className={`text-[11px] font-mono font-semibold px-2 py-0.5 rounded-[5px] ${severityBadgeClass(drawerLog.severity_text)}`}
              >
                {drawerLog.severity_text || "INFO"}
              </span>
              <span className="text-[11.5px] font-mono text-muted">{drawerLog.service}</span>
              {drawerLog.trace_id && (
                <button
                  type="button"
                  onClick={() => onCopy(drawerLog.trace_id || "", t("dashboard.copiedTraceId"))}
                  className="ml-auto inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-[11px] font-mono text-muted hover:text-ink cursor-pointer"
                >
                  <span>trace:{drawerLog.trace_id.slice(0, 12)}</span>
                  <Copy className="w-3 h-3" />
                </button>
              )}
            </div>

            <div className="bg-code border border-line rounded-[8px] px-3.5 py-3 font-mono text-[12.5px] text-ink whitespace-pre-wrap break-words leading-relaxed">
              {drawerLog.body}
            </div>

            {mapToKeyValueRows(drawerLog.attributes).length > 0 && (
              <div className="flex flex-col gap-1.5">
                <div className="text-[11px] font-semibold uppercase tracking-[0.05em] text-faint">
                  {t("dashboard.attributes")}
                </div>
                <AttrKeyValueTable
                  rows={mapToKeyValueRows(drawerLog.attributes)}
                  keyHeader={t("common.key")}
                  valueHeader={t("common.value")}
                />
              </div>
            )}

            {mapToKeyValueRows(drawerLog.resource_attributes).length > 0 && (
              <div className="flex flex-col gap-1.5">
                <div className="text-[11px] font-semibold uppercase tracking-[0.05em] text-faint">
                  {t("dashboard.resourceAttributes")}
                </div>
                <AttrKeyValueTable
                  rows={mapToKeyValueRows(drawerLog.resource_attributes)}
                  keyHeader={t("common.key")}
                  valueHeader={t("common.value")}
                />
              </div>
            )}
          </div>
        )}
      </SlideDrawer>
    </div>
  );
}
