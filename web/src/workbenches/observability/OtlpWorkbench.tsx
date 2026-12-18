import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  ArrowLeft,
  CheckCircle2,
  Clock,
  FileText,
  GitBranch,
  Layers,
  Pause,
  Play,
  RefreshCw,
  Sparkles,
  Trash2,
  X,
  AlertCircle,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  EmptyState,
  IconButton,
  Modal,
  SegmentedTabs,
  SlideDrawer,
  StatusPill,
} from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  ResourceTable,
  SplitBrowser,
  StructuredTable,
  WorkbenchShell,
  type BrowserItem,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import type { WorkbenchProps } from "@/workbenches/registry";

// --- Local OTLP Workbench Types ---

interface OtlpSummary {
  spans: number;
  traces: number;
  metrics: number;
  metric_series: number;
  logs: number;
  error_spans: number;
  services: string[];
  self_monitor: boolean;
  scrape_interval_sec: number;
  retention_hours?: number;
  persist: boolean;
  storage_bytes: number;
}

interface OtlpTraceSummary {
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

interface OtlpTracesResult {
  total: number;
  services: string[];
  traces: OtlpTraceSummary[];
}

interface OtlpSpanEvent {
  time_unix_nano: number;
  name: string;
  attributes?: Record<string, unknown>;
}

interface OtlpWaterfallSpan {
  trace_id: string;
  span_id: string;
  parent_span_id?: string;
  name: string;
  kind?: string;
  service: string;
  scope_name?: string;
  start_time_unix_nano: number;
  end_time_unix_nano: number;
  duration_ms: number;
  status_code: string;
  status_message?: string;
  attributes?: Record<string, unknown>;
  resource_attributes?: Record<string, unknown>;
  events?: OtlpSpanEvent[];
  depth: number;
}

interface OtlpTraceDetail {
  trace_id: string;
  service: string;
  services: string[];
  root_span: string;
  start_time_unix_nano: number;
  end_time_unix_nano: number;
  duration_ms: number;
  span_count: number;
  has_error: boolean;
  spans: OtlpWaterfallSpan[];
}

interface OtlpMetricSeries {
  name: string;
  service: string;
  type: string;
  unit?: string;
  description?: string;
  latest_value: number;
  latest_time_unix_nano: number;
  min_value: number;
  max_value: number;
  avg_value: number;
  point_count: number;
  series_count?: number;
  self_monitor: boolean;
}

interface OtlpMetricPoint {
  name: string;
  description?: string;
  unit?: string;
  type: string;
  service: string;
  time_unix_nano: number;
  value: number;
  count?: number;
  sum?: number;
  bucket_counts?: number[];
  explicit_bounds?: number[];
  attributes?: Record<string, unknown>;
  resource_attributes?: Record<string, unknown>;
}

interface OtlpMetricsResult {
  total: number;
  services: string[];
  series?: OtlpMetricSeries[];
  metric?: OtlpMetricSeries;
  points?: OtlpMetricPoint[];
}

interface OtlpLogRecord {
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

interface OtlpLogsResult {
  total: number;
  services: string[];
  logs: OtlpLogRecord[];
}

interface OtlpSeedResult {
  status: string;
  spans_seeded: number;
  metrics_seeded: number;
  logs_seeded: number;
}

type OtlpTab = "traces" | "metrics" | "logs" | "quickstart";
type SnippetLang = "curl" | "go" | "python" | "node";
type TimeWindowKey = "15m" | "1h" | "6h" | "24h" | "7d" | "all";

const TIME_WINDOW_OPTIONS: Array<{ id: TimeWindowKey; label: string }> = [
  { id: "15m", label: "15m" },
  { id: "1h", label: "1h" },
  { id: "6h", label: "6h" },
  { id: "24h", label: "24h" },
  { id: "7d", label: "7d" },
  { id: "all", label: "All" },
];

function formatRetentionLabel(hours?: number, unlimitedLabel = "Unlimited"): string {
  if (hours === undefined || hours === null || Number.isNaN(hours)) return "7d";
  if (hours <= 0) return unlimitedLabel;
  if (hours % 24 === 0) return `${hours / 24}d`;
  return `${hours}h`;
}

// --- Formatting Helpers ---

function formatNanoTime(ns?: number): string {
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

function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "0ms";
  if (ms < 1) return `${(ms * 1000).toFixed(0)}µs`;
  if (ms < 1000) return `${ms.toFixed(ms < 10 ? 2 : 1)}ms`;
  return `${(ms / 1000).toFixed(2)}s`;
}

function isByteUnit(unit?: string): boolean {
  return unit === "By" || unit === "B" || unit === "bytes";
}

function formatMetricUnit(unit?: string): string {
  if (!unit || unit === "1") return "";
  if (unit === "By") return "bytes";
  return unit;
}

function formatMetricNumber(val: number, unit?: string): string {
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

function metricPointSeriesDescriptor(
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

function shortId(id?: string, len = 10): string {
  if (!id) return "-";
  return id.length > len ? id.slice(0, len) : id;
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

// --- Responsive SVG Metric Sparkline ---

function MetricSparklineChart({
  points,
  unit,
}: {
  points: OtlpMetricPoint[];
  unit?: string;
}) {
  const wt = useScopedT(otlpMessages);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  if (points.length === 0) {
    return (
      <div className="h-[180px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12.5px] text-faint">
        {wt("metrics.chartEmpty")}
      </div>
    );
  }

  const width = 760;
  const height = 186;
  const padL = isByteUnit(unit) ? 66 : 56;
  const padR = 16;
  const padT = 16;
  const padB = 28;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (minV === maxV) {
    const delta = minV === 0 ? 1 : Math.abs(minV) * 0.2;
    minV = Math.max(0, minV - delta);
    maxV = maxV + delta;
  }
  const rangeV = maxV - minV || 1;

  const coords = points.map((p, idx) => {
    const x =
      points.length === 1
        ? padL + innerW / 2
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

  const activePoint = hoverIdx !== null ? coords[hoverIdx] : coords[coords.length - 1];
  const midV = (minV + maxV) / 2;

  return (
    <div className="border border-line rounded-[8px] bg-surface p-3 flex flex-col gap-2">
      <div className="flex items-center justify-between gap-2 text-[11.5px] font-mono tnum text-muted">
        <span>
          {activePoint
            ? `${formatMetricNumber(activePoint.point.value, unit)} @ ${formatNanoTime(activePoint.point.time_unix_nano)}`
            : "-"}
        </span>
        <span className="text-faint">{wt("metrics.samplesCount", { count: points.length })}</span>
      </div>
      <div className="w-full overflow-hidden">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-[180px] select-none"
          role="img"
          aria-label={wt("metrics.chartAria")}
          onMouseLeave={() => setHoverIdx(null)}
        >
          <defs>
            <linearGradient id="otlp-metric-fill" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--accent)" stopOpacity="0.18" />
              <stop offset="100%" stopColor="var(--accent)" stopOpacity="0.01" />
            </linearGradient>
          </defs>

          {/* Horizontal grid lines & Y-axis labels */}
          {[
            { y: padT, label: isByteUnit(unit) ? formatBytes(Math.max(0, maxV)) : formatMetricNumber(maxV) },
            { y: padT + innerH / 2, label: isByteUnit(unit) ? formatBytes(Math.max(0, midV)) : formatMetricNumber(midV) },
            { y: padT + innerH, label: isByteUnit(unit) ? formatBytes(Math.max(0, minV)) : formatMetricNumber(minV) },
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
                x={padL - 8}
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

          {/* Area & Line */}
          {areaPath && <path d={areaPath} fill="url(#otlp-metric-fill)" />}
          {coords.length > 1 && (
            <path
              d={linePath}
              fill="none"
              stroke="var(--accent)"
              strokeWidth="2"
              strokeLinejoin="round"
              strokeLinecap="round"
            />
          )}

          {/* Data point markers */}
          {coords.map((c, idx) => {
            const isHovered = hoverIdx === idx || (hoverIdx === null && idx === coords.length - 1);
            return (
              <g key={`${c.point.time_unix_nano}-${idx}`}>
                <circle
                  cx={c.x}
                  cy={c.y}
                  r={isHovered ? 4.5 : coords.length <= 40 ? 2.5 : 0}
                  fill={isHovered ? "var(--accent)" : "var(--surface)"}
                  stroke="var(--accent)"
                  strokeWidth="1.5"
                />
                <circle
                  cx={c.x}
                  cy={c.y}
                  r={10}
                  fill="transparent"
                  className="cursor-pointer"
                  onMouseEnter={() => setHoverIdx(idx)}
                />
              </g>
            );
          })}

          {/* X-axis start / mid / end labels */}
          <text
            x={padL}
            y={height - 6}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatNanoTime(points[0].time_unix_nano)}
          </text>
          {points.length > 2 && (
            <text
              x={padL + innerW / 2}
              y={height - 6}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatNanoTime(points[Math.floor(points.length / 2)].time_unix_nano)}
            </text>
          )}
          {points.length > 1 && (
            <text
              x={width - padR}
              y={height - 6}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatNanoTime(points[points.length - 1].time_unix_nano)}
            </text>
          )}
        </svg>
      </div>
    </div>
  );
}

// --- Trace Waterfall Component ---

function TraceWaterfallView({
  trace,
  selectedSpanId,
  onSelectSpan,
  onBack,
  onCopy,
  onOpenLogs,
}: {
  trace: OtlpTraceDetail;
  selectedSpanId: string | null;
  onSelectSpan: (span: OtlpWaterfallSpan) => void;
  onBack: () => void;
  onCopy: (text: string) => void;
  onOpenLogs: (traceId: string) => void;
}) {
  const wt = useScopedT(otlpMessages);
  const totalNs = Math.max(1, trace.end_time_unix_nano - trace.start_time_unix_nano);
  const ticks = [0, 0.25, 0.5, 0.75, 1];

  return (
    <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-w-0 min-h-0">
      {/* Header strip */}
      <div className="flex items-center justify-between gap-3 px-4 py-2.5 border-b border-line bg-subtle flex-wrap shrink-0">
        <div className="flex items-center gap-2.5 min-w-0 flex-wrap">
          <Button size="sm" variant="default" onClick={onBack}>
            <ArrowLeft className="w-3.5 h-3.5" />
            <span>{wt("waterfall.back")}</span>
          </Button>
          <span className="font-semibold text-[13.5px] text-ink truncate max-w-[320px]">
            {trace.root_span}
          </span>
          <StatusPill
            state={trace.has_error ? "error" : "running"}
            label={trace.has_error ? "ERROR" : "OK"}
          />
          <button
            type="button"
            onClick={() => onCopy(trace.trace_id)}
            title={wt("waterfall.copyTraceId")}
            className="text-[11.5px] font-mono tnum px-2 py-0.5 rounded-[5px] bg-code border border-line text-muted hover:text-ink cursor-pointer"
          >
            {trace.trace_id}
          </button>
        </div>

        <div className="flex items-center gap-2 text-[11.5px] font-mono tnum text-muted">
          <span>{wt("waterfall.spansCount", { count: trace.span_count })}</span>
          <span>·</span>
          <span className="text-ink font-semibold">{formatDurationMs(trace.duration_ms)}</span>
          <Button size="xs" variant="default" onClick={() => onOpenLogs(trace.trace_id)}>
            <FileText className="w-3 h-3" />
            <span>{wt("waterfall.correlatedLogs")}</span>
          </Button>
        </div>
      </div>

      {/* Timeline column header */}
      <div className="grid grid-cols-[minmax(240px,38%)_1fr] border-b border-line bg-surface px-4 py-1.5 text-[10.5px] font-mono text-faint shrink-0">
        <div className="uppercase tracking-[0.04em]">{wt("waterfall.serviceAndOp")}</div>
        <div className="relative h-4 normal-case">
          {ticks.map((frac) => (
            <span
              key={frac}
              style={{ left: `${frac * 100}%` }}
              className={`absolute top-0 tnum ${
                frac === 1
                  ? "-translate-x-full"
                  : frac === 0
                    ? ""
                    : "-translate-x-1/2"
              }`}
            >
              {formatDurationMs(trace.duration_ms * frac)}
            </span>
          ))}
        </div>
      </div>

      {/* Waterfall rows */}
      <div className="flex-1 overflow-y-auto min-h-0 divide-y divide-line/60">
        {trace.spans.map((sp) => {
          const offsetPct = Math.max(
            0,
            Math.min(100, ((sp.start_time_unix_nano - trace.start_time_unix_nano) / totalNs) * 100),
          );
          const rawWidthPct = ((sp.end_time_unix_nano - sp.start_time_unix_nano) / totalNs) * 100;
          const widthPct = Math.max(0.8, Math.min(100 - offsetPct, rawWidthPct));
          const isErr = sp.status_code === "ERROR";
          const isSelected = selectedSpanId === sp.span_id;

          return (
            <button
              key={`${sp.span_id}-${sp.start_time_unix_nano}`}
              type="button"
              onClick={() => onSelectSpan(sp)}
              className={`w-full grid grid-cols-[minmax(240px,38%)_1fr] items-center px-4 py-2 text-left cursor-pointer border-0 transition-colors ${
                isSelected
                  ? "bg-hover shadow-[inset_3px_0_0_var(--accent)]"
                  : "bg-transparent hover:bg-hover/60"
              }`}
            >
              {/* Indented hierarchy label */}
              <div
                className="flex items-center gap-1.5 min-w-0 pr-3"
                style={{ paddingLeft: `${Math.min(sp.depth, 8) * 16}px` }}
              >
                {sp.depth > 0 && (
                  <span className="text-faint font-mono text-[11px] shrink-0">└</span>
                )}
                <span
                  className={`text-[10px] font-mono px-1.5 py-[1px] rounded-[4px] shrink-0 ${
                    sp.service === "midbox"
                      ? "bg-accent text-accent-fg font-semibold"
                      : "bg-subtle border border-line text-muted"
                  }`}
                >
                  {sp.service}
                </span>
                <span
                  className={`text-[12px] font-mono truncate ${
                    isErr ? "text-err font-semibold" : "text-ink"
                  }`}
                  title={sp.name}
                >
                  {sp.name}
                </span>
              </div>

              {/* Relative horizontal duration bar */}
              <div className="relative h-6 flex items-center">
                {ticks.slice(1, -1).map((frac) => (
                  <span
                    key={frac}
                    style={{ left: `${frac * 100}%` }}
                    className="absolute inset-y-0 w-px bg-line/60 pointer-events-none"
                  />
                ))}
                <div
                  style={{
                    left: `${offsetPct}%`,
                    width: `${widthPct}%`,
                  }}
                  className={`absolute h-[14px] rounded-[4px] transition-opacity ${
                    isErr ? "bg-err" : "bg-accent/85"
                  }`}
                />
                <span
                  style={{
                    left: offsetPct + widthPct > 82 ? `${Math.max(0, offsetPct - 1)}%` : `${Math.min(99, offsetPct + widthPct + 1)}%`,
                  }}
                  className={`absolute text-[10.5px] font-mono tnum whitespace-nowrap ${
                    offsetPct + widthPct > 82 ? "-translate-x-full text-muted" : "text-muted"
                  }`}
                >
                  {formatDurationMs(sp.duration_ms)}
                </span>
              </div>
            </button>
          );
        })}
      </div>
    </div>
  );
}

// --- Main OTLP Workbench ---

export default function OtlpWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const wt = useScopedT(otlpMessages);

  const resolveTab = (t?: string): OtlpTab => {
    if (t === "metrics") return "metrics";
    if (t === "logs") return "logs";
    if (t === "quickstart" || t === "runtime") return "quickstart";
    return "traces";
  };

  const [activeTab, setActiveTab] = useState<OtlpTab>(() => resolveTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);

  const handleTabChange = (next: string) => {
    const resolved = resolveTab(next);
    setActiveTab(resolved);
    onTabNavigate?.(resolved);
  };

  const running = service.state === "running";
  const endpoint = `http://${service.host}:${service.port}`;

  const [autoRefresh, setAutoRefresh] = useState(true);
  const [summary, setSummary] = useState<OtlpSummary | null>(null);
  const [timeWindow, setTimeWindow] = useState<TimeWindowKey>("all");

  // Traces tab state
  const [traceService, setTraceService] = useState("");
  const [traceStatus, setTraceStatus] = useState<"all" | "ok" | "error">("all");
  const [traceQuery, setTraceQuery] = useState("");
  const [traces, setTraces] = useState<OtlpTraceSummary[]>([]);
  const [tracesTotal, setTracesTotal] = useState(0);
  const [selectedTrace, setSelectedTrace] = useState<OtlpTraceDetail | null>(null);
  const [selectedSpan, setSelectedSpan] = useState<OtlpWaterfallSpan | null>(null);
  const traceReqIdRef = useRef(0);

  // Metrics tab state
  const [metricFilter, setMetricFilter] = useState("");
  const [metricService, setMetricService] = useState("");
  const [metricSeries, setMetricSeries] = useState<OtlpMetricSeries[]>([]);
  const [selectedMetricKey, setSelectedMetricKey] = useState<string | null>(null);
  const [selectedMetricPoints, setSelectedMetricPoints] = useState<OtlpMetricPoint[]>([]);
  const [selectedMetricMeta, setSelectedMetricMeta] = useState<OtlpMetricSeries | null>(null);
  const [selectedDimensionKey, setSelectedDimensionKey] = useState<string | null>(null);

  // Logs tab state
  const [logService, setLogService] = useState("");
  const [logSeverity, setLogSeverity] = useState("ALL");
  const [logTraceId, setLogTraceId] = useState("");
  const [logQuery, setLogQuery] = useState("");
  const [logs, setLogs] = useState<OtlpLogRecord[]>([]);
  const [logsTotal, setLogsTotal] = useState(0);
  const [selectedLog, setSelectedLog] = useState<OtlpLogRecord | null>(null);

  // Quick Start state
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("curl");
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingAll, setClearingAll] = useState(false);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "otlp", action, params),
    [project],
  );

  const loadSummary = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpSummary>("summary");
      setSummary(res);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadTraces = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpTracesResult>("traces", {
        service: traceService,
        status: traceStatus === "all" ? "" : traceStatus,
        q: traceQuery,
        window: timeWindow,
        limit: 150,
      });
      setTraces(res.traces || []);
      setTracesTotal(res.total || 0);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running, timeWindow, traceService, traceStatus, traceQuery]);

  const openTraceDetail = useCallback(
    async (traceId: string) => {
      if (!running || !traceId) return;
      const reqId = ++traceReqIdRef.current;
      try {
        const res = await inspect<OtlpTraceDetail>("trace", { trace_id: traceId });
        if (reqId !== traceReqIdRef.current) return;
        setSelectedTrace(res);
        setSelectedSpan(null);
      } catch (err) {
        if (reqId !== traceReqIdRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running],
  );

  const loadMetricSeries = useCallback(
    async (overrideQ?: string) => {
      if (!running) return;
      try {
        const q = overrideQ !== undefined ? overrideQ : metricFilter;
        const res = await inspect<OtlpMetricsResult>("metrics", {
          service: metricService,
          q,
          window: timeWindow,
          limit: 500,
        });
        const list = res.series || [];
        setMetricSeries(list);
        setSelectedMetricKey((prev) => {
          if (prev && list.some((s) => `${s.service}::${s.name}` === prev)) {
            return prev;
          }
          return list.length > 0 ? `${list[0].service}::${list[0].name}` : null;
        });
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, metricFilter, metricService, onToast, running, timeWindow],
  );

  const loadMetricPoints = useCallback(
    async (key: string | null) => {
      if (!running || !key) {
        setSelectedMetricPoints([]);
        setSelectedMetricMeta(null);
        return;
      }
      const sep = key.indexOf("::");
      const svc = sep >= 0 ? key.slice(0, sep) : "";
      const name = sep >= 0 ? key.slice(sep + 2) : key;
      try {
        const res = await inspect<OtlpMetricsResult>("metrics", {
          name,
          service: svc,
          window: timeWindow,
          limit: 1000,
        });
        setSelectedMetricPoints(res.points || []);
        setSelectedMetricMeta(res.metric ?? null);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running, timeWindow],
  );

  const loadLogs = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpLogsResult>("logs", {
        service: logService,
        severity: logSeverity === "ALL" ? "" : logSeverity,
        trace_id: logTraceId,
        q: logQuery,
        window: timeWindow,
        limit: 250,
      });
      setLogs(res.logs || []);
      setLogsTotal(res.total || 0);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, logQuery, logService, logSeverity, logTraceId, onToast, running, timeWindow]);

  const refreshActiveView = useCallback(async () => {
    if (!running) return;
    await loadSummary();
    if (activeTab === "traces") {
      await loadTraces();
    } else if (activeTab === "metrics") {
      await loadMetricSeries();
      if (selectedMetricKey) {
        await loadMetricPoints(selectedMetricKey);
      }
    } else if (activeTab === "logs") {
      await loadLogs();
    }
  }, [
    activeTab,
    loadLogs,
    loadMetricPoints,
    loadMetricSeries,
    loadSummary,
    loadTraces,
    running,
    selectedMetricKey,
  ]);

  // Initial & tab-change load
  useEffect(() => {
    if (!running) {
      setSummary(null);
      setTraces([]);
      setSelectedTrace(null);
      setSelectedSpan(null);
      setMetricSeries([]);
      setSelectedMetricPoints([]);
      setLogs([]);
      return;
    }
    void loadSummary();
  }, [project, running, loadSummary]);

  useEffect(() => {
    if (!running) return;
    if (activeTab === "traces") {
      void loadTraces();
    } else if (activeTab === "metrics") {
      void loadMetricSeries();
    } else if (activeTab === "logs") {
      void loadLogs();
    }
  }, [activeTab, running, loadTraces, loadMetricSeries, loadLogs]);

  useEffect(() => {
    if (activeTab === "metrics" && running) {
      void loadMetricPoints(selectedMetricKey);
    }
  }, [activeTab, running, selectedMetricKey, loadMetricPoints]);

  // Press Esc to exit Trace Waterfall back to Traces list (when no modal/drawer is open)
  useEffect(() => {
    if (activeTab !== "traces" || !selectedTrace || selectedSpan !== null) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return;
      if (document.querySelector('[role="dialog"]')) return;
      e.preventDefault();
      setSelectedTrace(null);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [activeTab, selectedTrace, selectedSpan]);

  // Group multi-dimensional metric points (e.g. midbox.service.* by midbox.service) into clean series
  const metricDimensionGroups = useMemo(() => {
    if (selectedMetricPoints.length === 0) return [];
    const projects = new Set<string>();
    for (const p of selectedMetricPoints) {
      const pr = p.attributes?.["midbox.project"];
      if (pr) projects.add(String(pr));
    }
    const multiProject = projects.size > 1;
    const defaultLabel = wt("metrics.defaultSeries");
    const map = new Map<string, { key: string; label: string; points: OtlpMetricPoint[] }>();
    for (const p of selectedMetricPoints) {
      const desc = metricPointSeriesDescriptor(p, multiProject, defaultLabel);
      const existing = map.get(desc.key);
      if (existing) {
        existing.points.push(p);
      } else {
        map.set(desc.key, { key: desc.key, label: desc.label, points: [p] });
      }
    }
    return Array.from(map.values()).sort((a, b) => a.label.localeCompare(b.label));
  }, [selectedMetricPoints, wt]);

  useEffect(() => {
    if (metricDimensionGroups.length === 0) {
      setSelectedDimensionKey(null);
      return;
    }
    setSelectedDimensionKey((prev) =>
      prev && metricDimensionGroups.some((g) => g.key === prev)
        ? prev
        : metricDimensionGroups[0].key,
    );
  }, [metricDimensionGroups]);

  const activeMetricPoints = useMemo(() => {
    if (metricDimensionGroups.length <= 1) return selectedMetricPoints;
    const chosen =
      metricDimensionGroups.find((g) => g.key === selectedDimensionKey) ??
      metricDimensionGroups[0];
    return chosen ? chosen.points : selectedMetricPoints;
  }, [metricDimensionGroups, selectedDimensionKey, selectedMetricPoints]);

  const activeMetricStats = useMemo(() => {
    if (activeMetricPoints.length === 0) return null;
    let min = activeMetricPoints[0].value;
    let max = activeMetricPoints[0].value;
    let sum = 0;
    let latest = activeMetricPoints[0];
    for (const p of activeMetricPoints) {
      if (p.time_unix_nano >= latest.time_unix_nano) latest = p;
      if (p.value < min) min = p.value;
      if (p.value > max) max = p.value;
      sum += p.value;
    }
    return {
      latest: latest.value,
      min,
      max,
      avg: sum / activeMetricPoints.length,
    };
  }, [activeMetricPoints]);

  // Periodic live refresh (safe because /services/otlp/inspect is excluded from HTTP span middleware)
  useEffect(() => {
    if (!running || !autoRefresh) return;
    const timer = window.setInterval(() => {
      void refreshActiveView();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [running, autoRefresh, refreshActiveView]);

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<OtlpSeedResult>("seed_demo");
      onToast(
        wt("toast.demoSeeded", {
          spans: res.spans_seeded,
          metrics: res.metrics_seeded,
          logs: res.logs_seeded,
        }),
      );
      await refreshActiveView();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleClear = async (signal: "all" | "traces" | "metrics" | "logs" = "all") => {
    setClearingAll(true);
    try {
      await inspect("clear", { signal });
      setConfirmClearOpen(false);
      if (signal === "all" || signal === "traces") {
        setSelectedTrace(null);
        setSelectedSpan(null);
      }
      if (signal === "all" || signal === "logs") {
        setSelectedLog(null);
      }
      const clearedKey =
        signal === "traces"
          ? "toast.clearedTraces"
          : signal === "metrics"
            ? "toast.clearedMetrics"
            : signal === "logs"
              ? "toast.clearedLogs"
              : "toast.clearedAll";
      onToast(wt(clearedKey));
      await refreshActiveView();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setClearingAll(false);
    }
  };

  const jumpToTrace = useCallback(
    (traceId: string) => {
      if (!traceId) return;
      setSelectedLog(null);
      setActiveTab("traces");
      onTabNavigate?.("traces");
      void openTraceDetail(traceId);
    },
    [onTabNavigate, openTraceDetail],
  );

  const jumpToTraceLogs = useCallback(
    (traceId: string) => {
      setLogTraceId(traceId);
      setLogService("");
      setLogSeverity("ALL");
      setActiveTab("logs");
      onTabNavigate?.("logs");
    },
    [onTabNavigate],
  );

  const discoveredServices = useMemo(() => summary?.services ?? [], [summary]);

  // --- Columns ---

  const traceColumns = useMemo<TableColumn<OtlpTraceSummary>[]>(
    () => [
      {
        key: "service",
        header: wt("col.service"),
        width: "150px",
        render: (row) => (
          <div className="flex items-center gap-1.5 flex-wrap">
            <span
              className={`text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] ${
                row.service === "midbox"
                  ? "bg-accent text-accent-fg font-semibold"
                  : "bg-subtle border border-line text-ink"
              }`}
            >
              {row.service}
            </span>
            {row.services.length > 1 && (
              <span className="text-[10.5px] text-faint">+{row.services.length - 1}</span>
            )}
          </div>
        ),
      },
      {
        key: "root_span",
        header: wt("col.rootOperation"),
        render: (row) => (
          <div className="min-w-0">
            <div className="font-semibold text-ink truncate max-w-[380px]" title={row.root_span}>
              {row.root_span}
            </div>
            <div className="text-[11px] text-faint font-mono">{shortId(row.trace_id, 16)}</div>
          </div>
        ),
      },
      {
        key: "status",
        header: wt("col.status"),
        width: "92px",
        render: (row) => (
          <span
            className={`inline-flex items-center gap-1 text-[11px] font-medium px-2 py-0.5 rounded-full ${
              row.has_error ? "bg-err-soft text-err" : "bg-ok-soft text-ok"
            }`}
          >
            {row.has_error ? (
              <AlertCircle className="w-3 h-3" />
            ) : (
              <CheckCircle2 className="w-3 h-3" />
            )}
            {row.status}
          </span>
        ),
      },
      {
        key: "spans",
        header: wt("col.spans"),
        width: "80px",
        align: "right",
        render: (row) => (
          <span className="text-muted">
            {row.span_count}
            {row.error_count > 0 && (
              <span className="text-err">{wt("traces.errInline", { count: row.error_count })}</span>
            )}
          </span>
        ),
      },
      {
        key: "duration",
        header: wt("col.duration"),
        width: "104px",
        align: "right",
        render: (row) => <span className="font-semibold text-ink">{formatDurationMs(row.duration_ms)}</span>,
      },
      {
        key: "time",
        header: wt("col.timestamp"),
        width: "116px",
        align: "right",
        render: (row) => <span className="text-faint">{formatNanoTime(row.start_time_unix_nano)}</span>,
      },
    ],
    [wt],
  );

  const metricBrowserItems = useMemo<BrowserItem[]>(
    () =>
      metricSeries.map((s) => ({
        id: `${s.service}::${s.name}`,
        label: s.name,
        sublabel:
          (s.series_count ?? 1) > 1
            ? wt("metrics.itemSeriesSub", { service: s.service, count: s.series_count })
            : wt("metrics.itemLatestSub", {
                service: s.service,
                value: formatMetricNumber(s.latest_value, s.unit),
              }),
        badge: s.self_monitor ? "midbox" : s.type,
        badgeClass: s.self_monitor
          ? "bg-accent text-accent-fg"
          : s.type === "histogram"
            ? "badge-hash"
            : s.type === "sum"
              ? "badge-string"
              : "badge-zset",
      })),
    [metricSeries, wt],
  );

  const metricPointColumns = useMemo<TableColumn<OtlpMetricPoint>[]>(
    () => [
      {
        key: "time",
        header: wt("col.timestamp"),
        width: "130px",
        render: (row) => <span className="text-muted">{formatNanoTime(row.time_unix_nano)}</span>,
      },
      {
        key: "value",
        header: t("common.value"),
        width: "130px",
        align: "right",
        render: (row) => (
          <span className="font-semibold text-ink">
            {formatMetricNumber(row.value, row.unit)}
          </span>
        ),
      },
      {
        key: "detail",
        header: wt("col.distribution"),
        width: "150px",
        render: (row) =>
          row.type === "histogram" ? (
            <span className="text-muted">
              n={row.count ?? 0}, sum={formatMetricNumber(row.sum ?? 0)}
            </span>
          ) : (
            <span className="text-faint">{row.type}</span>
          ),
      },
      {
        key: "attrs",
        header: wt("col.attributes"),
        render: (row) => {
          const pairs = mapToKeyValueRows(row.attributes);
          if (pairs.length === 0) return <span className="text-faint">-</span>;
          return (
            <div className="flex items-center gap-1.5 flex-wrap">
              {pairs.map((p) => (
                <span
                  key={p.key}
                  className="text-[11px] px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line text-muted"
                >
                  {p.key}={p.value}
                </span>
              ))}
            </div>
          );
        },
      },
    ],
    [t, wt],
  );

  const logColumns = useMemo<TableColumn<OtlpLogRecord>[]>(
    () => [
      {
        key: "time",
        header: wt("col.timestamp"),
        width: "112px",
        render: (row) => <span className="text-faint">{formatNanoTime(row.time_unix_nano)}</span>,
      },
      {
        key: "severity",
        header: wt("col.severity"),
        width: "84px",
        render: (row) => (
          <span
            className={`text-[10.5px] font-semibold px-2 py-0.5 rounded-[5px] uppercase ${severityBadgeClass(row.severity_text)}`}
          >
            {row.severity_text}
          </span>
        ),
      },
      {
        key: "service",
        header: wt("col.service"),
        width: "136px",
        render: (row) => (
          <span
            className={`text-[11px] px-1.5 py-0.5 rounded-[5px] ${
              row.service === "midbox"
                ? "bg-accent text-accent-fg font-semibold"
                : "bg-subtle border border-line text-ink"
            }`}
          >
            {row.service}
          </span>
        ),
      },
      {
        key: "body",
        header: wt("col.message"),
        render: (row) => (
          <span className="block max-w-[480px] truncate text-ink" title={row.body}>
            {row.body || "-"}
          </span>
        ),
      },
      {
        key: "trace",
        header: wt("col.traceId"),
        width: "126px",
        align: "right",
        render: (row) =>
          row.trace_id ? (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                jumpToTrace(row.trace_id!);
              }}
              title={wt("logs.openTraceTitle", { id: row.trace_id })}
              className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-code border border-line text-[11px] font-mono text-ink hover:border-line-strong hover:bg-hover cursor-pointer"
            >
              <GitBranch className="w-3 h-3 text-muted" />
              <span>{shortId(row.trace_id, 10)}</span>
            </button>
          ) : (
            <span className="text-faint">-</span>
          ),
      },
    ],
    [jumpToTrace, wt],
  );

  // --- Quick Start Snippets ---

  const snippets = useMemo<Record<SnippetLang, string>>(() => {
    const nowNs = `${Date.now()}000000`;
    const endNs = `${Date.now() + 25}000000`;
    return {
      curl: `curl -X POST ${endpoint}/v1/traces \\
  -H "Content-Type: application/json" \\
  -d '{
    "resourceSpans": [{
      "resource": {
        "attributes": [{"key": "service.name", "value": {"stringValue": "demo-app"}}]
      },
      "scopeSpans": [{
        "spans": [{
          "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
          "spanId": "00f067aa0ba902b7",
          "name": "GET /api/hello",
          "kind": 2,
          "startTimeUnixNano": "${nowNs}",
          "endTimeUnixNano": "${endNs}",
          "status": {"code": 1}
        }]
      }]
    }]
  }'`,
      go: `package main

import (
\t"context"
\t"go.opentelemetry.io/otel"
\t"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
\t"go.opentelemetry.io/otel/sdk/resource"
\tsdktrace "go.opentelemetry.io/otel/sdk/trace"
\tsemconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

func initTracer(ctx context.Context) (*sdktrace.TracerProvider, error) {
\texp, err := otlptracehttp.New(ctx,
\t\totlptracehttp.WithEndpoint("${service.host}:${service.port}"),
\t\totlptracehttp.WithInsecure(),
\t)
\tif err != nil {
\t\treturn nil, err
\t}
\ttp := sdktrace.NewTracerProvider(
\t\tsdktrace.WithBatcher(exp),
\t\tsdktrace.WithResource(resource.NewWithAttributes(
\t\t\tsemconv.SchemaURL,
\t\t\tsemconv.ServiceName("my-go-service"),
\t\t)),
\t)
\totel.SetTracerProvider(tp)
\treturn tp, nil
}`,
      python: `from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

provider = TracerProvider(resource=Resource.create({"service.name": "my-python-api"}))
exporter = OTLPSpanExporter(endpoint="${endpoint}/v1/traces")
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

tracer = trace.get_tracer("app")
with tracer.start_as_current_span("process-order") as span:
    span.set_attribute("order.id", "ord_1001")`,
      node: `import { NodeSDK } from "@opentelemetry/sdk-node";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { OTLPMetricExporter } from "@opentelemetry/exporter-metrics-otlp-http";
import { PeriodicExportingMetricReader } from "@opentelemetry/sdk-metrics";

const sdk = new NodeSDK({
  serviceName: "my-node-service",
  traceExporter: new OTLPTraceExporter({ url: "${endpoint}/v1/traces" }),
  metricReader: new PeriodicExportingMetricReader({
    exporter: new OTLPMetricExporter({ url: "${endpoint}/v1/metrics" }),
  }),
});

sdk.start();`,
    };
  }, [endpoint, service.host, service.port]);

  const tabs = useMemo(
    () => [
      { id: "traces", label: wt("tab.traces"), badge: summary?.traces ?? 0 },
      { id: "metrics", label: wt("tab.metrics"), badge: summary?.metric_series ?? 0 },
      { id: "logs", label: wt("tab.logs"), badge: summary?.logs ?? 0 },
      { id: "quickstart", label: t("common.quickStart") },
    ],
    [summary, t, wt],
  );

  const reversedMetricPoints = useMemo(
    () => [...activeMetricPoints].reverse(),
    [activeMetricPoints],
  );

  return (
    <WorkbenchShell
      service={service}
      tabs={tabs}
      activeTab={activeTab}
      onTabChange={handleTabChange}
      onCopy={onCopy}
      onConfigure={onConfigure}
      onServiceAction={onServiceAction}
      actions={
        running ? (
          <>
            <IconButton
              subtle
              active={autoRefresh}
              onClick={() => setAutoRefresh((v) => !v)}
              title={autoRefresh ? wt("action.pauseRefresh") : wt("action.resumeRefresh")}
              aria-label={
                autoRefresh ? wt("action.pauseRefreshAria") : wt("action.resumeRefreshAria")
              }
            >
              {autoRefresh ? <Pause className="w-3.5 h-3.5" /> : <Play className="w-3.5 h-3.5" />}
            </IconButton>
            <IconButton
              subtle
              onClick={() => void refreshActiveView()}
              title={wt("action.refreshTelemetry")}
              aria-label={wt("action.refreshTelemetry")}
            >
              <RefreshCw className="w-3.5 h-3.5" />
            </IconButton>
            <Button size="sm" variant="default" onClick={() => void handleSeedDemo()}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
            <IconButton
              subtle
              onClick={() => setConfirmClearOpen(true)}
              title={wt("action.clearAllTitle")}
              aria-label={wt("action.clearAllAria")}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
          </>
        ) : undefined
      }
    >
      {/* Compact Telemetry KPI Strip */}
      {summary && (
        <div className="grid grid-cols-2 sm:grid-cols-5 gap-2.5 shrink-0">
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.tracesSpans")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.traces.toLocaleString()}
              <span className="text-[11.5px] text-muted font-normal">
                {" "}
                / {summary.spans.toLocaleString()}
              </span>
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.errorSpans")}
            </span>
            <span
              className={`text-[15px] font-mono font-semibold tnum mt-0.5 ${
                summary.error_spans > 0 ? "text-err" : "text-ink"
              }`}
            >
              {summary.error_spans.toLocaleString()}
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.metrics")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.metric_series.toLocaleString()}
              <span className="text-[11.5px] text-muted font-normal">
                {" "}
                {wt("kpi.pointsSuffix", { count: summary.metrics.toLocaleString() })}
              </span>
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.logs")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.logs.toLocaleString()}
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.selfMonitor")}
            </span>
            <div className="flex items-center gap-1.5 mt-1">
              <span
                className={`w-2 h-2 rounded-full ${
                  summary.self_monitor ? "bg-ok-dot" : "bg-line-strong"
                }`}
              />
              <span className="text-[12.5px] font-mono font-medium text-ink">
                {summary.self_monitor
                  ? wt("kpi.selfMonitorActive", { sec: summary.scrape_interval_sec })
                  : t("common.off")}
              </span>
            </div>
          </div>
        </div>
      )}

      {/* TAB 1: TRACES */}
      {activeTab === "traces" && (
        <>
          {selectedTrace ? (
            <TraceWaterfallView
              trace={selectedTrace}
              selectedSpanId={selectedSpan?.span_id ?? null}
              onSelectSpan={(sp) => setSelectedSpan(sp)}
              onBack={() => {
                setSelectedTrace(null);
                setSelectedSpan(null);
              }}
              onCopy={onCopy}
              onOpenLogs={jumpToTraceLogs}
            />
          ) : (
            <ResourceTable
              title={wt("tab.traces")}
              filter={traceQuery}
              filterPlaceholder={wt("traces.searchPlaceholder")}
              onFilterChange={setTraceQuery}
              summary={wt("traces.countSummary", { count: tracesTotal.toLocaleString() })}
              actions={
                <div className="flex items-center gap-1.5 flex-wrap">
                  <select
                    aria-label={wt("traces.filterServiceAria")}
                    value={traceService}
                    onChange={(e) => setTraceService(e.target.value)}
                    className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                  >
                    <option value="">{wt("filter.allServices")}</option>
                    {discoveredServices.map((svc) => (
                      <option key={svc} value={svc}>
                        {svc === "midbox" ? wt("filter.midboxSelf") : svc}
                      </option>
                    ))}
                  </select>
                  <select
                    aria-label={wt("traces.filterStatusAria")}
                    value={traceStatus}
                    onChange={(e) => setTraceStatus(e.target.value as "all" | "ok" | "error")}
                    className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                  >
                    <option value="all">{wt("traces.statusAll")}</option>
                    <option value="ok">{wt("traces.statusOk")}</option>
                    <option value="error">{wt("traces.statusError")}</option>
                  </select>
                  <select
                    aria-label={wt("traces.filterWindowAria")}
                    value={timeWindow}
                    onChange={(e) => setTimeWindow(e.target.value as TimeWindowKey)}
                    className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                  >
                    {TIME_WINDOW_OPTIONS.map((opt) => (
                      <option key={opt.id} value={opt.id}>
                        {opt.id === "all" ? wt("filter.allTime") : opt.label}
                      </option>
                    ))}
                  </select>
                </div>
              }
              columns={traceColumns}
              rows={traces}
              rowKey={(r) => r.trace_id}
              onRowClick={(row) => void openTraceDetail(row.trace_id)}
              emptyText={wt("traces.empty")}
            />
          )}

          {/* Span Detail SlideDrawer */}
          <SlideDrawer
            open={selectedSpan !== null}
            title={selectedSpan?.name ?? wt("span.detailTitle")}
            subtitle={
              selectedSpan
                ? `${selectedSpan.service} · span ${selectedSpan.span_id} · ${formatDurationMs(selectedSpan.duration_ms)}`
                : undefined
            }
            size="lg"
            onClose={() => setSelectedSpan(null)}
            headerActions={
              selectedSpan ? (
                <Button
                  size="xs"
                  variant="default"
                  onClick={() => jumpToTraceLogs(selectedSpan.trace_id)}
                >
                  <FileText className="w-3 h-3" />
                  <span>{wt("tab.logs")}</span>
                </Button>
              ) : undefined
            }
          >
            {selectedSpan && (
              <div className="flex flex-col gap-4">
                <KeyValueTable
                  keyHeader={wt("span.metadata")}
                  valueHeader={t("common.value")}
                  rows={[
                    { key: "service.name", value: selectedSpan.service },
                    { key: "trace_id", value: selectedSpan.trace_id },
                    { key: "span_id", value: selectedSpan.span_id },
                    { key: "parent_span_id", value: selectedSpan.parent_span_id || wt("span.root") },
                    { key: "kind", value: selectedSpan.kind || "UNSPECIFIED" },
                    {
                      key: "status",
                      value: selectedSpan.status_message
                        ? `${selectedSpan.status_code}: ${selectedSpan.status_message}`
                        : selectedSpan.status_code,
                    },
                    { key: "duration", value: formatDurationMs(selectedSpan.duration_ms) },
                    { key: "start_time", value: formatNanoTime(selectedSpan.start_time_unix_nano) },
                    { key: "end_time", value: formatNanoTime(selectedSpan.end_time_unix_nano) },
                  ]}
                />

                {mapToKeyValueRows(selectedSpan.attributes).length > 0 && (
                  <div className="flex flex-col gap-1.5">
                    <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                      {wt("span.attributes")}
                    </div>
                    <KeyValueTable
                      keyHeader={t("common.attribute")}
                      valueHeader={t("common.value")}
                      rows={mapToKeyValueRows(selectedSpan.attributes)}
                    />
                  </div>
                )}

                {selectedSpan.events && selectedSpan.events.length > 0 && (
                  <div className="flex flex-col gap-2">
                    <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                      {wt("span.eventsCount", { count: selectedSpan.events.length })}
                    </div>
                    {selectedSpan.events.map((ev, idx) => (
                      <div
                        key={`${ev.name}-${idx}`}
                        className="border border-line rounded-[8px] p-3 bg-subtle flex flex-col gap-2"
                      >
                        <div className="flex items-center justify-between gap-2 font-mono text-[12px]">
                          <span className="font-semibold text-ink">{ev.name}</span>
                          <span className="text-faint">{formatNanoTime(ev.time_unix_nano)}</span>
                        </div>
                        {mapToKeyValueRows(ev.attributes).length > 0 && (
                          <KeyValueTable
                            keyHeader={t("common.attribute")}
                            valueHeader={t("common.value")}
                            rows={mapToKeyValueRows(ev.attributes)}
                          />
                        )}
                      </div>
                    ))}
                  </div>
                )}

                {mapToKeyValueRows(selectedSpan.resource_attributes).length > 0 && (
                  <div className="flex flex-col gap-1.5">
                    <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                      {wt("span.resourceAttributes")}
                    </div>
                    <KeyValueTable
                      keyHeader={wt("span.resource")}
                      valueHeader={t("common.value")}
                      rows={mapToKeyValueRows(selectedSpan.resource_attributes)}
                    />
                  </div>
                )}

                <JsonCodeBlock
                  label={wt("span.rawJson")}
                  value={selectedSpan}
                  onCopy={onCopy}
                  maxHeight="max-h-[260px]"
                />
              </div>
            )}
          </SlideDrawer>
        </>
      )}

      {/* TAB 2: METRICS */}
      {activeTab === "metrics" && (
        <SplitBrowser
          filter={metricFilter}
          filterPlaceholder={wt("metrics.filterPlaceholder")}
          filterResetValue=""
          liveFilter
          onFilterChange={setMetricFilter}
          onFilterSubmit={(override) => void loadMetricSeries(override)}
          countLabel={wt("metrics.seriesCount", { count: metricSeries.length })}
          toolbarExtra={
            <div className="flex items-center gap-1 shrink-0">
              <select
                aria-label={wt("metrics.filterServiceAria")}
                value={metricService}
                onChange={(e) => setMetricService(e.target.value)}
                className="field-input h-7 !py-0 !px-1.5 text-[11.5px] font-mono max-w-[82px]"
              >
                <option value="">{t("common.all")}</option>
                {discoveredServices.map((svc) => (
                  <option key={svc} value={svc}>
                    {svc}
                  </option>
                ))}
              </select>
              <select
                aria-label={wt("metrics.filterWindowAria")}
                value={timeWindow}
                onChange={(e) => setTimeWindow(e.target.value as TimeWindowKey)}
                className="field-input h-7 !py-0 !px-1.5 text-[11.5px] font-mono max-w-[66px]"
              >
                {TIME_WINDOW_OPTIONS.map((opt) => (
                  <option key={opt.id} value={opt.id}>
                    {opt.id === "all" ? t("common.all") : opt.label}
                  </option>
                ))}
              </select>
            </div>
          }
          items={metricBrowserItems}
          selectedId={selectedMetricKey}
          emptyText={wt("metrics.empty")}
          onSelect={(id) => setSelectedMetricKey(id)}
          detailHeader={
            selectedMetricMeta ? (
              <div className="flex items-center justify-between gap-2 w-full min-w-0 flex-wrap">
                <div className="flex items-center gap-2 min-w-0">
                  <Activity className="w-3.5 h-3.5 text-muted shrink-0" />
                  <span className="font-mono font-semibold text-[13px] text-ink truncate">
                    {selectedMetricMeta.name}
                  </span>
                  {selectedMetricMeta.self_monitor && (
                    <span className="text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] bg-accent text-accent-fg font-semibold shrink-0">
                      {wt("metrics.selfMonitorBadge")}
                    </span>
                  )}
                </div>
                <div className="flex items-center gap-2 text-[11.5px] font-mono tnum text-muted">
                  <span>{selectedMetricMeta.service}</span>
                  <span>·</span>
                  <span className="uppercase">{selectedMetricMeta.type}</span>
                  {formatMetricUnit(selectedMetricMeta.unit) && (
                    <>
                      <span>·</span>
                      <span>
                        {wt("metrics.unitLabel", { unit: formatMetricUnit(selectedMetricMeta.unit) })}
                      </span>
                    </>
                  )}
                </div>
              </div>
            ) : (
              <span className="text-[12.5px] text-muted">{wt("metrics.selectSeries")}</span>
            )
          }
          detailBody={
            selectedMetricMeta ? (
              <div className="flex flex-col gap-4">
                {selectedMetricMeta.description && (
                  <p className="m-0 text-[12.5px] text-muted">{selectedMetricMeta.description}</p>
                )}

                {metricDimensionGroups.length > 1 && (
                  <div className="flex items-center gap-1.5 flex-wrap">
                    <span className="text-[11px] font-mono uppercase tracking-[0.04em] text-faint mr-1">
                      {wt("metrics.seriesDimension")}
                    </span>
                    {metricDimensionGroups.map((g) => {
                      const active = g.key === selectedDimensionKey;
                      const lastPt = g.points[g.points.length - 1];
                      return (
                        <button
                          key={g.key}
                          type="button"
                          onClick={() => setSelectedDimensionKey(g.key)}
                          className={`inline-flex items-center gap-1.5 h-6 px-2.5 rounded-[6px] text-[11.5px] font-mono tnum border cursor-pointer transition-colors ${
                            active
                              ? "bg-accent text-accent-fg border-accent font-semibold"
                              : "bg-subtle text-muted border-line hover:text-ink hover:border-line-strong"
                          }`}
                        >
                          <span>{g.label}</span>
                          {lastPt && (
                            <span className={active ? "opacity-80" : "text-faint"}>
                              {formatMetricNumber(lastPt.value, selectedMetricMeta.unit)}
                            </span>
                          )}
                        </button>
                      );
                    })}
                  </div>
                )}

                <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5">
                  <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                    <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                      {wt("metrics.statLatest")}
                    </div>
                    <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                      {formatMetricNumber(
                        activeMetricStats?.latest ?? selectedMetricMeta.latest_value,
                        selectedMetricMeta.unit,
                      )}
                    </div>
                  </div>
                  <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                    <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                      {wt("metrics.statMin")}
                    </div>
                    <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                      {formatMetricNumber(
                        activeMetricStats?.min ?? selectedMetricMeta.min_value,
                        selectedMetricMeta.unit,
                      )}
                    </div>
                  </div>
                  <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                    <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                      {wt("metrics.statAvg")}
                    </div>
                    <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                      {formatMetricNumber(
                        activeMetricStats?.avg ?? selectedMetricMeta.avg_value,
                        selectedMetricMeta.unit,
                      )}
                    </div>
                  </div>
                  <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                    <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                      {wt("metrics.statMax")}
                    </div>
                    <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                      {formatMetricNumber(
                        activeMetricStats?.max ?? selectedMetricMeta.max_value,
                        selectedMetricMeta.unit,
                      )}
                    </div>
                  </div>
                </div>

                <MetricSparklineChart
                  points={activeMetricPoints}
                  unit={selectedMetricMeta.unit}
                />

                <div className="flex flex-col gap-1.5">
                  <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                    {wt("metrics.latestDataPoints")}
                  </div>
                  <StructuredTable
                    columns={metricPointColumns}
                    rows={reversedMetricPoints.slice(0, 80)}
                    rowKey={(r, i) => `${r.time_unix_nano}-${i}`}
                    emptyText={wt("metrics.noSamples")}
                  />
                </div>
              </div>
            ) : (
              <EmptyState
                icon={<Activity className="w-4 h-4" />}
                title={wt("metrics.emptyTitle")}
                description={wt("metrics.emptyDesc")}
              />
            )
          }
        />
      )}

      {/* TAB 3: LOGS */}
      {activeTab === "logs" && (
        <>
          <ResourceTable
            title={wt("tab.logs")}
            filter={logQuery}
            filterPlaceholder={wt("logs.searchPlaceholder")}
            onFilterChange={setLogQuery}
            summary={wt("logs.countSummary", { count: logsTotal.toLocaleString() })}
            actions={
              <div className="flex items-center gap-1.5 flex-wrap">
                {logTraceId && (
                  <button
                    type="button"
                    onClick={() => setLogTraceId("")}
                    title={t("common.clearFilter")}
                    aria-label={t("common.clearFilter")}
                    className="inline-flex items-center gap-1 h-7 px-2 rounded-[6px] bg-code border border-line text-[11.5px] font-mono text-ink cursor-pointer hover:border-line-strong"
                  >
                    <span>trace:{shortId(logTraceId, 10)}</span>
                    <X className="w-3 h-3 text-muted" />
                  </button>
                )}
                <select
                  aria-label={wt("logs.filterServiceAria")}
                  value={logService}
                  onChange={(e) => setLogService(e.target.value)}
                  className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                >
                  <option value="">{wt("filter.allServices")}</option>
                  {discoveredServices.map((svc) => (
                    <option key={svc} value={svc}>
                      {svc === "midbox" ? wt("filter.midboxSelf") : svc}
                    </option>
                  ))}
                </select>
                <select
                  aria-label={wt("logs.filterSeverityAria")}
                  value={logSeverity}
                  onChange={(e) => setLogSeverity(e.target.value)}
                  className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                >
                  <option value="ALL">{wt("logs.allLevels")}</option>
                  <option value="DEBUG">DEBUG</option>
                  <option value="INFO">INFO</option>
                  <option value="WARN">WARN</option>
                  <option value="ERROR">ERROR</option>
                  <option value="FATAL">FATAL</option>
                </select>
                <select
                  aria-label={wt("logs.filterWindowAria")}
                  value={timeWindow}
                  onChange={(e) => setTimeWindow(e.target.value as TimeWindowKey)}
                  className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
                >
                  {TIME_WINDOW_OPTIONS.map((opt) => (
                    <option key={opt.id} value={opt.id}>
                      {opt.id === "all" ? wt("filter.allTime") : opt.label}
                    </option>
                  ))}
                </select>
              </div>
            }
            columns={logColumns}
            rows={logs}
            rowKey={(r, idx) => `${r.time_unix_nano}-${r.span_id ?? ""}-${idx}`}
            onRowClick={(row) => setSelectedLog(row)}
            emptyText={wt("logs.empty")}
          />

          <SlideDrawer
            open={selectedLog !== null}
            title={
              selectedLog ? `${selectedLog.severity_text} · ${selectedLog.service}` : wt("logs.detailTitle")
            }
            subtitle={selectedLog ? formatNanoTime(selectedLog.time_unix_nano) : undefined}
            size="md"
            onClose={() => setSelectedLog(null)}
            headerActions={
              selectedLog?.trace_id ? (
                <Button
                  size="xs"
                  variant="primary"
                  onClick={() => jumpToTrace(selectedLog.trace_id!)}
                >
                  <GitBranch className="w-3 h-3" />
                  <span>{wt("logs.openTrace")}</span>
                </Button>
              ) : undefined
            }
          >
            {selectedLog && (
              <div className="flex flex-col gap-4">
                <div className="bg-code border border-line rounded-[8px] p-3 font-mono text-[12.5px] leading-relaxed whitespace-pre-wrap break-words text-ink">
                  {selectedLog.body}
                </div>

                <KeyValueTable
                  keyHeader={t("common.field")}
                  valueHeader={t("common.value")}
                  rows={[
                    { key: "service", value: selectedLog.service },
                    {
                      key: "severity",
                      value: `${selectedLog.severity_text} (${selectedLog.severity_number})`,
                    },
                    { key: "timestamp", value: formatNanoTime(selectedLog.time_unix_nano) },
                    { key: "trace_id", value: selectedLog.trace_id || "-" },
                    { key: "span_id", value: selectedLog.span_id || "-" },
                  ]}
                />

                {mapToKeyValueRows(selectedLog.attributes).length > 0 && (
                  <div className="flex flex-col gap-1.5">
                    <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                      {wt("col.attributes")}
                    </div>
                    <KeyValueTable
                      keyHeader={t("common.attribute")}
                      valueHeader={t("common.value")}
                      rows={mapToKeyValueRows(selectedLog.attributes)}
                    />
                  </div>
                )}

                <JsonCodeBlock
                  label={wt("logs.rawJson")}
                  value={selectedLog}
                  onCopy={onCopy}
                  maxHeight="max-h-[240px]"
                />
              </div>
            )}
          </SlideDrawer>
        </>
      )}

      {/* TAB 4: QUICK START */}
      {activeTab === "quickstart" && (
        <div className="flex-1 overflow-y-auto min-h-0 flex flex-col gap-3.5 pr-0.5">
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
            {/* Self-Monitoring Card */}
            <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
              <div className="flex items-start justify-between gap-3">
                <div className="flex items-center gap-2">
                  <Layers className="w-4 h-4 text-ink" />
                  <h2 className="m-0 text-[14px] font-semibold text-ink">
                    {wt("quickstart.selfMonTitle")}
                  </h2>
                </div>
                <StatusPill
                  state={summary?.self_monitor ? "running" : "stopped"}
                  label={
                    summary?.self_monitor
                      ? wt("quickstart.statusActive")
                      : wt("quickstart.statusDisabled")
                  }
                />
              </div>
              <p className="m-0 text-[12.5px] text-muted leading-relaxed">
                {wt("quickstart.selfMonDescPrefix")}
                <code className="font-mono text-ink bg-code px-1 py-0.5 rounded-[4px]">
                  service.name=midbox
                </code>
                {wt("quickstart.selfMonDescSuffix")}
              </p>
              <div className="flex items-center gap-3 text-[12px] font-mono tnum text-muted flex-wrap">
                <span className="inline-flex items-center gap-1">
                  <Clock className="w-3.5 h-3.5" />
                  {wt("quickstart.scrapeInterval", { sec: summary?.scrape_interval_sec ?? 5 })}
                </span>
                <span>·</span>
                <span>
                  {wt("quickstart.retention", {
                    retention: formatRetentionLabel(
                      summary?.retention_hours,
                      wt("retention.unlimited"),
                    ),
                  })}
                </span>
                <span>·</span>
                <span>
                  {wt("quickstart.wal", {
                    value: summary?.persist
                      ? formatBytes(summary.storage_bytes)
                      : wt("quickstart.inMemory"),
                  })}
                </span>
              </div>
              <div className="flex items-center gap-2 flex-wrap pt-1">
                <Button
                  size="sm"
                  variant="default"
                  onClick={() => {
                    setMetricService("midbox");
                    handleTabChange("metrics");
                  }}
                >
                  <Activity className="w-3.5 h-3.5" />
                  <span>{wt("quickstart.browseMetrics")}</span>
                </Button>
                <Button
                  size="sm"
                  variant="default"
                  onClick={() => {
                    setTraceService("midbox");
                    handleTabChange("traces");
                  }}
                >
                  <GitBranch className="w-3.5 h-3.5" />
                  <span>{wt("quickstart.browseTraces")}</span>
                </Button>
              </div>
            </div>

            {/* Endpoints & Demo Card */}
            <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
              <div className="flex items-center justify-between gap-2">
                <h2 className="m-0 text-[14px] font-semibold text-ink">
                  {wt("quickstart.endpointsTitle")}
                </h2>
                <Button size="sm" variant="primary" onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3.5 h-3.5" />
                  <span>{wt("quickstart.seedDemoTelemetry")}</span>
                </Button>
              </div>
              <p className="m-0 text-[12.5px] text-muted leading-relaxed">
                {wt("quickstart.endpointsDescPart1")}
                <code className="font-mono text-ink">application/x-protobuf</code>
                {wt("quickstart.endpointsDescPart2")}
                <code className="font-mono text-ink">application/json</code>
                {wt("quickstart.endpointsDescPart3")}
                <code className="font-mono text-ink">Content-Encoding: gzip</code>
                {wt("quickstart.endpointsDescPart4")}
              </p>
              <KeyValueTable
                keyHeader={wt("quickstart.colSignal")}
                valueHeader={wt("quickstart.colEndpoint")}
                rows={[
                  { key: wt("tab.traces"), value: `${endpoint}/v1/traces` },
                  { key: wt("tab.metrics"), value: `${endpoint}/v1/metrics` },
                  { key: wt("tab.logs"), value: `${endpoint}/v1/logs` },
                  { key: wt("quickstart.signalHealth"), value: `${endpoint}/health` },
                ]}
              />
            </div>
          </div>

          {/* SDK Snippets */}
          <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
            <div className="flex items-center justify-between gap-3 flex-wrap">
              <h2 className="m-0 text-[14px] font-semibold text-ink">
                {wt("quickstart.sdkTitle")}
              </h2>
              <SegmentedTabs
                items={[
                  { id: "curl", label: "curl" },
                  { id: "go", label: "Go" },
                  { id: "python", label: "Python" },
                  { id: "node", label: "Node.js" },
                ]}
                value={snippetLang}
                onChange={(v) => setSnippetLang(v as SnippetLang)}
              />
            </div>
            <JsonCodeBlock
              label={
                snippetLang === "curl"
                  ? "SHELL (OTLP/HTTP JSON)"
                  : `${snippetLang.toUpperCase()} (OTLP/HTTP)`
              }
              value={snippets[snippetLang]}
              onCopy={onCopy}
            />
          </div>
        </div>
      )}
      {/* Clear All Telemetry Confirmation Modal */}
      <Modal
        open={confirmClearOpen}
        title={wt("modal.clearTitle")}
        onClose={() => setConfirmClearOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.clearDescPart1")}
            <strong className="text-ink font-mono">
              {(summary?.traces ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart2")}
            <strong className="text-ink font-mono">
              {(summary?.metrics ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart3")}
            <strong className="text-ink font-mono">
              {(summary?.logs ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart4")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button onClick={() => setConfirmClearOpen(false)} disabled={clearingAll}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={clearingAll}
              onClick={() => void handleClear("all")}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{clearingAll ? wt("modal.clearing") : wt("modal.clearAll")}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </WorkbenchShell>
  );
}
