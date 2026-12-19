import type { OverviewResponse, ServiceSnapshot } from "@/api/types";

export interface DashboardPoint {
  timestamp_ns: number;
  value: number;
}

export interface DashboardSeries {
  name: string;
  unit?: string;
  latest: number;
  min: number;
  max: number;
  points: DashboardPoint[];
}

export interface DashboardServiceEntry {
  service: string;
  project: string;
  ops_per_sec: number;
  ops_total: number;
  connections: number;
  errors_total: number;
  storage_bytes: number;
  items: number;
  memory_bytes?: number;
  cpu_percent?: number;
  processes?: number;
  last_seen_ns?: number;
  series: Record<string, DashboardPoint[]>;
}

export interface DashboardTraceSummary {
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

export interface DashboardWaterfallSpan {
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

export interface DashboardTraceDetail {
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

export interface DashboardLogRecord {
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

export interface DashboardTotals {
  running_services: number;
  total_ops: number;
  total_ops_per_sec: number;
  total_connections: number;
  total_errors: number;
  total_storage_bytes: number;
  total_items: number;
  total_memory_bytes?: number;
  total_cpu_percent?: number;
  total_processes?: number;
  midbox_traces: number;
  midbox_logs: number;
}

export interface SelfDashboardResponse {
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

export type EngineMetricKey =
  | "ops_per_sec"
  | "memory_bytes"
  | "cpu_percent"
  | "storage_bytes"
  | "items"
  | "connections"
  | "errors_total";

export type DashboardTab = "overview" | "trends" | "activity";

export function resolveDashboardTab(raw?: string): DashboardTab {
  if (raw === "trends" || raw === "runtime" || raw === "engines") return "trends";
  if (raw === "activity") return "activity";
  return "overview";
}

export type TimeWindowKey = "15m" | "1h" | "6h" | "24h" | "7d" | "all";

export interface EngineChartSeries {
  key: string;
  service: string;
  label: string;
  color: string;
  latest: number;
  points: DashboardPoint[];
}

export interface DashboardPageProps {
  overview: OverviewResponse | null;
  activeProject: string;
  services: ServiceSnapshot[];
  activeTab?: string;
  onTabChange?: (tab: DashboardTab) => void;
  onRefreshAll: () => Promise<void>;
  onOpenService: (type: string, tab?: string) => void;
  onConfigure: (svc: ServiceSnapshot) => void;
  onCopy: (text: string, label?: string) => void;
  onToast: (msg: string, isError?: boolean) => void;
}
