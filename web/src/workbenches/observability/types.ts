export interface OtlpSummary {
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
  grpc_port?: number;
  grpc_addr?: string;
}

export interface OtlpTraceSummary {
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

export interface OtlpTracesResult {
  total: number;
  services: string[];
  traces: OtlpTraceSummary[];
}

export interface OtlpSpanEvent {
  time_unix_nano: number;
  name: string;
  attributes?: Record<string, unknown>;
}

export interface OtlpWaterfallSpan {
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

export interface OtlpTraceDetail {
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

export interface OtlpMetricSeries {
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

export interface OtlpMetricPoint {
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

export interface OtlpMetricsResult {
  total: number;
  services: string[];
  series?: OtlpMetricSeries[];
  metric?: OtlpMetricSeries;
  points?: OtlpMetricPoint[];
}

export interface OtlpLogRecord {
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

export interface OtlpLogsResult {
  total: number;
  services: string[];
  components?: string[];
  logs: OtlpLogRecord[];
}

export type LogAttrTone = "neutral" | "error" | "warn";

export interface LogAttrPill {
  key: string;
  text: string;
  title: string;
  tone: LogAttrTone;
}

export interface OtlpSeedResult {
  status: string;
  spans_seeded: number;
  metrics_seeded: number;
  logs_seeded: number;
}

export type OtlpTab = "traces" | "metrics" | "logs" | "quickstart";
export type SnippetLang = "curl" | "go" | "python" | "node";
export type TimeWindowKey = "15m" | "1h" | "6h" | "24h" | "7d" | "all";
export type TraceStatusFilter = "all" | "ok" | "error";

export interface MetricDimensionGroup {
  key: string;
  label: string;
  points: OtlpMetricPoint[];
}

export interface MetricStats {
  latest: number;
  min: number;
  max: number;
  avg: number;
}
