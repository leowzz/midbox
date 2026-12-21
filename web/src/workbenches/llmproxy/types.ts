export type LlmProxyTab = "cassettes" | "quickstart";
export type ProxyMode = "auto" | "record" | "replay";

export interface LlmProxyOverview {
  host: string;
  port: number;
  base_url: string;
  openai_base_url: string;
  mode: ProxyMode;
  upstream_url: string;
  cassette_dir: string;
  entries: number;
  hits: number;
  misses: number;
  recorded: number;
  hit_rate: number;
  total_ops: number;
  error_count: number;
  storage_bytes: number;
}

export interface CassetteSummary {
  key: string;
  protocol?: string;
  method: string;
  path: string;
  query?: string;
  model?: string;
  stream: boolean;
  ws_frames?: number;
  status_code: number;
  request_bytes: number;
  response_bytes: number;
  file_bytes: number;
  duration_ms: number;
  recorded_at: string;
  preview?: string;
}

export interface CassetteDetail {
  key: string;
  protocol?: string;
  method: string;
  path: string;
  query?: string;
  model?: string;
  stream: boolean;
  status_code: number;
  request_headers?: Record<string, string[]>;
  request_body: string;
  response_headers?: Record<string, string[]>;
  response_body: string;
  response_binary: boolean;
  duration_ms: number;
  recorded_at: string;
}

export interface SendTestResult {
  status_code: number;
  proxy_state: string;
  cassette_key: string;
  response_body: string;
  duration_ms: number;
}
