export type WebhookTab = "requests" | "targets" | "rules" | "quickstart";
export type DetailSubTab = "body" | "headers" | "query" | "response" | "replays";
export type SnippetKind = "curl" | "agent" | "go" | "node" | "python";

export interface SignatureCheck {
  scheme: string;
  header?: string;
  valid: boolean;
  reason?: string;
  checked?: boolean;
}

export interface ReplayRecord {
  id: string;
  target_id?: string;
  target_name?: string;
  target_url: string;
  method: string;
  status_code: number;
  duration_ms: number;
  response_headers?: Record<string, string[]>;
  response_body?: string;
  error?: string;
  replayed_at: string;
}

export interface WebhookTarget {
  id: string;
  name: string;
  base_url: string;
  path_prefix?: string;
  strip_prefix?: string;
  rewrite_prefix?: string;
  headers?: Record<string, string>;
  is_default?: boolean;
  auto_forward?: boolean;
  last_used_at?: string;
  last_status?: number;
  last_error?: string;
  created_at?: string;
  updated_at?: string;
}

export interface WebhookTargetsResult {
  targets: WebhookTarget[];
  total: number;
}

export interface ResolvedTarget {
  target_id?: string;
  target_name?: string;
  url: string;
  reason: "mapped" | "last_replay" | "default" | "recent";
}

export interface WebhookRequestSummary {
  id: string;
  method: string;
  path: string;
  raw_query?: string;
  host?: string;
  remote_addr?: string;
  content_type?: string;
  body_size: number;
  body_truncated?: boolean;
  body_preview?: string;
  tls?: boolean;
  status_code: number;
  duration_ms: number;
  rule_id?: string;
  rule_name?: string;
  matched_target_id?: string;
  matched_target_name?: string;
  forwarded_to?: string;
  forward_status?: number;
  forward_error?: string;
  signature?: SignatureCheck | null;
  replay_count?: number;
  received_at: string;
}

export interface WebhookRequestDetail extends WebhookRequestSummary {
  query?: Record<string, string[]>;
  headers?: Record<string, string[]>;
  body_text?: string;
  body_json?: string;
  body_base64?: string;
  is_binary?: boolean;
  response_headers?: Record<string, string[]>;
  response_body?: string;
  replays?: ReplayRecord[];
  resolved_target?: ResolvedTarget | null;
}

export interface WebhookRequestsResult {
  requests: WebhookRequestSummary[];
  total: number;
  matched: number;
  limit: number;
  offset: number;
}

export interface WebhookRule {
  id: string;
  name: string;
  enabled: boolean;
  method: string;
  path_pattern: string;
  match_type: "prefix" | "exact" | "wildcard";
  status_code: number;
  content_type: string;
  headers?: Record<string, string>;
  body: string;
  delay_ms: number;
  fail_first_n: number;
  fail_status: number;
  fail_body?: string;
  echo_field?: string;
  target_id?: string;
  forward_url?: string;
  secret?: string;
  sig_scheme?: string;
  hits: number;
  created_at?: string;
  updated_at?: string;
}

export interface WebhookRulesResult {
  rules: WebhookRule[];
  total: number;
}

export interface WebhookStats {
  total_requests: number;
  total_rules: number;
  total_targets?: number;
  storage_bytes: number;
  connections: number;
  total_ops: number;
  ops_per_sec: number;
  error_count: number;
  requests_received: number;
  uptime_seconds: number;
  host: string;
  port: number;
  max_requests: number;
  max_body_mb: number;
  default_status: number;
  default_content_type: string;
  default_body: string;
  persist: boolean;
}
