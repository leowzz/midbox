export type ServiceState = "stopped" | "starting" | "running" | "error";

export interface OptionSpec {
  key: string;
  label: string;
  type: "string" | "int" | "bool" | "select";
  default?: unknown;
  choices?: string[];
  description?: string;
  affects_data_dir?: boolean;
  auto_snapshot_on_change?: boolean;
  override_of?: string;
  advanced?: boolean;
}

export interface ServiceMeta {
  type: string;
  display_name: string;
  category: string;
  engine: string;
  protocol: string;
  default_host: string;
  default_port: number;
  description: string;
  options?: OptionSpec[];
  workbench?: string;
}

export interface ServiceMetrics {
  connections: number;
  total_ops: number;
  ops_per_sec: number;
  error_count: number;
  storage_bytes: number;
  item_count: number;
  uptime_seconds: number;
  extra?: Record<string, unknown>;
}

export interface ServiceSnapshot {
  project: string;
  meta: ServiceMeta;
  enabled: boolean;
  host: string;
  port: number;
  options?: Record<string, unknown>;
  data_dir: string;
  state: ServiceState;
  last_error?: string;
  started_at?: string;
  metrics: ServiceMetrics;
  inspectable: boolean;
}

export interface OverviewResponse {
  version: string;
  active_project: string;
  data_dir: string;
  config_path?: string;
  namespaces_dir?: string;
  namespace_config_path?: string;
  running_count: number;
  total_services: number;
  ops_per_sec: number;
  connections: number;
  memory_mb: number;
}

export interface ProjectSummary {
  name: string;
  description?: string;
  active?: boolean;
  running_count: number;
  enabled_count?: number;
  enabled_services?: string[];
  total_count?: number;
  config_path?: string;
}

export interface ProjectsResponse {
  active: string;
  projects: ProjectSummary[];
}

export interface ServicesResponse {
  project: string;
  services: ServiceSnapshot[];
}

export interface PlannedService {
  type: string;
  display_name: string;
  description?: string;
  category: string;
  engine: string;
  protocol: string;
  default_port: number;
  workbench?: string;
}

export interface CatalogResponse {
  registered: ServiceMeta[];
  planned: PlannedService[];
}

// Redis Inspector types
export interface RedisKeyEntry {
  key: string;
  type: "string" | "hash" | "list" | "set" | "zset" | string;
}

export interface RedisKeysResult {
  total: number;
  keys: RedisKeyEntry[];
}

export interface RedisZSetItem {
  member: string;
  score: number;
}

export interface RedisKeyDetail {
  key: string;
  type: string;
  ttl: number;
  value: unknown;
}

export interface RedisExecResult {
  type: string;
  reply: unknown;
  elapsed_us: number;
}

export interface RedisRewriteResult {
  size_bytes?: number;
}
