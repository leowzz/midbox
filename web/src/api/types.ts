export type ServiceState = "stopped" | "starting" | "running" | "error";

export type StartupAction = "pause" | "cancel" | "resume" | "retry";

export type StartupPhase =
  | "connecting"
  | "downloading"
  | "paused"
  | "extracting"
  | "initializing"
  | "error";

export interface StartupProgress {
  phase: StartupPhase | string;
  message?: string;
  url?: string;
  version?: string;
  downloaded_bytes: number;
  total_bytes: number;
  percent: number;
  speed_bytes_per_sec: number;
  eta_seconds?: number;
  resumed?: boolean;
  can_pause?: boolean;
  can_cancel?: boolean;
  can_resume?: boolean;
  can_retry?: boolean;
  cache_dir?: string;
  import_command?: string;
  error?: string;
  updated_at?: string;
}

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
  managed_runtime?: boolean;
}

export interface ServiceMetrics {
  connections: number;
  total_ops: number;
  ops_per_sec: number;
  error_count: number;
  storage_bytes: number;
  item_count: number;
  memory_bytes?: number;
  cpu_percent?: number;
  process_count?: number;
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
  startup_progress?: StartupProgress;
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
  managed_memory_mb?: number;
  managed_cpu_percent?: number;
  managed_processes?: number;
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

export interface ProjectDataUsage {
  data_dir: string;
  exists: boolean;
  size_bytes: number;
  services?: string[];
}

export interface OrphanedProjectData {
  name: string;
  data_dir: string;
  size_bytes: number;
  services?: string[];
  updated_at?: string;
}

export interface ProjectStorageOverview {
  data_dir: string;
  project_data: Record<string, ProjectDataUsage>;
  orphaned: OrphanedProjectData[];
}

export interface ServicesResponse {
  project: string;
  stop_revision: string;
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
