export type SqlTab = "browser" | "query" | "extensions" | "snapshots" | "quickstart";

export type SqlSnippetLang = "psql" | "go" | "node" | "python" | "cli";

export type BrowserDetailMode = "data" | "schema";

export type TableSortField = "name" | "rows" | "size";

export type TableSortDir = "asc" | "desc";

export type QueryResultView = "table" | "json";

export const PAGE_SIZE = 50;

export interface SqlOverview {
  version: string;
  runtime_source: string;
  bin_dir: string;
  database: string;
  username: string;
  host: string;
  port: number;
  tls_enabled: boolean;
  active_snapshot: string;
  snapshot_count: number;
  database_count: number;
  table_count: number;
  storage_bytes: number;
  connection_string: string;
  psql_command: string;
  mysql_command?: string;
}

export interface SqlDatabaseEntry {
  name: string;
  size_bytes: number;
  tables_count: number;
  current: boolean;
}

export interface SqlDatabasesResult {
  databases: SqlDatabaseEntry[];
}

export interface SqlTableEntry {
  schema: string;
  name: string;
  type: string;
  row_estimate: number;
  size_bytes: number;
}

export interface SqlTablesResult {
  database: string;
  schemas: string[];
  tables: SqlTableEntry[];
}

export interface SqlColumnSchema {
  name: string;
  data_type: string;
  nullable: boolean;
  default_value: string | null;
  primary_key: boolean;
}

export interface SqlIndexSchema {
  name: string;
  unique: boolean;
  primary: boolean;
  definition: string;
}

export interface SqlForeignKeySchema {
  name: string;
  column: string;
  ref_table: string;
  ref_column: string;
}

export interface SqlTableSchemaResult {
  database: string;
  schema: string;
  table: string;
  columns: SqlColumnSchema[];
  indexes: SqlIndexSchema[];
  foreign_keys: SqlForeignKeySchema[];
}

export interface SqlResultColumn {
  name: string;
  type_oid: number;
  type_name: string;
}

export interface SqlTableRowsResult {
  columns: SqlResultColumn[];
  rows: unknown[][];
  total: number;
  limit: number;
  offset: number;
}

export interface SqlQueryResult {
  columns: SqlResultColumn[];
  rows: unknown[][];
  row_count: number;
  command_tag: string;
  duration_ms: number;
  truncated: boolean;
}

export interface SqlSnapshotEntry {
  name: string;
  description?: string;
  engine?: string;
  version?: string;
  created_at: string;
  size_bytes: number;
  clone_mode: string;
  system?: boolean;
  active?: boolean;
}

export interface SqlSnapshotsListResult {
  active_snapshot: string;
  snapshots: SqlSnapshotEntry[];
}

export interface SqlSnapshotCreateResult {
  snapshot: SqlSnapshotEntry;
  duration_ms: number;
}

export interface SqlSnapshotApplyResult {
  snapshot: SqlSnapshotEntry;
  active_snapshot: string;
  duration_ms: number;
  backup_name?: string;
}

export interface SqlSnapshotDeleteResult {
  deleted: string;
}

export interface SqlRuntimeResolved {
  engine?: string;
  bin_dir: string;
  source: string;
  version: string;
  installed_at?: string;
}

export interface SqlRuntimeStatusResult {
  engine: string;
  version: string;
  resolved: SqlRuntimeResolved | null;
  installed: SqlRuntimeResolved[];
  supported_versions: string[];
  cache_dir: string;
}

export interface SqlSeedResult {
  seeded: boolean;
  database: string;
  tables: string[];
}

export interface SqlExtensionEntry {
  name: string;
  version?: string;
  default_version?: string;
  installed_version?: string;
  installed?: boolean;
  comment?: string;
  source?: "builtin" | "overlay" | string;
  source_url?: string;
  control_path?: string;
  library_paths?: string[];
  installed_at?: string;
  pending_restart?: boolean;
}

export interface SqlExtensionsResult {
  engine: string;
  version: string;
  database?: string;
  required?: string[];
  overlay_share_dir?: string;
  overlay_lib_dir?: string;
  extensions: SqlExtensionEntry[];
}

export interface SqlExtensionMutateResult {
  name?: string;
  database?: string;
  installed?: boolean;
  enabled?: boolean;
  enable_error?: string;
  removed?: string;
  version?: string;
  build_method?: "prebuilt" | "pgxs" | string;
  source_url?: string;
  requires_preload?: boolean;
  preload_library?: string;
  restart_recommended?: boolean;
  extension?: SqlExtensionEntry;
}

export interface SqlRemoteExtensionEntry {
  name: string;
  display_name?: string;
  aliases?: string[];
  dist?: string;
  version?: string;
  summary: string;
  category?: string;
  homepage?: string;
  author?: string;
  source: "curated" | "pgxn" | string;
  install_method: "prebuilt" | "pgxs" | "unavailable" | string;
  installable: boolean;
  installed: boolean;
  requires_preload?: boolean;
  preload_library?: string;
}

export interface SqlRemoteCatalogResult {
  engine: string;
  version: string;
  platform: string;
  query: string;
  pgxs_available: boolean;
  pgxs_hint?: string;
  pgxn_error?: string;
  items: SqlRemoteExtensionEntry[];
}

export interface QueryHistoryEntry {
  id: string;
  database: string;
  sql: string;
  timestamp: string;
  duration_ms?: number;
  row_count?: number;
  command_tag?: string;
  error?: string;
}

export type SqlInspectFn = <T>(
  action: string,
  params?: Record<string, unknown>,
) => Promise<T>;
