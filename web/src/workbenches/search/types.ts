// Local ES Workbench types (kept strictly within web/src/workbenches/search/)

export interface EsIndexSummary {
  name: string;
  uuid: string;
  health: string;
  status: string;
  docs_count: number;
  size_bytes: number;
  fields_count: number;
  aliases?: string[];
  created_at: string;
}

export interface EsIndicesResult {
  total: number;
  indices: EsIndexSummary[];
}

export interface EsSampleDoc {
  _index: string;
  _id: string;
  _version: number;
  _source: Record<string, unknown>;
}

export interface EsIndexDetail {
  name: string;
  uuid: string;
  health: string;
  docs_count: number;
  size_bytes: number;
  aliases?: string[];
  mappings: Record<string, unknown>;
  fields: Record<string, string>;
  settings: Record<string, unknown>;
  sample_docs: EsSampleDoc[];
}

export interface EsSearchHit {
  _index: string;
  _id: string;
  _score: number | null;
  _source?: Record<string, unknown>;
  highlight?: Record<string, string[]>;
}

export interface EsSearchResponse {
  took: number;
  timed_out: boolean;
  hits?: {
    total?: { value: number; relation: string } | number;
    max_score?: number | null;
    hits: EsSearchHit[];
  };
  aggregations?: Record<string, unknown>;
}

export interface EsRequestResult {
  status: number;
  headers: Record<string, string>;
  body: string;
  body_json?: unknown;
  elapsed_ms: number;
}

export interface EsSeedResult {
  status: string;
  indices: string[];
  docs_seeded: number;
  total_docs: number;
}

export interface EsCompactResult {
  status: string;
  storage_bytes: number;
}

export type EsWorkbenchTab = "console" | "indices" | "runtime";
export type HttpMethod = "GET" | "POST" | "PUT" | "DELETE";
export type ConsoleResultTab = "table" | "json" | "raw";
export type DrawerDetailTab = "docs" | "mapping" | "settings";
export type SnippetLang = "curl" | "go" | "python" | "js";

export type PresetLabelKey =
  | "preset.matchAll"
  | "preset.boolRange"
  | "preset.termsAgg"
  | "preset.bulkIndex"
  | "preset.clusterHealth";

export interface QueryPreset {
  id: string;
  labelKey: PresetLabelKey;
  method: HttpMethod;
  path: string;
  body: string;
}

export interface FlattenedHitRow {
  _index: string;
  _id: string;
  _score: number | null;
  flat: Record<string, string>;
}
