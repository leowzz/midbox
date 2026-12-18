export interface MongoDatabaseEntry {
  name: string;
  collections: number;
  documents: number;
  size_bytes: number;
}

export interface MongoDatabasesResult {
  default_db: string;
  databases: MongoDatabaseEntry[];
}

export interface MongoCollectionEntry {
  name: string;
  count: number;
  index_count: number;
  storage_bytes: number;
  avg_obj_bytes: number;
}

export interface MongoCollectionsResult {
  db: string;
  collections: MongoCollectionEntry[];
}

export type MongoDoc = Record<string, unknown>;

export interface MongoFindResult {
  db: string;
  collection: string;
  total: number;
  returned: number;
  skip: number;
  limit: number;
  elapsed_us: number;
  documents: MongoDoc[];
}

export interface MongoAggregateResult {
  db: string;
  collection: string;
  count: number;
  elapsed_us: number;
  documents: MongoDoc[];
}

export interface MongoIndexEntry {
  name: string;
  key: Record<string, unknown>;
  unique: boolean;
  v: number;
}

export interface MongoIndexesResult {
  db: string;
  collection: string;
  indexes: MongoIndexEntry[];
}

export interface MongoCommandResult {
  db: string;
  ok: boolean;
  elapsed_us: number;
  reply: Record<string, unknown>;
}

export interface MongoCompactResult {
  status: string;
  size_bytes: number;
}

export interface CmdLogEntry {
  id: number;
  db: string;
  cmd: string;
  reply: string;
  ok: boolean;
  elapsedUs: number;
}

export type WorkbenchTab = "collections" | "query" | "quickstart";
export type QueryMode = "find" | "aggregate";
export type ResultView = "table" | "json" | "raw";
export type BrowserView = "cards" | "table";
export type SnippetLang = "mongosh" | "go" | "python" | "node";

export type MongoInspectFn = <T = unknown>(
  action: string,
  params?: Record<string, unknown>,
) => Promise<T>;

export const PAGE_SIZE = 20;

export const DEFAULT_FIND_QUERY = JSON.stringify(
  {
    filter: {},
    sort: { _id: 1 },
    projection: {},
    limit: 50,
  },
  null,
  2,
);

export const DEFAULT_AGG_PIPELINE = JSON.stringify(
  [
    { $match: {} },
    { $limit: 25 },
  ],
  null,
  2,
);

export const DEFAULT_INSERT_DOC =
  '{\n  "name": "example",\n  "createdAt": { "$date": "2026-01-01T00:00:00Z" }\n}';

export const DEFAULT_CMD_HISTORY = [
  '{"ping": 1}',
  '{"dbStats": 1}',
  '{"listCollections": 1}',
];
