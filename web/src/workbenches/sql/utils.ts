import type { ServiceSnapshot } from "@/api/types";
import type { Locale } from "@/i18n";
import type { SqlResultColumn, SqlTab } from "./types";

export function resolveSqlTab(tab?: string): SqlTab {
  if (tab === "query") return "query";
  if (tab === "extensions" || tab === "extension" || tab === "ext") return "extensions";
  if (tab === "snapshots" || tab === "snapshot") return "snapshots";
  if (tab === "quickstart" || tab === "runtime") return "quickstart";
  return "browser";
}

export interface FormattedCell {
  display: string;
  raw: string;
  isNull: boolean;
  isBool: boolean;
  isNumber: boolean;
  isJson: boolean;
  isLong: boolean;
}

const MAX_CELL_CHARS = 96;

export function formatSqlCell(value: unknown): FormattedCell {
  if (value === null || value === undefined) {
    return {
      display: "NULL",
      raw: "NULL",
      isNull: true,
      isBool: false,
      isNumber: false,
      isJson: false,
      isLong: false,
    };
  }

  if (typeof value === "boolean") {
    const s = value ? "true" : "false";
    return {
      display: s,
      raw: s,
      isNull: false,
      isBool: true,
      isNumber: false,
      isJson: false,
      isLong: false,
    };
  }

  if (typeof value === "number") {
    const s = String(value);
    return {
      display: s,
      raw: s,
      isNull: false,
      isBool: false,
      isNumber: true,
      isJson: false,
      isLong: false,
    };
  }

  if (typeof value === "object") {
    const compact = JSON.stringify(value);
    const pretty = JSON.stringify(value, null, 2);
    const truncated =
      compact.length > MAX_CELL_CHARS ? `${compact.slice(0, MAX_CELL_CHARS)}…` : compact;
    return {
      display: truncated,
      raw: pretty,
      isNull: false,
      isBool: false,
      isNumber: false,
      isJson: true,
      isLong: compact.length > MAX_CELL_CHARS,
    };
  }

  const str = String(value);
  const trimmed = str.trim();
  let isJson = false;
  let raw = str;
  if (
    (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
    (trimmed.startsWith("[") && trimmed.endsWith("]"))
  ) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed !== null && typeof parsed === "object") {
        isJson = true;
        raw = JSON.stringify(parsed, null, 2);
      }
    } catch {
      // plain string
    }
  }

  const singleLine = str.replace(/\s+/g, " ");
  const isLong = str.length > MAX_CELL_CHARS || str.includes("\n");
  const display =
    singleLine.length > MAX_CELL_CHARS
      ? `${singleLine.slice(0, MAX_CELL_CHARS)}…`
      : singleLine;

  return {
    display,
    raw,
    isNull: false,
    isBool: false,
    isNumber: false,
    isJson,
    isLong,
  };
}

export function rowToObject(
  columns: SqlResultColumn[],
  row: unknown[],
): Record<string, unknown> {
  const obj: Record<string, unknown> = {};
  columns.forEach((col, idx) => {
    const key = col.name || `col_${idx + 1}`;
    const finalKey = key in obj ? `${key}_${idx + 1}` : key;
    obj[finalKey] = row[idx] ?? null;
  });
  return obj;
}

function escapeCsvField(value: unknown): string {
  if (value === null || value === undefined) return "";
  const str = typeof value === "object" ? JSON.stringify(value) : String(value);
  if (/[",\r\n]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

export function resultsToCsv(columns: SqlResultColumn[], rows: unknown[][]): string {
  const header = columns.map((c) => escapeCsvField(c.name)).join(",");
  const lines = rows.map((row) =>
    columns.map((_, idx) => escapeCsvField(row[idx])).join(","),
  );
  return [header, ...lines].join("\n");
}

export function resultsToJson(columns: SqlResultColumn[], rows: unknown[][]): string {
  return JSON.stringify(
    rows.map((row) => rowToObject(columns, row)),
    null,
    2,
  );
}

export function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

export function isValidSnapshotName(name: string): boolean {
  return /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/.test(name);
}

export function isValidDatabaseName(name: string): boolean {
  return /^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$/.test(name);
}

export function buildFallbackConnectionString(service: ServiceSnapshot): string {
  const user = String(service.options?.username || "postgres");
  const db = String(service.options?.database || "midbox");
  return `postgres://${encodeURIComponent(user)}@${service.host}:${service.port}/${encodeURIComponent(db)}`;
}

export function buildFallbackPsqlCommand(service: ServiceSnapshot): string {
  const user = String(service.options?.username || "postgres");
  const db = String(service.options?.database || "midbox");
  return `psql -h ${service.host} -p ${service.port} -U ${user} -d ${db}`;
}

export function formatSnapshotTime(iso: string, locale: Locale): string {
  if (!iso) return "-";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const diffSec = Math.round((Date.now() - d.getTime()) / 1000);
  if (diffSec < 10) return locale === "zh" ? "刚刚" : "just now";
  if (diffSec < 60) return locale === "zh" ? `${diffSec} 秒前` : `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return locale === "zh" ? `${diffMin} 分钟前` : `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return locale === "zh" ? `${diffHr} 小时前` : `${diffHr}h ago`;
  const diffDay = Math.floor(diffHr / 24);
  if (diffDay < 14) return locale === "zh" ? `${diffDay} 天前` : `${diffDay}d ago`;
  return d.toLocaleString(locale === "zh" ? "zh-CN" : "en-US", {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function formatExactTime(iso: string): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString();
}

export function formatPgVersion(version?: string, fallbackOpt?: unknown): string {
  const raw = (version || String(fallbackOpt || "")).trim();
  if (!raw) return "PG";
  const match = raw.match(/(\d+(?:\.\d+)?)/);
  return match ? `PG ${match[1]}` : raw;
}

export function isMutatingCommandTag(tag?: string): boolean {
  if (!tag) return false;
  const upper = tag.trim().toUpperCase();
  return !(
    upper.startsWith("SELECT") ||
    upper.startsWith("SHOW") ||
    upper.startsWith("EXPLAIN")
  );
}

export interface SqlSnippetPreset {
  id: string;
  labelKey:
    | "snippet.tables"
    | "snippet.users"
    | "snippet.ordersJoin"
    | "snippet.dbSizes"
    | "snippet.activity";
  sql: string;
}

export const SQL_SNIPPET_PRESETS: SqlSnippetPreset[] = [
  {
    id: "tables",
    labelKey: "snippet.tables",
    sql: `SELECT table_schema, table_name, table_type\nFROM information_schema.tables\nWHERE table_schema NOT IN ('pg_catalog', 'information_schema')\nORDER BY table_schema, table_name;`,
  },
  {
    id: "users",
    labelKey: "snippet.users",
    sql: `SELECT * FROM users ORDER BY id DESC LIMIT 50;`,
  },
  {
    id: "ordersJoin",
    labelKey: "snippet.ordersJoin",
    sql: `SELECT u.id, u.full_name, u.email, COUNT(o.id) AS order_count, COALESCE(SUM(o.amount), 0) AS total_amount\nFROM users u\nLEFT JOIN orders o ON o.user_id = u.id\nGROUP BY u.id, u.full_name, u.email\nORDER BY total_amount DESC;`,
  },
  {
    id: "dbSizes",
    labelKey: "snippet.dbSizes",
    sql: `SELECT datname AS database, pg_size_pretty(pg_database_size(datname)) AS size\nFROM pg_database\nWHERE datistemplate = false\nORDER BY pg_database_size(datname) DESC;`,
  },
  {
    id: "activity",
    labelKey: "snippet.activity",
    sql: `SELECT pid, usename, datname, state, query_start, left(query, 120) AS query\nFROM pg_stat_activity\nORDER BY query_start DESC NULLS LAST\nLIMIT 20;`,
  },
];
