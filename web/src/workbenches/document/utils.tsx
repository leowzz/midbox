import type { TableColumn } from "@/components/workbench";
import type { MongoDoc, WorkbenchTab } from "./types";

export function resolveTab(tab?: string): WorkbenchTab {
  if (tab === "query") return "query";
  if (tab === "runtime" || tab === "quickstart") return "quickstart";
  return "collections";
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function formatDocId(id: unknown, noIdLabel = "(no _id)"): string {
  if (id === null || id === undefined) return noIdLabel;
  if (typeof id === "string" || typeof id === "number" || typeof id === "boolean") {
    return String(id);
  }
  if (typeof id === "object" && id !== null && "$oid" in id) {
    return `ObjectId("${String((id as { $oid: unknown }).$oid)}")`;
  }
  return JSON.stringify(id);
}

export function formatCellValue(v: unknown, formatArrayCount?: (count: number) => string): string {
  if (v === null) return "null";
  if (v === undefined) return "—";
  if (typeof v === "string") return v.length > 64 ? `${v.slice(0, 64)}…` : v;
  if (typeof v === "number" || typeof v === "boolean") return String(v);
  if (typeof v === "object") {
    if ("$oid" in (v as Record<string, unknown>)) {
      return String((v as { $oid: unknown }).$oid);
    }
    if ("$date" in (v as Record<string, unknown>)) {
      return String((v as { $date: unknown }).$date);
    }
    if (Array.isArray(v)) {
      return formatArrayCount ? formatArrayCount(v.length) : `[${v.length} items]`;
    }
    const str = JSON.stringify(v);
    return str.length > 56 ? `${str.slice(0, 56)}…` : str;
  }
  return String(v);
}

export function buildDynamicColumns(
  docs: MongoDoc[],
  noIdLabel?: string,
  formatArrayCount?: (count: number) => string,
): TableColumn<MongoDoc>[] {
  const keys: string[] = [];
  const seen = new Set<string>();
  const addKey = (k: string) => {
    if (!seen.has(k)) {
      seen.add(k);
      keys.push(k);
    }
  };
  for (const doc of docs.slice(0, 25)) {
    if ("_id" in doc) addKey("_id");
    for (const k of Object.keys(doc)) {
      if (keys.length >= 7) break;
      addKey(k);
    }
  }
  if (keys.length === 0) {
    addKey("_id");
  }
  return keys.map((k) => ({
    key: k,
    header: k,
    render: (row) => (
      <span
        className={`block max-w-[240px] truncate ${k === "_id" ? "text-ink font-medium" : "text-muted"}`}
        title={typeof row[k] === "object" ? JSON.stringify(row[k]) : String(row[k] ?? "")}
      >
        {k === "_id"
          ? formatDocId(row[k], noIdLabel)
          : formatCellValue(row[k], formatArrayCount)}
      </span>
    ),
  }));
}
