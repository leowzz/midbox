import { useMemo, useState } from "react";
import { Code2, Copy, Layers, Sparkles } from "lucide-react";
import { formatBytes } from "@/api/client";
import { Button, SegmentedTabs } from "@/components/ui";
import { JsonCodeBlock, KeyValueTable } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { WorkbenchProps } from "@/workbenches/registry";
import type {
  SqlOverview,
  SqlRuntimeStatusResult,
  SqlSnippetLang,
} from "../types";
import {
  buildFallbackConnectionString,
  buildFallbackPsqlCommand,
  formatPgVersion,
} from "../utils";

export interface QuickStartTabProps {
  service: WorkbenchProps["service"];
  activeDb: string;
  databaseCount: number;
  tableCount: number;
  snapshotCount: number;
  activeSnapshot: string;
  overview: SqlOverview | null;
  runtimeStatus: SqlRuntimeStatusResult | null;
  running: boolean;
  seeding: boolean;
  onSeed: () => void;
  onOpenSnapshots: () => void;
  onCopy: (text: string) => void;
}

function formatUptime(sec: number): string {
  if (!sec || sec < 0) return "0s";
  const d = Math.floor(sec / 86400);
  const h = Math.floor((sec % 86400) / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = Math.floor(sec % 60);
  if (d > 0) return `${d}d ${h}h`;
  if (h > 0) return `${h}h ${m}m`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

export function QuickStartTab({
  service,
  activeDb,
  databaseCount,
  tableCount,
  snapshotCount,
  activeSnapshot,
  overview,
  runtimeStatus,
  running,
  seeding,
  onSeed,
  onOpenSnapshots,
  onCopy,
}: QuickStartTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const [snippetLang, setSnippetLang] = useState<SqlSnippetLang>("psql");

  const host = overview?.host || service.host || "127.0.0.1";
  const port = overview?.port || service.port || 5432;
  const username = overview?.username || String(service.options?.username || "postgres");
  const dbName = activeDb || overview?.database || String(service.options?.database || "midbox");
  const connUrl =
    activeDb && overview?.database && activeDb !== overview.database
      ? `postgres://${username}@${host}:${port}/${dbName}?sslmode=disable`
      : overview?.connection_string || buildFallbackConnectionString(service);
  const psqlCmd =
    activeDb && overview?.database && activeDb !== overview.database
      ? `psql "${connUrl}"`
      : overview?.psql_command || buildFallbackPsqlCommand(service);

  const codeSnippets: Record<SqlSnippetLang, { label: string; code: string }> = useMemo(
    () => ({
      psql: {
        label: "psql",
        code: `${psqlCmd}\n\n-- Inspect tables & run a quick query\n\\dt\nSELECT id, email, full_name, plan FROM users ORDER BY id LIMIT 10;`,
      },
      go: {
        label: "Go (pgx / database/sql)",
        code: `conn, err := pgx.Connect(ctx, "${connUrl}")\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer conn.Close(ctx)\n\nvar count int\nif err := conn.QueryRow(ctx, "SELECT count(*) FROM users").Scan(&count); err != nil {\n\tlog.Fatal(err)\n}\nfmt.Println("users:", count)`,
      },
      node: {
        label: "Node.js (pg)",
        code: `import { Client } from "pg";\n\nconst client = new Client({ connectionString: "${connUrl}" });\nawait client.connect();\nconst { rows } = await client.query("SELECT id, email, full_name FROM users LIMIT 10");\nconsole.log(rows);\nawait client.end();`,
      },
      python: {
        label: "Python (psycopg)",
        code: `import psycopg\n\nwith psycopg.connect("${connUrl}") as conn:\n    with conn.cursor() as cur:\n        cur.execute("SELECT id, email, full_name FROM users LIMIT 10")\n        print(cur.fetchall())`,
      },
      cli: {
        label: "MidBox CLI (SQL & CoW Snapshots)",
        code: `# Export POSTGRES_* and DATABASE_URL into your shell\neval "$(midbox env --format export)"\n\n# Run SQL directly or seed demo tables\nmidbox seed postgres\nmidbox pg --db ${dbName} "SELECT count(*) FROM orders;"\n\n# Capture & restore instant CoW snapshots\nmidbox snapshot create postgres seeded-v1 --desc "after seed"\nmidbox snapshot apply postgres seeded-v1`,
      },
    }),
    [connUrl, dbName, psqlCmd],
  );

  const versionDisplay = formatPgVersion(
    overview?.version ||
      runtimeStatus?.resolved?.version ||
      String(service.metrics?.extra?.version || ""),
    service.options?.version,
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "connection_url", value: connUrl },
      { key: "psql", value: psqlCmd },
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "version", value: versionDisplay },
      {
        key: "runtime_source",
        value:
          overview?.runtime_source ||
          runtimeStatus?.resolved?.source ||
          String(service.metrics?.extra?.runtime_source || "-"),
      },
      {
        key: "bin_dir",
        value: overview?.bin_dir || runtimeStatus?.resolved?.bin_dir || "-",
      },
      { key: "endpoint", value: `${host}:${port}` },
      {
        key: "tls_enabled",
        value: overview ? String(overview.tls_enabled) : "-",
      },
      {
        key: "active_snapshot",
        value: activeSnapshot || "-",
      },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatUptime(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    if (runtimeStatus?.cache_dir) {
      rows.push({ key: "runtime.cache_dir", value: runtimeStatus.cache_dir });
    }
    if (runtimeStatus?.supported_versions?.length) {
      rows.push({
        key: "runtime.supported_versions",
        value: runtimeStatus.supported_versions.join(", "),
      });
    }
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    return rows;
  }, [
    activeSnapshot,
    connUrl,
    host,
    overview,
    port,
    psqlCmd,
    runtimeStatus,
    service,
    versionDisplay,
  ]);

  const effectiveStorage = overview?.storage_bytes ?? service.metrics.storage_bytes ?? 0;

  return (
    <div className="flex-1 overflow-y-auto min-h-0">
      <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
        {/* Live Metrics */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("qs.metricDatabases")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.database_count ?? databaseCount).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("qs.metricTables")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.table_count ?? tableCount).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("qs.metricSnapshots")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {(overview?.snapshot_count ?? snapshotCount).toLocaleString()}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
            <div className="text-[11.5px] text-muted">{wt("qs.metricStorage")}</div>
            <div className="text-[19px] font-semibold font-mono mt-0.5">
              {formatBytes(effectiveStorage)}
            </div>
          </div>
        </div>

        {/* Seed & CoW Snapshots Quick Actions */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
          <div>
            <div className="text-[13.5px] font-semibold text-ink">{wt("qs.maintTitle")}</div>
            <div className="text-[12px] text-muted mt-0.5">
              {wt("qs.maintDesc1")}
              <code>users</code>
              {wt("qs.maintDesc2")}
              <code>orders</code>
              {wt("qs.maintDesc3")}
              <code>{dbName}</code>
              {wt("qs.maintDesc4")}
            </div>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="primary" disabled={!running || seeding} onClick={onSeed}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{seeding ? wt("top.seeding") : wt("top.seed")}</span>
            </Button>
            <Button size="sm" disabled={!running} onClick={onOpenSnapshots}>
              <Layers className="w-3.5 h-3.5" />
              <span>{wt("qs.manageSnapshots")}</span>
            </Button>
          </div>
        </div>

        {/* Connection URI & Driver Snippets */}
        <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="flex items-center gap-2">
              <Code2 className="w-4 h-4 text-muted" />
              <span className="text-[13.5px] font-semibold text-ink">
                {wt("qs.connectTitle")}
              </span>
            </div>
            <SegmentedTabs
              items={[
                { id: "psql", label: "psql" },
                { id: "go", label: "Go" },
                { id: "node", label: "Node.js" },
                { id: "python", label: "Python" },
                { id: "cli", label: "CLI" },
              ]}
              value={snippetLang}
              onChange={(v) => setSnippetLang(v as SqlSnippetLang)}
            />
          </div>

          <div className="text-[12px] text-muted">{wt("qs.connectDesc")}</div>

          <div className="flex items-center justify-between gap-2 px-3 py-2 rounded-[8px] bg-code border border-line font-mono text-[12px]">
            <span className="truncate text-ink">{connUrl}</span>
            <Button size="xs" onClick={() => onCopy(connUrl)}>
              <Copy className="w-3 h-3" />
              <span>{wt("qs.copyUrl")}</span>
            </Button>
          </div>

          <JsonCodeBlock
            value={codeSnippets[snippetLang].code}
            label={codeSnippets[snippetLang].label}
            onCopy={onCopy}
          />
        </div>

        <KeyValueTable
          keyHeader={wt("qs.runtimeProp")}
          valueHeader={t("common.value")}
          rows={runtimeRows}
        />
      </div>
    </div>
  );
}
