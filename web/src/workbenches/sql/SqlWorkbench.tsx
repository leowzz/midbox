import { useCallback, useEffect, useRef, useState } from "react";
import { Copy, Layers, Loader2, Sparkles, Terminal } from "lucide-react";
import { api } from "@/api/client";
import { Button } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { WorkbenchProps } from "@/workbenches/registry";
import { BrowserTab } from "./components/BrowserTab";
import { QueryTab } from "./components/QueryTab";
import { QuickStartTab } from "./components/QuickStartTab";
import { SnapshotsTab } from "./components/SnapshotsTab";
import type {
  SqlDatabaseEntry,
  SqlDatabasesResult,
  SqlOverview,
  SqlRuntimeStatusResult,
  SqlSeedResult,
  SqlSnapshotEntry,
  SqlSnapshotsListResult,
  SqlTab,
} from "./types";
import {
  SQL_SNIPPET_PRESETS,
  buildFallbackConnectionString,
  buildFallbackPsqlCommand,
  formatPgVersion,
  resolveSqlTab,
} from "./utils";

export default function SqlWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const running = service.state === "running";
  const defaultDbOpt = String(service.options?.database || "midbox");

  const [activeTab, setActiveTab] = useState<SqlTab>(() => resolveSqlTab(initialTab));
  const [activeDb, setActiveDb] = useState<string>(defaultDbOpt);
  const [overview, setOverview] = useState<SqlOverview | null>(null);
  const [databases, setDatabases] = useState<SqlDatabaseEntry[]>([]);
  const [tableCount, setTableCount] = useState<number>(0);
  const [activeSnapshot, setActiveSnapshot] = useState<string>("");
  const [snapshots, setSnapshots] = useState<SqlSnapshotEntry[]>([]);
  const [loadingSnapshots, setLoadingSnapshots] = useState(false);
  const [runtimeStatus, setRuntimeStatus] = useState<SqlRuntimeStatusResult | null>(null);
  const [seeding, setSeeding] = useState(false);
  const [sqlText, setSqlText] = useState<string>(SQL_SNIPPET_PRESETS[0].sql);
  const [refreshSeq, setRefreshSeq] = useState(0);

  const overviewReqRef = useRef(0);
  const dbsReqRef = useRef(0);
  const snapsReqRef = useRef(0);
  const activeTabRef = useRef<SqlTab>(activeTab);
  activeTabRef.current = activeTab;

  useEffect(() => {
    setActiveTab(resolveSqlTab(initialTab));
  }, [initialTab]);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, service.meta.type, action, params),
    [project, service.meta.type],
  );

  const loadOverview = useCallback(async () => {
    if (!running) return;
    const reqId = ++overviewReqRef.current;
    try {
      const res = await inspect<SqlOverview>("overview");
      if (reqId !== overviewReqRef.current) return;
      setOverview(res);
      if (res.active_snapshot !== undefined) {
        setActiveSnapshot(res.active_snapshot);
      }
      if (res.table_count !== undefined && activeTabRef.current !== "browser") {
        setTableCount(res.table_count);
      }
      if (res.database) {
        setActiveDb((prev) => prev || res.database);
      }
    } catch {
      // silent fallback; individual tabs report actionable errors
    }
  }, [inspect, running]);

  const loadDatabases = useCallback(async () => {
    if (!running) return;
    const reqId = ++dbsReqRef.current;
    try {
      const res = await inspect<SqlDatabasesResult>("databases");
      if (reqId !== dbsReqRef.current) return;
      const list = res.databases || [];
      setDatabases(list);
      setActiveDb((prev) => {
        if (prev && list.some((d) => d.name === prev)) return prev;
        const current = list.find((d) => d.current);
        return current?.name ?? list[0]?.name ?? defaultDbOpt;
      });
    } catch (err) {
      if (reqId !== dbsReqRef.current) return;
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [defaultDbOpt, inspect, onToast, running]);

  const loadSnapshots = useCallback(async () => {
    if (!running) return;
    const reqId = ++snapsReqRef.current;
    setLoadingSnapshots(true);
    try {
      const res = await inspect<SqlSnapshotsListResult>("snapshots.list");
      if (reqId !== snapsReqRef.current) return;
      setSnapshots(res.snapshots || []);
      setActiveSnapshot(res.active_snapshot || "");
    } catch (err) {
      if (reqId !== snapsReqRef.current) return;
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      if (reqId === snapsReqRef.current) {
        setLoadingSnapshots(false);
      }
    }
  }, [inspect, onToast, running]);

  const loadRuntimeStatus = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<SqlRuntimeStatusResult>("runtime.status");
      setRuntimeStatus(res);
    } catch {
      // optional enrichment
    }
  }, [inspect, running]);

  const refreshAll = useCallback(async () => {
    if (!running) return;
    await Promise.all([loadOverview(), loadDatabases(), loadSnapshots()]);
    setRefreshSeq((n) => n + 1);
    await onRefresh();
  }, [loadDatabases, loadOverview, loadSnapshots, onRefresh, running]);

  const serviceVersionOpt = String(service.options?.version ?? "");

  useEffect(() => {
    if (running) {
      void loadOverview();
      void loadDatabases();
      void loadSnapshots();
      void loadRuntimeStatus();
      setRefreshSeq((n) => n + 1);
    } else {
      setOverview(null);
      setDatabases([]);
      setTableCount(0);
      setSnapshots([]);
      setActiveSnapshot("");
      setRuntimeStatus(null);
    }
  }, [project, running, service.started_at, serviceVersionOpt, service.host, service.port]); // eslint-disable-line react-hooks/exhaustive-deps

  const handleSeed = async () => {
    if (!running || seeding) return;
    setSeeding(true);
    try {
      const res = await inspect<SqlSeedResult>(
        "seed",
        activeDb ? { database: activeDb } : {},
      );
      const seededDb = res.database || activeDb || defaultDbOpt;
      const seededTables = (res.tables || []).join(", ") || "users, orders";
      onToast(wt("toast.seeded", { db: seededDb, tables: seededTables }));
      setActiveDb(seededDb);
      await refreshAll();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setSeeding(false);
    }
  };

  const handleTabChange = (id: string) => {
    const next = id as SqlTab;
    setActiveTab(next);
    onTabNavigate?.(next);
  };

  const handleOpenInQuery = (sql: string, db: string) => {
    setSqlText(sql);
    setActiveDb(db);
    handleTabChange("query");
  };

  const versionBadge = formatPgVersion(
    overview?.version || runtimeStatus?.resolved?.version || String(service.metrics?.extra?.version || ""),
    service.options?.version,
  );
  const runtimeSource =
    overview?.runtime_source ||
    runtimeStatus?.resolved?.source ||
    String(service.metrics?.extra?.runtime_source || "");
  const effectiveActiveSnapshot =
    activeSnapshot ||
    overview?.active_snapshot ||
    String(service.metrics?.extra?.active_snapshot || "");
  const connectionString =
    overview?.connection_string || buildFallbackConnectionString(service);
  const psqlCommand =
    overview?.psql_command || buildFallbackPsqlCommand(service);

  return (
    <WorkbenchShell
      service={service}
      tabs={[
        {
          id: "browser",
          label: wt("tab.browser"),
          badge: running ? tableCount : undefined,
        },
        {
          id: "query",
          label: wt("tab.query"),
        },
        {
          id: "snapshots",
          label: wt("tab.snapshots"),
          badge: running ? snapshots.length : undefined,
        },
        {
          id: "quickstart",
          label: t("common.quickStart"),
        },
      ]}
      activeTab={activeTab}
      onTabChange={handleTabChange}
      allowWhenStopped={activeTab === "quickstart"}
      contextSlot={
        <div className="flex items-center gap-1.5 flex-wrap">
          <span
            title={
              runtimeSource
                ? wt("top.runtimeSource", { source: runtimeSource })
                : undefined
            }
            className="inline-flex items-center h-6 px-2 rounded-[6px] bg-subtle border border-line font-mono text-[11px] font-semibold text-ink whitespace-nowrap"
          >
            {versionBadge}
          </span>

          {running && (
            <button
              type="button"
              onClick={() => handleTabChange("snapshots")}
              title={
                effectiveActiveSnapshot
                  ? wt("top.activeSnapshot", { name: effectiveActiveSnapshot })
                  : wt("top.noActiveSnapshot")
              }
              className="inline-flex items-center gap-1.5 h-6 px-2 rounded-[6px] bg-surface border border-line hover:border-line-strong hover:bg-hover transition-colors cursor-pointer font-mono text-[11px] text-ink whitespace-nowrap"
            >
              <Layers className="w-3 h-3 text-muted shrink-0" />
              <span
                className={`w-1.5 h-1.5 rounded-full shrink-0 ${
                  effectiveActiveSnapshot ? "bg-ok-dot" : "bg-faint"
                }`}
              />
              <span className="max-w-[120px] truncate">
                {effectiveActiveSnapshot || wt("top.noActiveSnapshot")}
              </span>
            </button>
          )}
        </div>
      }
      actions={
        <div className="flex items-center gap-1.5 flex-wrap">
          <Button
            size="sm"
            onClick={() => onCopy(connectionString)}
            title={connectionString}
          >
            <Copy className="w-3 h-3" />
            <span className="font-mono text-[11.5px]">{wt("top.copyUrl")}</span>
          </Button>
          <Button
            size="sm"
            onClick={() => onCopy(psqlCommand)}
            title={psqlCommand}
          >
            <Terminal className="w-3 h-3" />
            <span className="font-mono text-[11.5px]">{wt("top.copyPsql")}</span>
          </Button>
          <Button
            size="sm"
            variant="primary"
            disabled={!running || seeding}
            onClick={() => void handleSeed()}
          >
            {seeding ? (
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
            ) : (
              <Sparkles className="w-3.5 h-3.5" />
            )}
            <span>{seeding ? wt("top.seeding") : wt("top.seed")}</span>
          </Button>
        </div>
      }
      onCopy={onCopy}
      onConfigure={onConfigure}
      onServiceAction={onServiceAction}
    >
      {activeTab === "browser" && (
        <BrowserTab
          running={running}
          activeDb={activeDb}
          databases={databases}
          refreshSeq={refreshSeq}
          seeding={seeding}
          inspect={inspect}
          onActiveDbChange={setActiveDb}
          onRefreshDatabases={async () => {
            await Promise.all([loadDatabases(), loadOverview()]);
            await onRefresh();
          }}
          onSeed={handleSeed}
          onOpenInQuery={handleOpenInQuery}
          onTableCountChange={setTableCount}
          onToast={onToast}
          onCopy={onCopy}
        />
      )}

      {activeTab === "query" && (
        <QueryTab
          activeDb={activeDb}
          databases={databases}
          sqlText={sqlText}
          onSqlTextChange={setSqlText}
          inspect={inspect}
          onSchemaMaybeChanged={() => {
            void refreshAll();
          }}
          onToast={onToast}
          onCopy={onCopy}
        />
      )}

      {activeTab === "snapshots" && (
        <SnapshotsTab
          overview={overview}
          runtimeStatus={runtimeStatus}
          activeSnapshot={effectiveActiveSnapshot}
          snapshots={snapshots}
          loading={loadingSnapshots}
          inspect={inspect}
          onRefreshSnapshots={loadSnapshots}
          onAfterSnapshotMutated={refreshAll}
          onToast={onToast}
        />
      )}

      {activeTab === "quickstart" && (
        <QuickStartTab
          service={service}
          activeDb={activeDb}
          databaseCount={databases.length}
          tableCount={tableCount}
          snapshotCount={snapshots.length}
          activeSnapshot={effectiveActiveSnapshot}
          overview={overview}
          runtimeStatus={runtimeStatus}
          running={running}
          seeding={seeding}
          onSeed={() => void handleSeed()}
          onOpenSnapshots={() => handleTabChange("snapshots")}
          onCopy={onCopy}
        />
      )}
    </WorkbenchShell>
  );
}
