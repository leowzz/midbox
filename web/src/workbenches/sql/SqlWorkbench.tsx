import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Copy, Database, Layers, Loader2, Plus, Sparkles, Terminal, Trash2 } from "lucide-react";
import { api, formatBytes } from "@/api/client";
import { Button, IconButton } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { WorkbenchProps } from "@/workbenches/registry";
import { BrowserTab } from "./components/BrowserTab";
import { ExtensionsTab } from "./components/ExtensionsTab";
import { QueryTab } from "./components/QueryTab";
import { useQuickSqlDock } from "./components/QuickSqlDock";
import { QuickStartTab } from "./components/QuickStartTab";
import { SqlCreateDbModal, SqlDropDbModal } from "./components/SchemaAndModals";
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
import { getSqlDialect } from "./dialect";
import { resolveSqlTab } from "./utils";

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
  onStartupControl,
}: WorkbenchProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);
  const dialect = useMemo(() => getSqlDialect(service.meta.type), [service.meta.type]);
  const running = service.state === "running";
  const defaultDbOpt = String(service.options?.database || "midbox");

  const [activeTab, setActiveTab] = useState<SqlTab>(() => {
    const resolved = resolveSqlTab(initialTab);
    return !dialect.supportsExtensions && resolved === "extensions" ? "browser" : resolved;
  });
  const [activeDb, setActiveDb] = useState<string>(defaultDbOpt);
  const [overview, setOverview] = useState<SqlOverview | null>(null);
  const [databases, setDatabases] = useState<SqlDatabaseEntry[]>([]);
  const [tableCount, setTableCount] = useState<number>(0);
  const [extensionCount, setExtensionCount] = useState<number | undefined>(undefined);
  const [activeSnapshot, setActiveSnapshot] = useState<string>("");
  const [snapshots, setSnapshots] = useState<SqlSnapshotEntry[]>([]);
  const [loadingSnapshots, setLoadingSnapshots] = useState(false);
  const [runtimeStatus, setRuntimeStatus] = useState<SqlRuntimeStatusResult | null>(null);
  const [seeding, setSeeding] = useState(false);
  const [sqlText, setSqlText] = useState<string>(dialect.presets[0].sql);
  const [refreshSeq, setRefreshSeq] = useState(0);
  const [snapshotApplyGen, setSnapshotApplyGen] = useState(0);
  const [schemas, setSchemas] = useState<string[]>([]);
  const [selectedSchema, setSelectedSchema] = useState<string>("");
  const [createDbOpen, setCreateDbOpen] = useState(false);
  const [dropDbTarget, setDropDbTarget] = useState<string | null>(null);

  const overviewReqRef = useRef(0);
  const dbsReqRef = useRef(0);
  const snapsReqRef = useRef(0);
  const runtimeReqRef = useRef(0);
  const activeTabRef = useRef<SqlTab>(activeTab);
  activeTabRef.current = activeTab;

  useEffect(() => {
    const resolved = resolveSqlTab(initialTab);
    setActiveTab(!dialect.supportsExtensions && resolved === "extensions" ? "browser" : resolved);
  }, [dialect.supportsExtensions, initialTab]);

  useEffect(() => {
    setSqlText(dialect.presets[0].sql);
  }, [dialect]);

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

  const loadSnapshots = useCallback(
    async (silent = !running) => {
      const reqId = ++snapsReqRef.current;
      setLoadingSnapshots(true);
      try {
        const res = await inspect<SqlSnapshotsListResult>("snapshots.list");
        if (reqId !== snapsReqRef.current) return;
        setSnapshots(res.snapshots || []);
        setActiveSnapshot(res.active_snapshot || "");
      } catch (err) {
        if (reqId !== snapsReqRef.current) return;
        if (!running) {
          setSnapshots([]);
          setActiveSnapshot("");
        }
        if (!silent) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (reqId === snapsReqRef.current) {
          setLoadingSnapshots(false);
        }
      }
    },
    [inspect, onToast, running],
  );

  const loadRuntimeStatus = useCallback(async () => {
    const reqId = ++runtimeReqRef.current;
    try {
      const res = await inspect<SqlRuntimeStatusResult>("runtime.status");
      if (reqId !== runtimeReqRef.current) return;
      setRuntimeStatus(res);
    } catch {
      if (reqId !== runtimeReqRef.current) return;
      if (!running) {
        setRuntimeStatus(null);
      }
    }
  }, [inspect, running]);

  const refreshAll = useCallback(async () => {
    if (!running) {
      await loadSnapshots(true);
      await onRefresh();
      return;
    }
    await Promise.all([loadOverview(), loadDatabases(), loadSnapshots(false)]);
    setRefreshSeq((n) => n + 1);
    await onRefresh();
  }, [loadDatabases, loadOverview, loadSnapshots, onRefresh, running]);

  const handleAfterSnapshotApply = useCallback(async () => {
    setSnapshotApplyGen((n) => n + 1);
    await refreshAll();
  }, [refreshAll]);

  const serviceVersionOpt = String(service.options?.version ?? "");
  const scopeKey = `${project}|${service.meta.type}|${serviceVersionOpt}`;
  const instanceGenKey = `${scopeKey}|${service.started_at ?? ""}|${snapshotApplyGen}`;

  useEffect(() => {
    setSnapshots([]);
    setExtensionCount(undefined);
    setActiveSnapshot("");
    setRuntimeStatus(null);
    setActiveDb(defaultDbOpt);
    setSelectedSchema("");
  }, [project, service.meta.type, serviceVersionOpt]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    void loadSnapshots(!running);
    void loadRuntimeStatus();
    if (running) {
      void loadOverview();
      void loadDatabases();
      setRefreshSeq((n) => n + 1);
    } else {
      setOverview(null);
      setDatabases([]);
      setTableCount(0);
    }
  }, [project, service.meta.type, running, service.started_at, serviceVersionOpt, service.host, service.port]); // eslint-disable-line react-hooks/exhaustive-deps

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

  const handleOpenInQuery = useCallback(
    (sql: string, db: string) => {
      setSqlText(sql);
      setActiveDb(db);
      setActiveTab("query");
      onTabNavigate?.("query");
    },
    [onTabNavigate],
  );

  const quickSqlDock = useQuickSqlDock({
    activeDb,
    generationKey: instanceGenKey,
    inspect,
    onOpenInQuery: handleOpenInQuery,
    onMutated: refreshAll,
    onToast,
  });

  const handleSelectDb = (db: string) => {
    setActiveDb(db);
    setSelectedSchema("");
  };

  const handleCreateDb = async (name: string) => {
    try {
      await inspect("database.create", { name });
      setCreateDbOpen(false);
      onToast(wt("toast.dbCreated", { name }));
      await Promise.all([loadDatabases(), loadOverview()]);
      await onRefresh();
      setActiveDb(name);
      setSelectedSchema("");
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleDropDb = async (name: string) => {
    try {
      await inspect("database.drop", { name });
      setDropDbTarget(null);
      onToast(wt("toast.dbDropped", { name }));
      const fallback = databases.find((d) => d.name !== name)?.name || dialect.fallbackDb;
      if (activeDb === name) {
        setActiveDb(fallback);
        setSelectedSchema("");
      }
      await Promise.all([loadDatabases(), loadOverview()]);
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const dbOptions = useMemo(() => {
    const map = new Map<string, SqlDatabaseEntry>();
    for (const d of databases) map.set(d.name, d);
    if (activeDb && !map.has(activeDb)) {
      map.set(activeDb, { name: activeDb, size_bytes: 0, tables_count: 0, current: true });
    }
    return Array.from(map.values()).sort((a, b) => a.name.localeCompare(b.name));
  }, [activeDb, databases]);

  const canDropActiveDb =
    Boolean(activeDb) && !dialect.protectedDbs.includes(activeDb.toLowerCase());
  const showDbScope =
    activeTab === "browser" ||
    activeTab === "query" ||
    (dialect.supportsExtensions && activeTab === "extensions" && running);
  const isDataTab = activeTab !== "quickstart";

  const versionBadge = dialect.formatVersion(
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
  const connectionString = dialect.buildDbConnectionString(service, overview, activeDb);
  const cliCommand = dialect.buildDbCliCommand(service, overview, activeDb);

  const tabs = [
    {
      id: "browser",
      label: wt("tab.browser"),
      badge: running ? tableCount : undefined,
    },
    {
      id: "query",
      label: wt("tab.query"),
    },
    ...(dialect.supportsExtensions
      ? [
          {
            id: "extensions",
            label: wt("tab.extensions"),
            badge: extensionCount,
          },
        ]
      : []),
    {
      id: "snapshots",
      label: wt("tab.snapshots"),
      badge: running || snapshots.length > 0 ? snapshots.length : undefined,
    },
    {
      id: "quickstart",
      label: t("common.quickStart"),
    },
  ];

  return (
    <WorkbenchShell
      service={service}
      tabs={tabs}
      activeTab={activeTab}
      onTabChange={handleTabChange}
      allowWhenStopped={
        activeTab === "quickstart" ||
        activeTab === "snapshots" ||
        (dialect.supportsExtensions && activeTab === "extensions")
      }
      dock={quickSqlDock}
      headerMeta={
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
      }
      contextSlot={
        showDbScope ? (
          <div className="flex items-center gap-2 flex-wrap min-w-0">
            <div className="flex items-center gap-1.5">
              <Database className="w-3.5 h-3.5 text-muted shrink-0" />
              <select
                aria-label={wt("browser.dbSelectAria")}
                value={activeDb}
                onChange={(e) => handleSelectDb(e.target.value)}
                className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs min-w-[150px]"
              >
                {dbOptions.map((d) => (
                  <option key={d.name} value={d.name}>
                    {d.name} ({d.tables_count} · {formatBytes(d.size_bytes)})
                  </option>
                ))}
              </select>
              <Button size="sm" onClick={() => setCreateDbOpen(true)}>
                <Plus className="w-3.5 h-3.5" />
                <span>{wt("browser.newDb")}</span>
              </Button>
              {canDropActiveDb && (
                <IconButton
                  subtle
                  onClick={() => setDropDbTarget(activeDb)}
                  title={wt("browser.dropDb", { name: activeDb })}
                  aria-label={wt("browser.dropDb", { name: activeDb })}
                >
                  <Trash2 className="w-3.5 h-3.5 text-err" />
                </IconButton>
              )}
            </div>

            {activeTab === "browser" && schemas.length > 1 && (
              <select
                aria-label={wt("browser.schemaSelectAria")}
                value={selectedSchema}
                onChange={(e) => setSelectedSchema(e.target.value)}
                className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs"
              >
                <option value="">schema: {t("common.all")}</option>
                {schemas.map((s) => (
                  <option key={s} value={s}>
                    schema: {s}
                  </option>
                ))}
              </select>
            )}
          </div>
        ) : undefined
      }
      actions={
        isDataTab ? (
          <div className="flex items-center gap-1.5 flex-wrap">
            {activeTab !== "snapshots" && (
              <button
                type="button"
                onClick={() => handleTabChange("snapshots")}
                title={
                  effectiveActiveSnapshot
                    ? wt("top.activeSnapshot", { name: effectiveActiveSnapshot })
                    : wt("top.noActiveSnapshot")
                }
                className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-[6px] bg-surface border border-line hover:border-line-strong hover:bg-hover transition-colors cursor-pointer font-mono text-[11.5px] text-ink whitespace-nowrap shadow-xs"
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
            <Button
              size="sm"
              onClick={() => onCopy(connectionString)}
              title={connectionString}
            >
              <Copy className="w-3 h-3" />
              <span className="font-mono text-[11.5px]">{dialect.urlButtonLabel}</span>
            </Button>
            <Button
              size="sm"
              onClick={() => onCopy(cliCommand)}
              title={cliCommand}
            >
              <Terminal className="w-3 h-3" />
              <span className="font-mono text-[11.5px]">{dialect.cliLabel}</span>
            </Button>
            <Button
              size="sm"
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
        ) : undefined
      }
      onCopy={onCopy}
      onConfigure={onConfigure}
      onServiceAction={onServiceAction}
      onStartupControl={onStartupControl}
    >
      {activeTab === "browser" && (
        <BrowserTab
          dialect={dialect}
          running={running}
          activeDb={activeDb}
          selectedSchema={selectedSchema}
          refreshSeq={refreshSeq}
          seeding={seeding}
          inspect={inspect}
          onSchemasChange={setSchemas}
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
          dialect={dialect}
          activeDb={activeDb}
          generationKey={instanceGenKey}
          onActiveDbChange={handleSelectDb}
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

      {dialect.supportsExtensions && activeTab === "extensions" && (
        <ExtensionsTab
          running={running}
          scopeKey={instanceGenKey}
          activeDb={activeDb}
          pgVersion={
            overview?.version ||
            runtimeStatus?.resolved?.version ||
            serviceVersionOpt ||
            "17"
          }
          refreshSeq={refreshSeq}
          inspect={inspect}
          onCopy={onCopy}
          onToast={onToast}
          onRestart={() => void onServiceAction(service.meta.type, "restart")}
          onCountChange={setExtensionCount}
        />
      )}

      {activeTab === "snapshots" && (
        <SnapshotsTab
          dialect={dialect}
          running={running}
          scopeKey={scopeKey}
          overview={overview}
          runtimeStatus={runtimeStatus}
          activeSnapshot={effectiveActiveSnapshot}
          snapshots={snapshots}
          loading={loadingSnapshots}
          inspect={inspect}
          onRefreshSnapshots={() => loadSnapshots(!running)}
          onAfterSnapshotCreate={refreshAll}
          onAfterSnapshotApply={handleAfterSnapshotApply}
          onAfterSnapshotDelete={refreshAll}
          onToast={onToast}
        />
      )}

      {activeTab === "quickstart" && (
        <QuickStartTab
          dialect={dialect}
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
      <SqlCreateDbModal
        open={createDbOpen}
        subtitle={`${service.host}:${service.port}`}
        onClose={() => setCreateDbOpen(false)}
        onCreate={handleCreateDb}
      />

      <SqlDropDbModal
        dbName={dropDbTarget}
        onClose={() => setDropDbTarget(null)}
        onConfirm={handleDropDb}
      />
    </WorkbenchShell>
  );
}
