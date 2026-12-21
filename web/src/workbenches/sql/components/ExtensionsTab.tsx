import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertTriangle,
  Copy,
  Globe,
  Info,
  Plus,
  Puzzle,
  RefreshCw,
  RotateCw,
  Search,
} from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type {
  SqlExtensionEntry,
  SqlExtensionMutateResult,
  SqlExtensionsResult,
  SqlInspectFn,
  SqlRemoteExtensionEntry,
} from "../types";
import {
  ExtensionDisableModal,
  ExtensionInstallDrawer,
  ExtensionRemoveOverlayModal,
} from "./ExtensionDrawers";
import { LocalExtensionsTable } from "./LocalExtensionsTable";
import { RemoteCatalogPanel } from "./RemoteCatalogPanel";

type FilterMode =
  | "all"
  | "enabled"
  | "builtin"
  | "overlay"
  | "available"
  | "required";

interface ExtensionsTabProps {
  running: boolean;
  scopeKey: string;
  activeDb: string;
  pgVersion: string;
  refreshSeq: number;
  inspect: SqlInspectFn;
  onCopy: (text: string) => void;
  onToast: (message: string, isError?: boolean) => void;
  onRestart: () => void;
  onCountChange?: (count: number) => void;
}

export function ExtensionsTab({
  running,
  scopeKey,
  activeDb,
  pgVersion,
  refreshSeq,
  inspect,
  onCopy,
  onToast,
  onRestart,
  onCountChange,
}: ExtensionsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  const [data, setData] = useState<SqlExtensionsResult | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [view, setView] = useState<"local" | "catalog">("local");
  const [catalogQuery, setCatalogQuery] = useState("");
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState<FilterMode>("all");
  const [enablingName, setEnablingName] = useState<string | null>(null);
  const [disableTarget, setDisableTarget] = useState<string | null>(null);
  const [removeTarget, setRemoveTarget] = useState<string | null>(null);
  const [installOpen, setInstallOpen] = useState(false);
  const [restartHint, setRestartHint] = useState(false);

  const reqRef = useRef(0);

  useEffect(() => {
    setView("local");
    setCatalogQuery("");
    setSearch("");
    setFilter("all");
    setError(null);
    setDisableTarget(null);
    setRemoveTarget(null);
    setInstallOpen(false);
    setRestartHint(false);
  }, [scopeKey]);

  useEffect(() => {
    if (!running && (filter === "enabled" || filter === "available")) {
      setFilter("all");
    }
  }, [running, filter]);

  const loadExtensions = useCallback(async () => {
    const reqId = ++reqRef.current;
    setLoading(true);
    setError(null);
    try {
      const params = running && activeDb ? { database: activeDb } : {};
      const res = await inspect<SqlExtensionsResult>("extensions", params);
      if (reqId !== reqRef.current) return;
      setData(res);
      const list = res.extensions || [];
      const enabledCount = list.filter((e) => e.installed).length;
      onCountChange?.(running ? enabledCount : list.length);
    } catch (err) {
      if (reqId !== reqRef.current) return;
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      if (reqId === reqRef.current) setLoading(false);
    }
  }, [inspect, running, activeDb, onCountChange]);

  useEffect(() => {
    void loadExtensions();
  }, [loadExtensions, scopeKey, refreshSeq]);

  const requiredSet = useMemo(() => {
    const set = new Set<string>();
    for (const r of data?.required || []) {
      set.add(r.toLowerCase());
    }
    return set;
  }, [data?.required]);

  const extensions = useMemo(() => data?.extensions || [], [data]);

  const stats = useMemo(() => {
    let enabled = 0;
    let overlay = 0;
    let builtin = 0;
    let pendingRestart = false;
    for (const ext of extensions) {
      if (ext.installed) enabled++;
      if (ext.source === "overlay") overlay++;
      else builtin++;
      if (ext.pending_restart) pendingRestart = true;
    }
    return {
      enabled,
      total: extensions.length,
      builtin,
      overlay,
      required: requiredSet.size,
      pendingRestart,
    };
  }, [extensions, requiredSet]);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = extensions.filter((ext) => {
      if (filter === "enabled" && !ext.installed) return false;
      if (filter === "available" && ext.installed) return false;
      if (filter === "builtin" && ext.source === "overlay") return false;
      if (filter === "overlay" && ext.source !== "overlay") return false;
      if (filter === "required" && !requiredSet.has(ext.name.toLowerCase())) {
        return false;
      }
      if (!q) return true;
      return (
        ext.name.toLowerCase().includes(q) ||
        (ext.comment || "").toLowerCase().includes(q)
      );
    });
    // Surface enabled extensions and marketplace/overlay installs at the top.
    return [...list].sort((a, b) => {
      const aScore = (a.installed ? 2 : 0) + (a.source === "overlay" ? 1 : 0);
      const bScore = (b.installed ? 2 : 0) + (b.source === "overlay" ? 1 : 0);
      if (aScore !== bScore) return bScore - aScore;
      return a.name.localeCompare(b.name);
    });
  }, [extensions, filter, requiredSet, search]);

  const jumpToLocalFilter = (next: FilterMode) => {
    setView("local");
    setFilter(next);
  };

  const handleEnable = async (ext: SqlExtensionEntry) => {
    if (!running || enablingName) return;
    setEnablingName(ext.name);
    try {
      await inspect<SqlExtensionMutateResult>("extensions.enable", {
        database: activeDb,
        name: ext.name,
        cascade: true,
      });
      onToast(wt("toast.extEnabled", { name: ext.name, db: activeDb }));
      await loadExtensions();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setEnablingName(null);
    }
  };

  const handleDisable = async (name: string, cascade: boolean) => {
    try {
      await inspect<SqlExtensionMutateResult>("extensions.disable", {
        database: activeDb,
        name,
        cascade,
      });
      setDisableTarget(null);
      onToast(wt("toast.extDisabled", { name, db: activeDb }));
      await loadExtensions();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleImport = async (params: { name?: string; from: string }) => {
    const res = await inspect<SqlExtensionMutateResult>("extensions.import", {
      name: params.name,
      from: params.from,
      database: running ? activeDb : undefined,
      enable: running,
    });
    const importedName = res.extension?.name || params.name || "extension";
    const ver = res.version || data?.version || pgVersion;
    if (res.enabled) {
      onToast(
        wt("toast.extImportedEnabled", {
          name: importedName,
          db: res.database || activeDb,
        }),
      );
    } else {
      onToast(wt("toast.extImported", { name: importedName, version: ver }));
    }
    if (res.restart_recommended) setRestartHint(true);
    await loadExtensions();
  };

  const handleInstall = async (params: { name: string; url: string }) => {
    const res = await inspect<SqlExtensionMutateResult>("extensions.install", {
      name: params.name,
      url: params.url,
      database: running ? activeDb : undefined,
      enable: running,
    });
    const installedName = res.extension?.name || params.name;
    const ver = res.version || data?.version || pgVersion;
    if (res.enabled) {
      onToast(
        wt("toast.extInstalledEnabled", {
          name: installedName,
          db: res.database || activeDb,
        }),
      );
    } else {
      onToast(wt("toast.extInstalled", { name: installedName, version: ver }));
    }
    if (res.restart_recommended) setRestartHint(true);
    await loadExtensions();
  };

  const handleCatalogInstalled = async (
    res: SqlExtensionMutateResult,
    entry: SqlRemoteExtensionEntry,
  ) => {
    const installedName = res.extension?.name || entry.name;
    const ver = res.version || data?.version || pgVersion;
    if (res.enabled) {
      onToast(
        wt("toast.extInstalledEnabled", {
          name: installedName,
          db: res.database || activeDb,
        }),
      );
    } else {
      onToast(wt("toast.extInstalled", { name: installedName, version: ver }));
    }
    if (res.requires_preload && res.preload_library) {
      onToast(
        wt("ext.preloadHintToast", {
          name: installedName,
          lib: res.preload_library,
        }),
      );
    }
    if (res.restart_recommended) setRestartHint(true);
    await loadExtensions();
  };

  const handleRemoveOverlay = async (name: string) => {
    try {
      await inspect<SqlExtensionMutateResult>("extensions.remove", { name });
      setRemoveTarget(null);
      onToast(wt("toast.extRemoved", { name }));
      await loadExtensions();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const effectiveVersion = data?.version || pgVersion;
  const showRestartBanner = running && (restartHint || stats.pendingRestart);

  const filterPills: { id: FilterMode; label: string; count?: number }[] = [
    { id: "all", label: wt("ext.filterAll"), count: stats.total },
    ...(running
      ? [
          {
            id: "enabled" as const,
            label: wt("ext.filterEnabled"),
            count: stats.enabled,
          },
        ]
      : []),
    { id: "builtin", label: wt("ext.filterBuiltin"), count: stats.builtin },
    { id: "overlay", label: wt("ext.filterOverlay"), count: stats.overlay },
    ...(running
      ? [
          {
            id: "available" as const,
            label: wt("ext.filterAvailable"),
            count: stats.total - stats.enabled,
          },
        ]
      : []),
    ...(stats.required > 0
      ? [
          {
            id: "required" as const,
            label: wt("ext.filterRequired"),
            count: stats.required,
          },
        ]
      : []),
  ];

  return (
    <div className="h-full overflow-y-auto px-5 py-5">
      <div className="max-w-[1040px] mx-auto flex flex-col gap-4">
        {/* Hero Header */}
        <div className="flex items-start justify-between gap-4 flex-wrap">
          <div className="flex items-start gap-3 min-w-0">
            <div className="w-9 h-9 rounded-[8px] bg-subtle border border-line flex items-center justify-center shrink-0">
              <Puzzle className="w-4.5 h-4.5 text-ink" />
            </div>
            <div className="min-w-0">
              <h2 className="text-[15px] font-semibold text-ink tracking-tight">
                {wt("ext.heroTitle")}
              </h2>
              <p className="text-[12.5px] text-muted mt-0.5 leading-relaxed">
                {wt("ext.heroDesc")}
              </p>
            </div>
          </div>

          <div className="flex items-center gap-1.5 shrink-0">
            <Button
              variant="primary"
              size="sm"
              onClick={() => setInstallOpen(true)}
            >
              <Plus className="w-3.5 h-3.5" />
              <span>{wt("ext.importInstallBtn")}</span>
            </Button>
            <IconButton
              subtle
              onClick={() => void loadExtensions()}
              title={t("common.refresh")}
              aria-label={t("common.refresh")}
            >
              <RefreshCw
                className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`}
              />
            </IconButton>
          </div>
        </div>

        {/* Clickable Summary Metrics (Quick Filter Shortcuts) */}
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5">
          <StatCard
            label={wt("ext.statEnabled")}
            value={running ? String(stats.enabled) : "--"}
            highlight={running && stats.enabled > 0}
            active={view === "local" && filter === "enabled"}
            onClick={running ? () => jumpToLocalFilter("enabled") : undefined}
          />
          <StatCard
            label={wt("ext.statAvailable")}
            value={String(stats.total)}
            active={view === "local" && filter === "all"}
            onClick={() => jumpToLocalFilter("all")}
          />
          <StatCard
            label={wt("ext.statOverlay")}
            value={String(stats.overlay)}
            accent={stats.overlay > 0}
            active={view === "local" && filter === "overlay"}
            onClick={() => jumpToLocalFilter("overlay")}
          />
          <StatCard
            label={wt("ext.statRequired")}
            value={String(stats.required)}
            active={view === "local" && filter === "required"}
            onClick={
              stats.required > 0
                ? () => jumpToLocalFilter("required")
                : undefined
            }
          />
        </div>

        {/* Offline Banner */}
        {!running && (
          <div className="flex items-center gap-2.5 px-3.5 py-2.5 rounded-[8px] bg-subtle border border-line text-[12.5px] text-muted">
            <Info className="w-4 h-4 text-ink shrink-0" />
            <span>{wt("ext.offlineBanner")}</span>
          </div>
        )}

        {/* Restart Recommended Banner */}
        {showRestartBanner && (
          <div className="flex items-center justify-between gap-3 flex-wrap px-3.5 py-2.5 rounded-[8px] bg-warn-bg border border-warn-border text-[12.5px] text-warn">
            <div className="flex items-center gap-2 min-w-0">
              <AlertTriangle className="w-4 h-4 shrink-0" />
              <span>{wt("ext.restartBanner")}</span>
            </div>
            <Button
              size="sm"
              onClick={() => {
                setRestartHint(false);
                onRestart();
              }}
            >
              <RotateCw className="w-3.5 h-3.5" />
              <span>{wt("ext.restartNow")}</span>
            </Button>
          </div>
        )}

        {/* Overlay Paths Strip */}
        {(data?.overlay_share_dir || data?.overlay_lib_dir) && (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-2">
            {data.overlay_share_dir && (
              <OverlayPathChip
                label={wt("ext.overlayShareLabel")}
                path={data.overlay_share_dir}
                onCopy={onCopy}
              />
            )}
            {data.overlay_lib_dir && (
              <OverlayPathChip
                label={wt("ext.overlayLibLabel")}
                path={data.overlay_lib_dir}
                onCopy={onCopy}
              />
            )}
          </div>
        )}

        {/* View Switcher */}
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="inline-flex items-center p-0.5 rounded-[7px] bg-subtle border border-line">
            <button
              type="button"
              onClick={() => setView("local")}
              className={`inline-flex items-center gap-1.5 h-7 px-3 rounded-[5px] text-[12px] font-medium transition-colors cursor-pointer ${
                view === "local"
                  ? "bg-surface text-ink shadow-xs"
                  : "text-muted hover:text-ink"
              }`}
            >
              <Puzzle className="w-3.5 h-3.5" />
              <span>{wt("ext.viewLocal")}</span>
            </button>
            <button
              type="button"
              onClick={() => setView("catalog")}
              className={`inline-flex items-center gap-1.5 h-7 px-3 rounded-[5px] text-[12px] font-medium transition-colors cursor-pointer ${
                view === "catalog"
                  ? "bg-surface text-ink shadow-xs"
                  : "text-muted hover:text-ink"
              }`}
            >
              <Globe className="w-3.5 h-3.5" />
              <span>{wt("ext.viewCatalog")}</span>
            </button>
          </div>
        </div>

        {view === "catalog" ? (
          <RemoteCatalogPanel
            running={running}
            activeDb={activeDb}
            scopeKey={scopeKey}
            initialQuery={catalogQuery}
            pgVersion={effectiveVersion}
            inspect={inspect}
            onInstalled={handleCatalogInstalled}
            onToast={onToast}
          />
        ) : (
          <>
            {/* Search & Filters */}
            <div className="flex items-center justify-between gap-3 flex-wrap">
              <div className="relative flex-1 min-w-[220px] max-w-[360px]">
                <Search className="w-3.5 h-3.5 text-faint absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none" />
                <input
                  type="text"
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  placeholder={wt("ext.searchPlaceholder")}
                  className="field-input w-full !pl-8 h-8 text-[12.5px]"
                />
              </div>

              <div className="flex items-center gap-1 flex-wrap">
                {filterPills.map((pill) => {
                  const active = filter === pill.id;
                  return (
                    <button
                      key={pill.id}
                      type="button"
                      onClick={() => setFilter(pill.id)}
                      className={`inline-flex items-center gap-1.5 h-7 px-2.5 rounded-[6px] text-[12px] font-medium border transition-colors cursor-pointer ${
                        active
                          ? "bg-ink text-surface border-ink"
                          : "bg-surface text-muted border-line hover:text-ink hover:border-line-strong"
                      }`}
                    >
                      <span>{pill.label}</span>
                      {pill.count !== undefined && (
                        <span
                          className={`font-mono text-[10.5px] ${
                            active ? "opacity-80" : "text-faint"
                          }`}
                        >
                          {pill.count}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>

            {error && (
              <div className="px-3.5 py-2.5 rounded-[8px] bg-err-bg border border-err-border text-err text-[12.5px] break-words">
                {error}
              </div>
            )}

            <LocalExtensionsTable
              running={running}
              loading={loading}
              hasData={Boolean(data)}
              items={filtered}
              requiredSet={requiredSet}
              search={search}
              enablingName={enablingName}
              onEnable={(ext) => void handleEnable(ext)}
              onDisable={setDisableTarget}
              onRemoveOverlay={setRemoveTarget}
              onSearchInCatalog={(q) => {
                setCatalogQuery(q);
                setView("catalog");
              }}
            />
          </>
        )}
      </div>

      <ExtensionInstallDrawer
        open={installOpen}
        pgVersion={effectiveVersion}
        onClose={() => setInstallOpen(false)}
        onImport={handleImport}
        onInstall={handleInstall}
      />

      <ExtensionDisableModal
        name={disableTarget}
        database={activeDb}
        onClose={() => setDisableTarget(null)}
        onConfirm={handleDisable}
      />

      <ExtensionRemoveOverlayModal
        name={removeTarget}
        pgVersion={effectiveVersion}
        onClose={() => setRemoveTarget(null)}
        onConfirm={handleRemoveOverlay}
      />
    </div>
  );
}

function StatCard({
  label,
  value,
  highlight,
  accent,
  active,
  onClick,
}: {
  label: string;
  value: string;
  highlight?: boolean;
  accent?: boolean;
  active?: boolean;
  onClick?: () => void;
}) {
  const Tag = onClick ? "button" : "div";
  return (
    <Tag
      type={onClick ? "button" : undefined}
      onClick={onClick}
      className={`px-3.5 py-2.5 rounded-[8px] bg-surface border text-left flex flex-col gap-0.5 transition-colors ${
        active
          ? "border-ink shadow-xs"
          : "border-line"
      } ${onClick ? "cursor-pointer hover:border-line-strong" : ""}`}
    >
      <span className="text-[11px] text-faint font-medium">{label}</span>
      <span
        className={`font-mono text-[18px] font-semibold leading-tight ${
          highlight ? "text-ok" : accent ? "text-accent" : "text-ink"
        }`}
      >
        {value}
      </span>
    </Tag>
  );
}

function OverlayPathChip({
  label,
  path,
  onCopy,
}: {
  label: string;
  path: string;
  onCopy: (text: string) => void;
}) {
  return (
    <div className="flex items-center justify-between gap-2 px-3 py-1.5 rounded-[7px] bg-subtle border border-line min-w-0">
      <div className="flex items-center gap-2 min-w-0">
        <span className="text-[11px] font-medium text-faint shrink-0">
          {label}
        </span>
        <span
          className="font-mono text-[11.5px] text-muted truncate"
          title={path}
        >
          {path}
        </span>
      </div>
      <IconButton
        subtle
        onClick={() => onCopy(path)}
        title={path}
        aria-label={label}
      >
        <Copy className="w-3 h-3" />
      </IconButton>
    </div>
  );
}
