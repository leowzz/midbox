import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Download,
  ExternalLink,
  Globe,
  Loader2,
  Search,
  Sparkles,
  Wrench,
} from "lucide-react";
import { Button, EmptyState } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type {
  SqlExtensionMutateResult,
  SqlInspectFn,
  SqlRemoteCatalogResult,
  SqlRemoteExtensionEntry,
} from "../types";

type CategoryFilter = "all" | "vector" | "index" | "ops" | "types" | "analytics";

interface RemoteCatalogPanelProps {
  running: boolean;
  activeDb: string;
  scopeKey: string;
  initialQuery?: string;
  pgVersion: string;
  inspect: SqlInspectFn;
  onInstalled: (res: SqlExtensionMutateResult, entry: SqlRemoteExtensionEntry) => Promise<void>;
  onToast: (message: string, isError?: boolean) => void;
}

export function RemoteCatalogPanel({
  running,
  activeDb,
  scopeKey,
  initialQuery = "",
  pgVersion,
  inspect,
  onInstalled,
  onToast,
}: RemoteCatalogPanelProps) {
  const wt = useScopedT(sqlMessages);

  const [query, setQuery] = useState(initialQuery);
  const [category, setCategory] = useState<CategoryFilter>("all");
  const [catalog, setCatalog] = useState<SqlRemoteCatalogResult | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [installingName, setInstallingName] = useState<string | null>(null);

  const reqRef = useRef(0);

  useEffect(() => {
    setQuery(initialQuery);
    if (initialQuery.trim()) setCategory("all");
  }, [initialQuery]);

  const fetchCatalog = useCallback(
    async (q: string) => {
      const reqId = ++reqRef.current;
      setLoading(true);
      setError(null);
      try {
        const trimmed = q.trim();
        const res = await inspect<SqlRemoteCatalogResult>("extensions.catalog", {
          q: trimmed,
          remote: trimmed.length > 0,
        });
        if (reqId !== reqRef.current) return;
        setCatalog(res);
      } catch (err) {
        if (reqId !== reqRef.current) return;
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (reqId === reqRef.current) setLoading(false);
      }
    },
    [inspect],
  );

  useEffect(() => {
    const timer = window.setTimeout(() => {
      void fetchCatalog(query);
    }, query.trim() ? 260 : 0);
    return () => window.clearTimeout(timer);
  }, [fetchCatalog, query, scopeKey]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    void fetchCatalog(query);
  };

  const handleInstall = async (entry: SqlRemoteExtensionEntry) => {
    if (installingName || !entry.installable) return;
    setInstallingName(entry.name);
    try {
      const res = await inspect<SqlExtensionMutateResult>("extensions.install", {
        name: entry.name,
        dist: entry.dist || undefined,
        ext_version: entry.version || undefined,
        database: running ? activeDb : undefined,
        enable: running,
      });
      await onInstalled(res, entry);
      await fetchCatalog(query);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setInstallingName(null);
    }
  };

  const items = useMemo(() => {
    const list = catalog?.items || [];
    if (query.trim() || category === "all") return list;
    return list.filter((item) => item.category === category);
  }, [catalog, category, query]);

  const categories: { id: CategoryFilter; label: string }[] = [
    { id: "all", label: wt("ext.catalogCatAll") },
    { id: "vector", label: wt("ext.catalogCatVector") },
    { id: "index", label: wt("ext.catalogCatIndex") },
    { id: "ops", label: wt("ext.catalogCatOps") },
    { id: "types", label: wt("ext.catalogCatTypes") },
    { id: "analytics", label: wt("ext.catalogCatAnalytics") },
  ];

  return (
    <div className="flex flex-col gap-3.5">
      {/* Search Bar */}
      <form
        onSubmit={handleSubmit}
        className="flex items-center gap-2 flex-wrap"
      >
        <div className="relative flex-1 min-w-[240px]">
          <Search className="w-3.5 h-3.5 text-faint absolute left-2.5 top-1/2 -translate-y-1/2 pointer-events-none" />
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={wt("ext.catalogSearchPlaceholder")}
            className="field-input w-full !pl-8 h-8 text-[12.5px]"
          />
        </div>
        <Button type="submit" size="sm" disabled={loading}>
          {loading ? (
            <Loader2 className="w-3.5 h-3.5 animate-spin" />
          ) : (
            <Globe className="w-3.5 h-3.5" />
          )}
          <span>{wt("ext.catalogSearchBtn")}</span>
        </Button>
      </form>

      {/* Category Pills (when browsing curated catalog) */}
      {!query.trim() && (
        <div className="flex items-center gap-1 flex-wrap">
          {categories.map((cat) => {
            const active = category === cat.id;
            return (
              <button
                key={cat.id}
                type="button"
                onClick={() => setCategory(cat.id)}
                className={`inline-flex items-center h-7 px-2.5 rounded-[6px] text-[12px] font-medium border transition-colors cursor-pointer ${
                  active
                    ? "bg-ink text-surface border-ink"
                    : "bg-surface text-muted border-line hover:text-ink hover:border-line-strong"
                }`}
              >
                {cat.label}
              </button>
            );
          })}
        </div>
      )}

      {/* PGXS Environment Warning */}
      {catalog && !catalog.pgxs_available && catalog.pgxs_hint && (
        <div className="flex items-center gap-2 px-3.5 py-2.5 rounded-[8px] bg-warn-bg border border-warn-border text-[12px] text-warn">
          <AlertTriangle className="w-4 h-4 shrink-0" />
          <span>{wt("ext.catalogPgxsWarn", { hint: catalog.pgxs_hint })}</span>
        </div>
      )}

      {/* PGXN Network Warning */}
      {catalog?.pgxn_error && (
        <div className="flex items-center gap-2 px-3.5 py-2.5 rounded-[8px] bg-subtle border border-line text-[12px] text-muted">
          <AlertTriangle className="w-4 h-4 text-warn shrink-0" />
          <span>{wt("ext.catalogPgxnWarn", { err: catalog.pgxn_error })}</span>
        </div>
      )}

      {error && (
        <div className="px-3.5 py-2.5 rounded-[8px] bg-err-bg border border-err-border text-err text-[12.5px] break-words">
          {error}
        </div>
      )}

      {/* Results List */}
      {loading && !catalog ? (
        <div className="flex items-center justify-center py-14 text-muted text-[13px] gap-2">
          <Loader2 className="w-4 h-4 animate-spin" />
          <span>{wt("ext.viewCatalog")}</span>
        </div>
      ) : items.length === 0 ? (
        <div className="rounded-[10px] border border-line bg-surface py-10">
          <EmptyState
            icon={<Globe className="w-5 h-5" />}
            title={wt("ext.catalogEmptyTitle")}
            description={wt("ext.catalogEmptyDesc")}
          />
        </div>
      ) : (
        <div className="rounded-[10px] border border-line bg-surface overflow-hidden divide-y divide-line">
          {items.map((item) => {
            const isInstalling = installingName === item.name;
            const title = item.display_name || item.name;
            const showControlAlias =
              item.display_name &&
              item.display_name.toLowerCase() !== item.name.toLowerCase();

            return (
              <div
                key={`${item.source}-${item.name}`}
                className="flex items-start justify-between gap-4 px-4 py-3 hover:bg-hover/50 transition-colors"
              >
                <div className="min-w-0 flex-1">
                  <div className="flex items-center gap-1.5 flex-wrap">
                    <span className="font-mono text-[13px] font-semibold text-ink">
                      {title}
                    </span>
                    {showControlAlias && (
                      <span className="font-mono text-[11px] text-faint">
                        ({item.name})
                      </span>
                    )}
                    {item.version && (
                      <span className="font-mono text-[11px] text-muted">
                        v{item.version}
                      </span>
                    )}
                    <span
                      className={`inline-flex items-center gap-1 h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium border ${
                        item.source === "curated"
                          ? "bg-accent-soft text-accent border-accent/25"
                          : "bg-subtle text-muted border-line"
                      }`}
                    >
                      {item.source === "curated" ? (
                        <Sparkles className="w-2.5 h-2.5" />
                      ) : (
                        <Globe className="w-2.5 h-2.5" />
                      )}
                      <span>
                        {item.source === "curated"
                          ? wt("ext.catalogBadgeCurated")
                          : wt("ext.catalogBadgePgxn")}
                      </span>
                    </span>
                    <span className="inline-flex items-center gap-1 h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium bg-subtle text-muted border border-line">
                      {item.install_method === "pgxs" && (
                        <Wrench className="w-2.5 h-2.5" />
                      )}
                      <span>
                        {item.install_method === "prebuilt"
                          ? wt("ext.catalogMethodPrebuilt")
                          : item.install_method === "pgxs"
                            ? wt("ext.catalogMethodPgxs")
                            : wt("ext.catalogMethodUnavailable")}
                      </span>
                    </span>
                    {item.requires_preload && item.preload_library && (
                      <span className="inline-flex items-center h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium bg-warn-bg text-warn border border-warn-border">
                        {wt("ext.catalogNeedsPreload", {
                          lib: item.preload_library,
                        })}
                      </span>
                    )}
                    {item.homepage && (
                      <a
                        href={item.homepage}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex items-center text-faint hover:text-ink transition-colors"
                        title={item.homepage}
                      >
                        <ExternalLink className="w-3 h-3" />
                      </a>
                    )}
                  </div>
                  {item.summary && (
                    <p className="text-[12px] text-muted mt-1 leading-snug">
                      {item.summary}
                    </p>
                  )}
                </div>

                <div className="shrink-0 flex items-center gap-2 pt-0.5">
                  {item.installed ? (
                    <span className="inline-flex items-center gap-1 h-7 px-2.5 rounded-[6px] text-[12px] font-medium bg-ok-bg text-ok border border-ok-border">
                      <CheckCircle2 className="w-3.5 h-3.5" />
                      <span>{wt("ext.catalogInstalled")}</span>
                    </span>
                  ) : (
                    <Button
                      size="sm"
                      variant={item.installable ? "primary" : "default"}
                      disabled={!item.installable || Boolean(installingName)}
                      title={
                        !item.installable
                          ? catalog?.pgxs_hint || `PG ${pgVersion}`
                          : undefined
                      }
                      onClick={() => void handleInstall(item)}
                    >
                      {isInstalling ? (
                        <Loader2 className="w-3.5 h-3.5 animate-spin" />
                      ) : (
                        <Download className="w-3.5 h-3.5" />
                      )}
                      <span>
                        {isInstalling
                          ? wt("ext.catalogInstalling")
                          : item.installable
                            ? wt("ext.catalogInstallBtn")
                            : wt("ext.catalogMethodUnavailable")}
                      </span>
                    </Button>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
