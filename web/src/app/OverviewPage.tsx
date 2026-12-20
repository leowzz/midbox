import { useState } from "react";
import { AlertTriangle, ClipboardCheck, FolderCog, Loader2, Play, RefreshCw, Square } from "lucide-react";
import type { OverviewResponse, ProjectSummary, ServiceSnapshot } from "@/api/types";
import { Button, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { overviewMessages } from "@/i18n/messages/overview";
import { ListNotice, ServiceFilter } from "./overview/ServiceFilter";
import { ServiceRows, type PendingAction, type ServiceActions } from "./overview/ServiceRows";
import { serviceGroups, states, type StatusFilter } from "./overview/filters";
import { allServices, isFiltered, type OverviewFilter } from "./overview/useOverviewControls";

interface OverviewPageProps extends ServiceActions {
  overview: OverviewResponse | null;
  activeProject: string;
  projects: ProjectSummary[];
  services: ServiceSnapshot[];
  serviceLoad: "loading" | "ready" | "failed";
  onRefresh: () => Promise<void>;
  onReadiness: () => void;
  onManageNamespaces: () => void;
  onBulkAction: (action: "start-all" | "stop-all") => void;
  bulkBusy?: "start-all" | "stop-all" | null;
  canStartAll: boolean;
  canStopAll: boolean;
  filter: OverviewFilter;
  onFilter: (filter: OverviewFilter) => void;
  pending: ReadonlyMap<string, PendingAction>;
}

export function OverviewPage(props: OverviewPageProps) {
  // A refresh indicator belongs to a single namespace.
  return <NamespaceOverview key={props.activeProject} {...props} />;
}

function NamespaceOverview({
  activeProject, projects, overview, services, serviceLoad, bulkBusy, onRefresh, onManageNamespaces,
  filter, onFilter, pending, canStartAll, canStopAll,
  onReadiness, onBulkAction, onServiceAction, onStartupControl, onConfigure, onCopy, onOpenWorkbench,
}: OverviewPageProps) {
  const { t, statusLabel } = useI18n();
  const ot = useScopedT(overviewMessages);
  const { query, status } = filter;
  const [refreshing, setRefreshing] = useState(false);
  const groups = serviceGroups(services, status, query, t);
  const filtered = isFiltered(filter);
  const loading = serviceLoad === "loading";
  const failed = serviceLoad === "failed";
  const current = overview?.active_project === activeProject ? overview : null;
  const count = (state: StatusFilter) => services.filter((s) => state === "all" || s.state === state).length;

  async function refresh() {
    if (refreshing) return;
    setRefreshing(true);
    try {
      await onRefresh();
    } finally {
      setRefreshing(false);
    }
  }

  function reset() {
    onFilter(allServices);
  }

  return (
    <div className="min-h-0 flex-1 overflow-y-auto px-3 py-4 md:px-7 md:py-6">
      <div className="@container mx-auto flex max-w-[1200px] flex-col gap-4 text-ink">
        <header className="flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
          <div className="flex min-w-0 max-w-full items-center gap-2.5">
            <h1 className="m-0 shrink-0 text-xl font-semibold tracking-tight">{t("nav.overview")}</h1>
            <button
              type="button" disabled={!activeProject} onClick={onManageNamespaces}
              title={current?.namespace_config_path
                ? t("overview.manageNsWithPath", { path: current.namespace_config_path })
                : t("nav.manageNamespaces")}
              className="inline-flex min-w-0 cursor-pointer items-center gap-1.5 rounded-md border border-line bg-surface px-2 py-1 text-xs shadow-xs hover:border-line-strong"
            >
              <FolderCog className="size-3.5 shrink-0 text-muted" />
              <span className="sr-only">{t("nav.manageNamespaces")} </span>
              <span className="truncate font-mono">{activeProject || "—"}</span>
            </button>
          </div>
          <div className="flex flex-wrap items-center gap-1.5">
            <Button variant="subtle" size="sm" onClick={onReadiness}>
              <ClipboardCheck className="size-3.5" />{ot("checks")}
            </Button>
            <IconButton onClick={() => void refresh()} disabled={loading || refreshing} aria-label={t("common.refresh")} title={t("common.refresh")}>
              <RefreshCw className={refreshing ? "size-3.5 motion-safe:animate-spin" : "size-3.5"} />
            </IconButton>
            <Button disabled={!canStartAll} onClick={() => onBulkAction("start-all")}
              title={t("overview.startAllTitle", { project: activeProject })}>
              {bulkBusy === "start-all" ? <Loader2 className="size-3.5 motion-safe:animate-spin" /> : <Play className="size-3 fill-current" />}
              {t(bulkBusy === "start-all" ? "overview.startingAll" : "overview.startAll")}
            </Button>
            <Button disabled={!canStopAll} onClick={() => onBulkAction("stop-all")}
              className="enabled:hover:text-err" title={t("overview.stopAllTitle", { project: activeProject })}>
              {bulkBusy === "stop-all" ? <Loader2 className="size-3.5 motion-safe:animate-spin" /> : <Square className="size-3" />}
              {t(bulkBusy === "stop-all" ? "overview.stoppingAll" : "overview.stopAll")}
            </Button>
          </div>
        </header>

        {loading ? <ListNotice text={ot("loading")} loading /> : (
          <>
            {failed && (
              <div role="alert" className="flex flex-wrap items-center gap-2 rounded-lg bg-warn-soft px-3 py-2 text-xs text-warn">
                <AlertTriangle aria-hidden="true" className="size-4" />
                <span className="flex-[1_1_14rem]">{ot("failed")}{services.length > 0 && " · " + ot("stale")}</span>
                <Button size="sm" disabled={refreshing} onClick={() => void refresh()}>{ot("retry")}</Button>
              </div>
            )}
            {!failed && <Summary overview={current} running={count("running")} total={services.length}
              others={projects.filter((p) => p.name !== activeProject).reduce((n, p) => n + p.running_count, 0)}
              onManage={onManageNamespaces} />}
            {!services.length ? !failed && <ListNotice text={ot("empty")} /> : (
              <>
                <ServiceFilter<StatusFilter>
                  query={query} onQuery={(query) => onFilter({ ...filter, query })} label={ot("search")} statusLabel={ot("states")}
                  options={[
                    { id: "all", label: t("common.all"), count: services.length },
                    ...states.map((id) => ({ id, label: statusLabel(id), count: count(id) })),
                  ]}
                  selected={status} onSelect={(status) => onFilter({ ...filter, status })}
                />
                {filtered && groups.length > 0 && (
                  <div className="-my-2 flex flex-wrap items-center gap-2 text-xs text-muted">
                    {ot("filterNote")}<Button variant="subtle" size="xs" onClick={reset}>{ot("reset")}</Button>
                  </div>
                )}
                {!groups.length ? <ListNotice text={ot("noResults")} clear={reset} /> : (
                  <ServiceRows
                    groups={groups} stale={failed} locked={Boolean(bulkBusy)} pending={pending}
                    onCopy={onCopy} onConfigure={onConfigure} onOpenWorkbench={onOpenWorkbench}
                    onServiceAction={onServiceAction} onStartupControl={onStartupControl}
                  />
                )}
              </>
            )}
          </>
        )}
      </div>
    </div>
  );
}

function Summary({
  overview, running, total, others, onManage,
}: {
  overview: OverviewResponse | null;
  running: number;
  total: number;
  others: number;
  onManage: () => void;
}) {
  const { t } = useI18n();
  const items = [
    [t("overview.running"), `${running} / ${total}`],
    [t("common.throughput"), overview ? Math.round(overview.ops_per_sec).toLocaleString() + " ops/s" : "—"],
    [t("common.connections"), overview ? overview.connections.toLocaleString() : "—"],
    [t("overview.processMemory"), overview ? overview.memory_mb.toFixed(1) + " MB" : "—"],
  ];
  return (
    <dl className="m-0 grid grid-cols-2 gap-y-3 border-y border-line py-3 tnum @min-[620px]:grid-cols-4">
      {items.map(([label, value], index) => (
        <div key={label} className="min-w-0 px-2 @min-[620px]:px-4 @min-[620px]:not-first:border-l @min-[620px]:border-line">
          <dt className="text-[11.5px] text-muted">{label}</dt>
          <dd className="m-0 mt-0.5 flex flex-wrap items-baseline gap-x-2">
            <span title={value} className="truncate font-mono text-base font-semibold tracking-tight">{value}</span>
            {!index && others > 0 && (
              <button type="button" onClick={onManage} title={t("overview.otherRunningTitle")}
                className="cursor-pointer text-[11px] text-muted underline decoration-dotted underline-offset-2 hover:text-ink">
                {t("overview.otherRunning", { count: others })}
              </button>
            )}
          </dd>
        </div>
      ))}
    </dl>
  );
}
