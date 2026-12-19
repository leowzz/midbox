import { FolderCog, Loader2, Play, RefreshCw, Rocket, RotateCw, SlidersHorizontal, Square } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { OverviewResponse, ProjectSummary, ServiceSnapshot, StartupAction } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { AddrChip, Button, IconButton, StatusPill } from "@/components/ui";
import { StartupProgressCard } from "@/components/workbench";
import { useI18n } from "@/i18n";

interface OverviewPageProps {
  overview: OverviewResponse | null;
  activeProject: string;
  projects: ProjectSummary[];
  services: ServiceSnapshot[];
  onRefresh: () => void;
  onCopy: (text: string) => void;
  onOpenWorkbench: (type: string, tab?: string) => void;
  onManageNamespaces: () => void;
  onConfigure: (svc: ServiceSnapshot) => void;
  onServiceAction: (type: string, action: "start" | "stop" | "restart") => void;
  onStartupControl?: (type: string, action: StartupAction) => Promise<void>;
  onBulkAction: (action: "start-all" | "stop-all") => void;
  bulkBusy?: "start-all" | "stop-all" | null;
}

export function OverviewPage({
  overview,
  activeProject,
  projects,
  services,
  onRefresh,
  onCopy,
  onOpenWorkbench,
  onManageNamespaces,
  onConfigure,
  onServiceAction,
  onStartupControl,
  onBulkAction,
  bulkBusy = null,
}: OverviewPageProps) {
  const { t } = useI18n();
  const runningInNs = services.filter((s) => s.state === "running").length;
  const activeInNs = services.filter(
    (s) => s.state === "running" || s.state === "starting",
  ).length;
  const otherRunning = projects
    .filter((p) => p.name !== activeProject)
    .reduce((sum, p) => sum + (p.running_count || 0), 0);
  const allRunning = services.length > 0 && activeInNs === services.length;
  const noneRunning = activeInNs === 0;
  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-[26px]">
      <div className="w-full max-w-[1120px] mx-auto flex flex-col gap-5">
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex items-center gap-2.5 flex-wrap">
            <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">
              {t("overview.title")}
            </h1>
            <button
              type="button"
              onClick={onManageNamespaces}
              title={
                overview?.namespace_config_path
                  ? t("overview.manageNsWithPath", { path: overview.namespace_config_path })
                  : t("nav.manageNamespaces")
              }
              className="inline-flex items-center gap-1.5 text-[11.5px] font-mono px-2.5 py-0.5 rounded-full bg-surface border border-line text-muted hover:text-ink hover:border-line-strong shadow-xs cursor-pointer transition-colors"
            >
              <FolderCog className="w-3 h-3" />
              <span>ns:{activeProject}</span>
            </button>
          </div>
          <div className="flex items-center gap-2 flex-wrap">
            <Button
              variant="primary"
              disabled={bulkBusy !== null || allRunning || services.length === 0}
              onClick={() => onBulkAction("start-all")}
              title={t("overview.startAllTitle", { project: activeProject })}
            >
              <Play className="w-3.5 h-3.5 fill-current" />
              <span>{bulkBusy === "start-all" ? t("overview.startingAll") : t("overview.startAll")}</span>
            </Button>
            <Button
              variant="danger"
              disabled={bulkBusy !== null || noneRunning}
              onClick={() => onBulkAction("stop-all")}
              title={t("overview.stopAllTitle", { project: activeProject })}
            >
              <Square className="w-3 h-3 fill-current" />
              <span>{bulkBusy === "stop-all" ? t("overview.stoppingAll") : t("overview.stopAll")}</span>
            </Button>
            <Button onClick={onRefresh}>
              <RefreshCw className="w-3.5 h-3.5" />
              <span>{t("common.refresh")}</span>
            </Button>
          </div>
        </div>

        <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 tnum">
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col gap-1">
            <span className="text-[11.5px] text-muted font-medium">{t("overview.running")}</span>
            <div className="flex items-baseline gap-2 flex-wrap">
              <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono">
                {services.length > 0 ? `${runningInNs} / ${services.length}` : overview ? `${overview.running_count} / ${overview.total_services}` : "0 / 0"}
              </strong>
              {otherRunning > 0 && (
                <button
                  type="button"
                  onClick={onManageNamespaces}
                  className="text-[11px] font-mono text-muted hover:text-ink underline decoration-dotted bg-transparent border-0 p-0 cursor-pointer"
                  title={t("overview.otherRunningTitle")}
                >
                  {t("overview.otherRunning", { count: otherRunning })}
                </button>
              )}
            </div>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col gap-1">
            <span className="text-[11.5px] text-muted font-medium">{t("common.throughput")}</span>
            <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono flex items-baseline gap-1.5">
              <span>{overview ? Math.round(overview.ops_per_sec).toLocaleString() : "0"}</span>
              <span className="text-[11.5px] font-normal text-muted">ops/s</span>
            </strong>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col gap-1">
            <span className="text-[11.5px] text-muted font-medium">{t("common.connections")}</span>
            <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono">
              {overview ? overview.connections : 0}
            </strong>
          </div>
          <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col gap-1">
            <span className="text-[11.5px] text-muted font-medium">
              {t("overview.processMemory")}
            </span>
            <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono">
              {overview ? `${overview.memory_mb.toFixed(1)} MB` : "0 MB"}
            </strong>
          </div>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-[repeat(auto-fill,minmax(340px,1fr))] gap-3.5">
          {services.map((s) => {
            const running = s.state === "running";
            const addr = `${s.host}:${s.port}`;
            return (
              <div
                key={s.meta.type}
                className="bg-surface border border-line rounded-[12px] p-[18px] flex flex-col gap-3.5 shadow-sm transition-all hover:border-line-strong hover:shadow-md"
              >
                <div className="flex items-start justify-between gap-3">
                  <button
                    type="button"
                    onClick={() => onOpenWorkbench(s.meta.type)}
                    className="flex items-center gap-3 min-w-0 bg-transparent border-0 p-0 text-left cursor-pointer group"
                  >
                    <div className="w-9 h-9 rounded-[9px] bg-subtle border border-line grid place-items-center shrink-0 text-ink group-hover:border-line-strong transition-colors">
                      <EngineLogo type={s.meta.type} size={22} />
                    </div>
                    <div className="min-w-0">
                      <div className="text-[15px] font-semibold tracking-[-0.015em] text-ink truncate">
                        {s.meta.display_name}
                      </div>
                      <div className="text-[12px] text-muted mt-0.5 truncate">
                        {s.meta.protocol} · {s.meta.engine}
                      </div>
                    </div>
                  </button>
                  <StatusPill state={s.state} />
                </div>

                <div className="grid grid-cols-3 gap-2.5 bg-subtle border border-line rounded-[8px] px-3 py-2.5 tnum">
                  <div>
                    <div className="text-[11px] text-faint">{t("common.items")}</div>
                    <div className="text-[13.5px] font-semibold font-mono mt-0.5">
                      {running ? s.metrics.item_count.toLocaleString() : "—"}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">{t("common.opsPerSec")}</div>
                    <div className="text-[13.5px] font-semibold font-mono mt-0.5">
                      {running ? Math.round(s.metrics.ops_per_sec).toLocaleString() : "—"}
                    </div>
                  </div>
                  <div>
                    <div className="text-[11px] text-faint">{t("common.storage")}</div>
                    <div className="text-[13.5px] font-semibold font-mono mt-0.5">
                      {formatBytes(s.metrics.storage_bytes)}
                    </div>
                  </div>
                </div>

                {!running && (s.state === "starting" || Boolean(s.startup_progress)) && (
                  <StartupProgressCard
                    service={s}
                    variant="mini"
                    onCopy={onCopy}
                    onStartupControl={onStartupControl}
                  />
                )}

                {s.last_error && (
                  <div className="text-[12px] text-err bg-err-soft px-2.5 py-2 rounded-[7px] font-mono break-words flex items-center justify-between gap-2">
                    <span className="min-w-0 leading-snug">{s.last_error}</span>
                    {/already in use|port/i.test(s.last_error) && (
                      <Button
                        size="xs"
                        onClick={() => onConfigure(s)}
                        className="shrink-0 font-sans"
                      >
                        {t("common.changePort")}
                      </Button>
                    )}
                  </div>
                )}

                <div className="mt-auto pt-0.5 flex items-center justify-between gap-2 flex-wrap">
                  <AddrChip addr={addr} onCopy={onCopy} />
                  <div className="flex items-center gap-1.5 ml-auto">
                    <IconButton
                      subtle
                      onClick={() => onConfigure(s)}
                      title={t("common.configure")}
                      aria-label={t("common.configure")}
                    >
                      <SlidersHorizontal className="w-3.5 h-3.5" />
                    </IconButton>
                    {running && (
                      <IconButton
                        subtle
                        onClick={() => onServiceAction(s.meta.type, "restart")}
                        title={t("common.restart")}
                        aria-label={t("common.restart")}
                      >
                        <RotateCw className="w-3.5 h-3.5" />
                      </IconButton>
                    )}
                    <Button
                      size="sm"
                      onClick={() => onOpenWorkbench(s.meta.type, "runtime")}
                      title={t("overview.quickStartTitle")}
                    >
                      <Rocket className="w-3.5 h-3.5" />
                      <span>{t("common.quickStart")}</span>
                    </Button>
                    {running && (
                      <Button size="sm" onClick={() => onOpenWorkbench(s.meta.type)}>
                        {t("common.open")}
                      </Button>
                    )}
                    {running ? (
                      <Button
                        size="sm"
                        variant="danger"
                        onClick={() => onServiceAction(s.meta.type, "stop")}
                      >
                        {t("common.stop")}
                      </Button>
                    ) : (
                      <Button
                        size="sm"
                        variant="primary"
                        disabled={s.state === "starting"}
                        onClick={() => onServiceAction(s.meta.type, "start")}
                      >
                        {s.state === "starting" && <Loader2 className="w-3 h-3 animate-spin" />}
                        <span>
                          {s.state === "starting" ? t("wb.startingBtn") : t("common.start")}
                        </span>
                      </Button>
                    )}
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
