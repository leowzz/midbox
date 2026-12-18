import { ArrowUpRight, FileText, GitBranch } from "lucide-react";
import { Button, EngineDot } from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";
import type { DashboardLogRecord, DashboardTotals, DashboardTraceSummary } from "./types";
import {
  formatDurationMs,
  formatTimeShort,
  getLogAttrString,
  severityBadgeClass,
} from "./utils";

export function RecentActivityPanels({
  recentTraces,
  recentLogs,
  totals,
  onOpenTrace,
  onOpenLog,
  onOpenService,
}: {
  recentTraces: DashboardTraceSummary[];
  recentLogs: DashboardLogRecord[];
  totals?: DashboardTotals;
  onOpenTrace: (trace: DashboardTraceSummary) => void;
  onOpenLog: (log: DashboardLogRecord) => void;
  onOpenService: (type: string, tab?: string) => void;
}) {
  const { t } = useI18n();

  return (
    <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
      {/* Left: Recent midbox Traces */}
      <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden flex flex-col min-w-0">
        <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
          <div className="flex items-center gap-2 min-w-0">
            <GitBranch className="w-3.5 h-3.5 text-muted shrink-0" />
            <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink truncate">
              {t("dashboard.recentTraces")}
            </h2>
            <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
              {totals?.midbox_traces ?? recentTraces.length}
            </span>
          </div>
          <Button size="xs" variant="subtle" onClick={() => onOpenService("otlp", "traces")}>
            <span>{t("dashboard.allTraces")}</span>
            <ArrowUpRight className="w-3 h-3" />
          </Button>
        </div>

        {recentTraces.length === 0 ? (
          <div className="px-4 py-8 text-center text-[12.5px] text-faint">
            {t("dashboard.noTraces")}
          </div>
        ) : (
          <div className="divide-y divide-line/70">
            {recentTraces.map((tr) => (
              <button
                key={tr.trace_id}
                type="button"
                onClick={() => onOpenTrace(tr)}
                className="w-full flex items-center justify-between gap-3 px-4 py-2.5 text-left bg-transparent border-0 cursor-pointer hover:bg-hover/70 transition-colors"
              >
                <div className="min-w-0 flex-1 flex items-center gap-2">
                  <span
                    className={`text-[10px] font-mono font-semibold px-1.5 py-[1px] rounded-[4px] shrink-0 ${
                      tr.has_error ? "bg-err-soft text-err" : "bg-ok-soft text-ok"
                    }`}
                  >
                    {tr.status}
                  </span>
                  <span className="font-mono text-[12px] text-ink truncate" title={tr.root_span}>
                    {tr.root_span}
                  </span>
                </div>
                <div className="flex items-center gap-3 shrink-0 font-mono text-[11.5px] tnum text-muted">
                  <span className="text-faint">{tr.span_count}sp</span>
                  <span className="text-ink font-medium w-[58px] text-right">
                    {formatDurationMs(tr.duration_ms)}
                  </span>
                  <span className="text-faint w-[62px] text-right">
                    {formatTimeShort(tr.start_time_unix_nano)}
                  </span>
                </div>
              </button>
            ))}
          </div>
        )}
      </section>

      {/* Right: Recent midbox Logs */}
      <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden flex flex-col min-w-0">
        <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
          <div className="flex items-center gap-2 min-w-0">
            <FileText className="w-3.5 h-3.5 text-muted shrink-0" />
            <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink truncate">
              {t("dashboard.recentLogs")}
            </h2>
            <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
              {totals?.midbox_logs ?? recentLogs.length}
            </span>
          </div>
          <Button size="xs" variant="subtle" onClick={() => onOpenService("otlp", "logs")}>
            <span>{t("dashboard.allLogs")}</span>
            <ArrowUpRight className="w-3 h-3" />
          </Button>
        </div>

        {recentLogs.length === 0 ? (
          <div className="px-4 py-8 text-center text-[12.5px] text-faint">
            {t("dashboard.noLogs")}
          </div>
        ) : (
          <div className="divide-y divide-line/70">
            {recentLogs.map((log, idx) => {
              const midboxSvc = getLogAttrString(log, "midbox.service");
              const midboxEvent = getLogAttrString(log, "midbox.event");
              const svcVis = midboxSvc ? getEngineVisual(midboxSvc) : null;
              return (
                <button
                  key={`${log.time_unix_nano}-${idx}`}
                  type="button"
                  onClick={() => onOpenLog(log)}
                  className="w-full flex items-center justify-between gap-3 px-4 py-2.5 text-left bg-transparent border-0 cursor-pointer hover:bg-hover/70 transition-colors"
                >
                  <div className="min-w-0 flex-1 flex items-center gap-1.5">
                    <span
                      className={`text-[10px] font-mono font-semibold px-1.5 py-[1px] rounded-[4px] shrink-0 ${severityBadgeClass(log.severity_text)}`}
                    >
                      {log.severity_text || "INFO"}
                    </span>
                    {midboxSvc && svcVis && (
                      <span
                        className="inline-flex items-center gap-1 text-[10px] font-mono font-medium px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line text-muted shrink-0"
                        title={midboxEvent ? `${midboxSvc} · ${midboxEvent}` : midboxSvc}
                      >
                        <EngineDot colorVar={svcVis.colorVar} size={5} />
                        <span>{midboxSvc}</span>
                      </span>
                    )}
                    {midboxEvent && (
                      <span
                        className="hidden sm:inline-block font-mono text-[10.5px] text-faint shrink-0 max-w-[150px] truncate"
                        title={midboxEvent}
                      >
                        {midboxEvent}
                      </span>
                    )}
                    <span className="font-mono text-[12px] text-ink truncate" title={log.body}>
                      {log.body}
                    </span>
                  </div>
                  <span className="font-mono text-[11.5px] tnum text-faint shrink-0">
                    {formatTimeShort(log.time_unix_nano)}
                  </span>
                </button>
              );
            })}
          </div>
        )}
      </section>
    </div>
  );
}
