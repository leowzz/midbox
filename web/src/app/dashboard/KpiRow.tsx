import type { OverviewResponse } from "@/api/types";
import { useI18n } from "@/i18n";
import { MiniSparkline } from "./TrendCharts";
import type { DashboardSeries, DashboardTotals } from "./types";
import { formatRate } from "./utils";

export function DashboardKpiRow({
  memSeries,
  goroutineSeries,
  runningSeries,
  memLatest,
  goroutinesLatest,
  runningInNs,
  totalInNs,
  activeProject,
  totals,
  overview,
  totalOpsPerSec,
  totalOps,
  totalErrors,
}: {
  memSeries?: DashboardSeries;
  goroutineSeries?: DashboardSeries;
  runningSeries?: DashboardSeries;
  memLatest: number;
  goroutinesLatest: number;
  runningInNs: number;
  totalInNs: number;
  activeProject: string;
  totals?: DashboardTotals;
  overview: OverviewResponse | null;
  totalOpsPerSec: number;
  totalOps: number;
  totalErrors: number;
}) {
  const { t } = useI18n();

  return (
    <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 tnum">
      {/* 1. Process Memory */}
      <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
        <div className="flex flex-col gap-1 min-w-0">
          <span className="text-[11.5px] text-muted font-medium">
            {t("dashboard.processMemory")}
          </span>
          <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink whitespace-nowrap">
            {memLatest.toFixed(1)}{" "}
            <span className="text-[11.5px] font-normal text-muted">MB</span>
          </strong>
          <span className="text-[11px] font-mono text-faint">
            {memSeries && memSeries.points.length > 0
              ? t("dashboard.minMax", {
                  min: memSeries.min.toFixed(1),
                  max: memSeries.max.toFixed(1),
                })
              : t("dashboard.waitingScrape")}
          </span>
        </div>
        <MiniSparkline points={memSeries?.points ?? []} stroke="var(--accent)" />
      </div>

      {/* 2. Goroutines */}
      <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
        <div className="flex flex-col gap-1 min-w-0">
          <span className="text-[11.5px] text-muted font-medium">
            {t("dashboard.goroutines")}
          </span>
          <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink">
            {goroutineSeries && goroutineSeries.points.length > 0
              ? goroutinesLatest.toLocaleString()
              : "—"}
          </strong>
          <span className="text-[11px] font-mono text-faint">
            {goroutineSeries && goroutineSeries.points.length > 0
              ? t("dashboard.minMax", {
                  min: Math.round(goroutineSeries.min),
                  max: Math.round(goroutineSeries.max),
                })
              : t("dashboard.waitingScrape")}
          </span>
        </div>
        <MiniSparkline points={goroutineSeries?.points ?? []} stroke="var(--engine-otlp)" />
      </div>

      {/* 3. Active Engines */}
      <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex items-center justify-between gap-3">
        <div className="flex flex-col gap-1 min-w-0">
          <span className="text-[11.5px] text-muted font-medium">
            {t("dashboard.activeEngines")}
          </span>
          <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink">
            {runningInNs} / {totalInNs}
          </strong>
          <span className="text-[11px] font-mono text-faint truncate">
            ns:{activeProject}
            {totals ? ` · ${t("dashboard.scrapedCount", { count: totals.running_services })}` : ""}
          </span>
        </div>
        <MiniSparkline points={runningSeries?.points ?? []} stroke="var(--green-dot)" />
      </div>

      {/* 4. Throughput & Errors */}
      <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs flex flex-col justify-between gap-1.5">
        <div className="flex items-center justify-between gap-2">
          <span className="text-[11.5px] text-muted font-medium">
            {t("dashboard.throughputAndErrors")}
          </span>
          <span
            className={`text-[10.5px] font-mono font-semibold px-2 py-[1px] rounded-full ${
              totalErrors > 0 ? "bg-err-soft text-err" : "bg-subtle text-muted"
            }`}
          >
            {t("dashboard.errorCount", { count: Math.round(totalErrors).toLocaleString() })}
          </span>
        </div>
        <strong className="text-[20px] font-semibold tracking-[-0.025em] font-mono text-ink flex items-baseline gap-1.5">
          <span>{formatRate(totalOpsPerSec)}</span>
          <span className="text-[11.5px] font-normal text-muted">ops/s</span>
        </strong>
        <span className="text-[11px] font-mono text-faint">
          {t("dashboard.totalOpsAndConns", {
            ops: Math.round(totalOps).toLocaleString(),
            conns: Math.round(totals?.total_connections ?? overview?.connections ?? 0),
          })}
        </span>
      </div>
    </div>
  );
}
