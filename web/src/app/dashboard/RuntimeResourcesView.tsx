import { ArrowUpRight } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { StatusDot } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { dashboardRuntimeMessages } from "@/i18n/messages/dashboard_runtime";
import { getEngineVisual } from "@/workbenches/theme";
import { AreaTrendChart, MiniSparkline } from "./TrendCharts";
import type { DashboardSeries, DashboardServiceEntry } from "./types";
import { formatAxisValue, serviceEntryKey } from "./utils";

export function RuntimeResourcesView({
  memSeries,
  goroutineSeries,
  managedMemSeries,
  managedCpuSeries,
  managedMemBytes,
  managedCpuPct,
  managedProcs,
  monitoredServices,
  serviceMap,
  isWarming,
  onOpenService,
}: {
  memSeries?: DashboardSeries;
  goroutineSeries?: DashboardSeries;
  managedMemSeries?: DashboardSeries;
  managedCpuSeries?: DashboardSeries;
  managedMemBytes: number;
  managedCpuPct: number;
  managedProcs: number;
  monitoredServices: DashboardServiceEntry[];
  serviceMap: Map<string, ServiceSnapshot>;
  isWarming: boolean;
  onOpenService: (type: string, tab?: string) => void;
}) {
  const { t } = useI18n();
  const rt = useScopedT(dashboardRuntimeMessages);

  const managedEntries = monitoredServices.filter(
    (s) => (s.memory_bytes ?? 0) > 0 || (s.processes ?? 0) > 0 || (s.cpu_percent ?? 0) > 0,
  );
  const hasManagedData =
    managedEntries.length > 0 ||
    managedMemBytes > 0 ||
    managedProcs > 0 ||
    (managedMemSeries?.points.length ?? 0) > 0;

  return (
    <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
      {/* Left: MidBox Host Go Process */}
      <section className="bg-surface border border-line rounded-[12px] p-4 shadow-xs flex flex-col gap-3.5 min-w-0">
        <div className="flex items-center justify-between gap-2">
          <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
            {t("dashboard.hostProcess")}
          </h2>
          <span className="text-[11px] font-mono text-faint tnum">
            {t("dashboard.samplesCount", { count: memSeries?.points.length ?? 0 })}
          </span>
        </div>

        <AreaTrendChart
          title={t("dashboard.memoryAllocChart")}
          points={memSeries?.points ?? []}
          formatVal={(v) => `${v.toFixed(2)} MB`}
          formatAxis={(v) => formatAxisValue(v, "mb")}
          stroke="var(--accent)"
          warming={isWarming}
          zeroBaseline
        />

        <AreaTrendChart
          title={t("dashboard.goroutines")}
          points={goroutineSeries?.points ?? []}
          formatVal={(v) => `${Math.round(v).toLocaleString()}`}
          formatAxis={(v) => formatAxisValue(v, "count")}
          stroke="var(--engine-otlp)"
          warming={isWarming}
          integer
        />
      </section>

      {/* Right: Managed Native Runtime Child Processes */}
      <section className="bg-surface border border-line rounded-[12px] p-4 shadow-xs flex flex-col gap-3.5 min-w-0">
        <div className="flex items-center justify-between gap-2">
          <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
            {rt("runtime.managedSection")}
          </h2>
          <span className="text-[11px] font-mono text-faint tnum">
            {t("dashboard.samplesCount", { count: managedMemSeries?.points.length ?? 0 })}
          </span>
        </div>

        {!hasManagedData ? (
          <div className="flex-1 min-h-[240px] rounded-[8px] border border-line bg-subtle px-5 py-8 grid place-items-center text-center text-[12.5px] text-muted leading-relaxed">
            {rt("runtime.managedEmpty")}
          </div>
        ) : (
          <>
            <div className="grid grid-cols-3 gap-2.5 tnum">
              <div className="rounded-[8px] border border-line bg-subtle px-3 py-2.5">
                <div className="text-[11px] text-faint">{rt("runtime.totalRss")}</div>
                <div className="text-[15px] font-semibold font-mono text-ink mt-0.5">
                  {formatBytes(managedMemBytes)}
                </div>
              </div>
              <div className="rounded-[8px] border border-line bg-subtle px-3 py-2.5">
                <div className="text-[11px] text-faint">{rt("runtime.totalCpu")}</div>
                <div className="text-[15px] font-semibold font-mono text-ink mt-0.5">
                  {managedCpuPct.toFixed(1)}%
                </div>
              </div>
              <div className="rounded-[8px] border border-line bg-subtle px-3 py-2.5">
                <div className="text-[11px] text-faint">{rt("runtime.totalProcs")}</div>
                <div className="text-[15px] font-semibold font-mono text-ink mt-0.5">
                  {Math.round(managedProcs)}
                </div>
              </div>
            </div>

            <AreaTrendChart
              title={rt("chart.managedMemory")}
              points={managedMemSeries?.points ?? []}
              formatVal={(v) => `${v.toFixed(1)} MB`}
              formatAxis={(v) => formatAxisValue(v, "mb")}
              stroke="var(--engine-postgres)"
              warming={isWarming}
              zeroBaseline
            />

            <AreaTrendChart
              title={rt("chart.managedCpu")}
              points={managedCpuSeries?.points ?? []}
              formatVal={(v) => `${v.toFixed(1)}%`}
              formatAxis={(v) => formatAxisValue(v, "cpu_percent")}
              stroke="var(--engine-kafka)"
              warming={isWarming}
              zeroBaseline
            />

            {managedEntries.length > 0 && (
              <div className="flex flex-col gap-1.5">
                {managedEntries.map((entry) => {
                  const snap = serviceMap.get(entry.service);
                  const vis = getEngineVisual(entry.service);
                  const name = vis.navLabel ?? snap?.meta.display_name ?? entry.service;
                  const sparkPoints =
                    entry.series?.memory_bytes && entry.series.memory_bytes.length > 0
                      ? entry.series.memory_bytes
                      : managedEntries.length === 1
                        ? (managedMemSeries?.points ?? [])
                        : [];
                  return (
                    <button
                      key={serviceEntryKey(entry)}
                      type="button"
                      onClick={() => onOpenService(entry.service)}
                      className="w-full flex items-center justify-between gap-3 px-3 py-2 rounded-[8px] border border-line bg-subtle hover:bg-hover transition-colors cursor-pointer text-left tnum"
                    >
                      <span className="flex items-center gap-2 min-w-0">
                        <EngineLogo type={entry.service} size={16} />
                        <span className="text-[12.5px] font-medium text-ink truncate">{name}</span>
                        {snap && <StatusDot state={snap.state} />}
                      </span>
                      <span className="flex items-center gap-3 text-[12px] font-mono text-ink shrink-0">
                        {sparkPoints.length >= 2 && (
                          <MiniSparkline points={sparkPoints} stroke={vis.colorVar} />
                        )}
                        <span>{formatBytes(entry.memory_bytes ?? 0)}</span>
                        <span className="text-muted">{(entry.cpu_percent ?? 0).toFixed(1)}%</span>
                        <span className="text-[11px] text-faint">
                          {rt("table.procsShort", { count: Math.round(entry.processes ?? 0) })}
                        </span>
                        <ArrowUpRight className="w-3.5 h-3.5 text-faint" />
                      </span>
                    </button>
                  );
                })}
              </div>
            )}
          </>
        )}
      </section>
    </div>
  );
}
