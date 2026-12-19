import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowUpRight,
  Loader2,
  Play,
  RefreshCw,
  SlidersHorizontal,
} from "lucide-react";
import { api } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import {
  Button,
  SegmentedTabs,
  StatusPill,
} from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { dashboardRuntimeMessages } from "@/i18n/messages/dashboard_runtime";
import { getEngineVisual } from "@/workbenches/theme";
import { OtlpStoppedGuard, SelfMonitorDisabledGuard } from "./dashboard/GuardStates";
import { LogInspectorDrawer, TraceInspectorDrawer } from "./dashboard/InspectorDrawers";
import { DashboardKpiRow } from "./dashboard/KpiRow";
import { MiddlewareTelemetryTable } from "./dashboard/MiddlewareTelemetryTable";
import { MultiEngineTrendChart } from "./dashboard/MultiEngineTrendChart";
import { RecentActivityPanels } from "./dashboard/RecentActivityPanels";
import { AreaTrendChart } from "./dashboard/TrendCharts";
import type {
  DashboardLogRecord,
  DashboardPageProps,
  DashboardTraceDetail,
  DashboardTraceSummary,
  EngineChartSeries,
  EngineMetricKey,
  SelfDashboardResponse,
  TimeWindowKey,
} from "./dashboard/types";
import { formatAxisValue, formatRetentionHours, serviceEntryKey } from "./dashboard/utils";

export function DashboardPage({
  overview,
  activeProject,
  services,
  onRefreshAll,
  onOpenService,
  onConfigure,
  onCopy,
  onToast,
}: DashboardPageProps) {
  const { t } = useI18n();
  const rt = useScopedT(dashboardRuntimeMessages);
  const engineMetricTabs = useMemo<Array<{ id: EngineMetricKey; label: string }>>(
    () => [
      { id: "ops_per_sec", label: t("dashboard.metricOps") },
      { id: "memory_bytes", label: rt("metric.memory") },
      { id: "cpu_percent", label: rt("metric.cpu") },
      { id: "storage_bytes", label: t("dashboard.metricStorage") },
      { id: "items", label: t("dashboard.metricItems") },
      { id: "connections", label: t("dashboard.metricConnections") },
      { id: "errors_total", label: t("dashboard.metricErrors") },
    ],
    [t, rt],
  );
  const timeWindowTabs = useMemo<Array<{ id: TimeWindowKey; label: string }>>(
    () => [
      { id: "15m", label: "15m" },
      { id: "1h", label: "1h" },
      { id: "6h", label: "6h" },
      { id: "24h", label: "24h" },
      { id: "7d", label: "7d" },
      { id: "all", label: t("dashboard.windowAll") },
    ],
    [t],
  );
  const otlp = useMemo(() => services.find((s) => s.meta.type === "otlp") ?? null, [services]);
  const otlpRunning = otlp?.state === "running";
  const selfMonitorConfiguredOff =
    otlp?.options?.self_monitor === false || otlp?.metrics?.extra?.self_monitor === false;

  const [data, setData] = useState<SelfDashboardResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [warming, setWarming] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [actionBusy, setActionBusy] = useState<"enable-start" | "enable-self-mon" | null>(null);

  const [selectedMetric, setSelectedMetric] = useState<EngineMetricKey>("ops_per_sec");
  const [selectedEngineKey, setSelectedEngineKey] = useState<string | null>(null);
  const [timeWindow, setTimeWindow] = useState<TimeWindowKey>("all");

  // SlideDrawer detail state for traces & logs
  const [drawerTrace, setDrawerTrace] = useState<DashboardTraceDetail | null>(null);
  const [drawerTraceSummary, setDrawerTraceSummary] = useState<DashboardTraceSummary | null>(null);
  const [drawerTraceLoading, setDrawerTraceLoading] = useState(false);
  const [drawerLog, setDrawerLog] = useState<DashboardLogRecord | null>(null);

  const reqSeqRef = useRef(0);
  const warmupTimerRef = useRef<number | undefined>(undefined);
  const warmupTriedRef = useRef(false);

  const clearWarmupTimer = useCallback(() => {
    if (warmupTimerRef.current !== undefined) {
      window.clearTimeout(warmupTimerRef.current);
      warmupTimerRef.current = undefined;
    }
  }, []);

  const fetchDashboard = useCallback(
    async (opts?: { silent?: boolean; allowWarmupRetry?: boolean }) => {
      if (!otlpRunning || selfMonitorConfiguredOff) return;
      const reqId = ++reqSeqRef.current;
      if (!opts?.silent) setLoading(true);
      try {
        const res = await api.inspectService<SelfDashboardResponse>(
          activeProject,
          "otlp",
          "self_dashboard",
          { limit: 120, recent_limit: 15, window: timeWindow, series_metric: selectedMetric },
        );
        if (reqId !== reqSeqRef.current) return;
        setData(res);

        const memPts = res.process?.["midbox.process.memory_mb"]?.points?.length ?? 0;
        const hasSamples = memPts > 0 || (res.services?.length ?? 0) > 0;
        if (!hasSamples && res.self_monitor && opts?.allowWarmupRetry && !warmupTriedRef.current) {
          warmupTriedRef.current = true;
          setWarming(true);
          clearWarmupTimer();
          warmupTimerRef.current = window.setTimeout(() => {
            void fetchDashboard({ silent: true, allowWarmupRetry: false });
          }, 800);
        } else {
          setWarming(false);
        }
      } catch (err) {
        if (reqId !== reqSeqRef.current) return;
        setWarming(false);
        if (!opts?.silent) {
          onToast(err instanceof Error ? err.message : String(err), true);
        }
      } finally {
        if (reqId === reqSeqRef.current) {
          setLoading(false);
        }
      }
    },
    [
      activeProject,
      clearWarmupTimer,
      onToast,
      otlpRunning,
      selectedMetric,
      selfMonitorConfiguredOff,
      timeWindow,
    ],
  );

  // Initial fetch & reset when OTLP state or active project changes.
  useEffect(() => {
    clearWarmupTimer();
    warmupTriedRef.current = false;
    if (!otlpRunning || selfMonitorConfiguredOff) {
      setData(null);
      setWarming(false);
      return;
    }
    void fetchDashboard({ allowWarmupRetry: true });
    return clearWarmupTimer;
  }, [activeProject, otlpRunning, selfMonitorConfiguredOff, fetchDashboard, clearWarmupTimer]);

  // 5-second live polling when active (paused while tab is hidden).
  const selfMonitorDisabledByData = data?.self_monitor === false;
  useEffect(() => {
    if (!autoRefresh || !otlpRunning || selfMonitorConfiguredOff || selfMonitorDisabledByData) {
      return;
    }
    const poll = () => {
      if (!document.hidden) {
        void fetchDashboard({ silent: true, allowWarmupRetry: false });
      }
    };
    const id = window.setInterval(poll, 5000);
    document.addEventListener("visibilitychange", poll);
    return () => {
      window.clearInterval(id);
      document.removeEventListener("visibilitychange", poll);
    };
  }, [
    autoRefresh,
    fetchDashboard,
    otlpRunning,
    selfMonitorConfiguredOff,
    selfMonitorDisabledByData,
  ]);

  const handleEnableAndStartOtlp = async () => {
    if (!otlp) {
      onToast(t("dashboard.otlpNotRegistered"), true);
      return;
    }
    setActionBusy("enable-start");
    try {
      if (otlp.options?.self_monitor === false) {
        await api.updateServiceConfig(activeProject, "otlp", {
          host: otlp.host,
          port: otlp.port,
          options: { ...(otlp.options ?? {}), self_monitor: true },
        });
      }
      await api.serviceAction(activeProject, "otlp", "start");
      onToast(t("dashboard.otlpStarted"));
      warmupTriedRef.current = false;
      setWarming(true);
      await onRefreshAll();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
      await onRefreshAll();
    } finally {
      setActionBusy(null);
    }
  };

  const handleEnableSelfMonitor = async () => {
    if (!otlp) return;
    setActionBusy("enable-self-mon");
    try {
      await api.updateServiceConfig(activeProject, "otlp", {
        host: otlp.host,
        port: otlp.port,
        options: { ...(otlp.options ?? {}), self_monitor: true },
      });
      onToast(t("dashboard.selfMonEnabled"));
      warmupTriedRef.current = false;
      setWarming(true);
      await onRefreshAll();
      void fetchDashboard({ allowWarmupRetry: true });
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setActionBusy(null);
    }
  };

  const openTraceDrawer = async (trace: DashboardTraceSummary) => {
    setDrawerTraceSummary(trace);
    setDrawerTrace(null);
    setDrawerTraceLoading(true);
    try {
      const detail = await api.inspectService<DashboardTraceDetail>(activeProject, "otlp", "trace", {
        trace_id: trace.trace_id,
      });
      setDrawerTrace(detail);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDrawerTraceLoading(false);
    }
  };

  const selfMonitorDisabled =
    otlpRunning && (selfMonitorConfiguredOff || (data !== null && data.self_monitor === false));

  // Map service type -> snapshot for quick display names & live state lookup.
  const serviceMap = useMemo(() => {
    const m = new Map<string, ServiceSnapshot>();
    for (const s of services) m.set(s.meta.type, s);
    return m;
  }, [services]);

  const monitoredServices = data?.services ?? [];
  const multiProject = useMemo(() => {
    const set = new Set(monitoredServices.map((s) => s.project).filter(Boolean));
    return set.size > 1;
  }, [monitoredServices]);

  const engineChartSeries = useMemo<EngineChartSeries[]>(() => {
    const all = monitoredServices.map((entry) => {
      const key = serviceEntryKey(entry);
      const vis = getEngineVisual(entry.service);
      const snap = serviceMap.get(entry.service);
      const baseName = vis.navLabel ?? snap?.meta.display_name ?? entry.service;
      const label = multiProject && entry.project ? `${baseName} (${entry.project})` : baseName;
      const latestMap: Record<EngineMetricKey, number> = {
        ops_per_sec: entry.ops_per_sec,
        memory_bytes: entry.memory_bytes ?? 0,
        cpu_percent: entry.cpu_percent ?? 0,
        storage_bytes: entry.storage_bytes,
        items: entry.items,
        connections: entry.connections,
        errors_total: entry.errors_total,
      };
      return {
        key,
        service: entry.service,
        label,
        color: vis.colorVar,
        latest: latestMap[selectedMetric] ?? 0,
        points: entry.series?.[selectedMetric] ?? [],
      };
    });
    if (selectedMetric === "memory_bytes" || selectedMetric === "cpu_percent") {
      return all.filter((s) => s.points.length > 0 || s.latest > 0);
    }
    return all;
  }, [monitoredServices, multiProject, selectedMetric, serviceMap]);

  // Clear engine filter if that engine disappeared after namespace switch.
  useEffect(() => {
    if (selectedEngineKey && !engineChartSeries.some((s) => s.key === selectedEngineKey)) {
      setSelectedEngineKey(null);
    }
  }, [engineChartSeries, selectedEngineKey]);

  // --- Guard State 1: OTLP is NOT running ---
  if (!otlpRunning) {
    return (
      <OtlpStoppedGuard
        otlp={otlp}
        actionBusy={actionBusy}
        onEnableAndStart={() => void handleEnableAndStartOtlp()}
        onConfigure={onConfigure}
        onOpenService={onOpenService}
      />
    );
  }

  // --- Guard State 2: OTLP running, but self_monitor === false ---
  if (selfMonitorDisabled) {
    return (
      <SelfMonitorDisabledGuard
        otlp={otlp}
        actionBusy={actionBusy}
        onEnableSelfMonitor={() => void handleEnableSelfMonitor()}
        onConfigure={onConfigure}
        onOpenService={onOpenService}
      />
    );
  }

  // --- Active State ---
  const memSeries = data?.process?.["midbox.process.memory_mb"];
  const goroutineSeries = data?.process?.["midbox.process.goroutines"];
  const runningSeries = data?.process?.["midbox.services.running"];
  const managedMemSeries = data?.process?.["midbox.managed.memory_mb"];
  const managedCpuSeries = data?.process?.["midbox.managed.cpu_percent"];
  const managedProcsSeries = data?.process?.["midbox.managed.processes"];

  const memLatest =
    memSeries && memSeries.points.length > 0 ? memSeries.latest : (overview?.memory_mb ?? 0);
  const goroutinesLatest =
    goroutineSeries && goroutineSeries.points.length > 0 ? Math.round(goroutineSeries.latest) : 0;
  const managedMemBytes =
    (data?.totals?.total_memory_bytes ?? 0) > 0
      ? (data?.totals?.total_memory_bytes ?? 0)
      : managedMemSeries && managedMemSeries.points.length > 0
        ? managedMemSeries.latest * 1024 * 1024
        : (overview?.managed_memory_mb ?? 0) * 1024 * 1024;
  const managedCpuPct =
    (data?.totals?.total_cpu_percent ?? 0) > 0
      ? (data?.totals?.total_cpu_percent ?? 0)
      : managedCpuSeries && managedCpuSeries.points.length > 0
        ? managedCpuSeries.latest
        : (overview?.managed_cpu_percent ?? 0);
  const managedProcs =
    (data?.totals?.total_processes ?? 0) > 0
      ? (data?.totals?.total_processes ?? 0)
      : managedProcsSeries && managedProcsSeries.points.length > 0
        ? managedProcsSeries.latest
        : (overview?.managed_processes ?? 0);

  const runningInNs = services.filter((s) => s.state === "running").length;
  const totalInNs = services.length || overview?.total_services || 0;
  const scrapeSec =
    data?.scrape_interval_sec ||
    Number(otlp?.metrics?.extra?.scrape_interval_sec) ||
    Number(otlp?.options?.scrape_interval_sec) ||
    20;
  const retentionHours =
    data?.retention_hours !== undefined
      ? data.retention_hours
      : otlp?.metrics?.extra?.retention_hours !== undefined
        ? Number(otlp.metrics.extra.retention_hours)
        : otlp?.options?.retention_hours !== undefined
          ? Number(otlp.options.retention_hours)
          : 6;
  const otlpAddr = data?.otlp_addr || (otlp ? `${otlp.host}:${otlp.port}` : "127.0.0.1:4318");

  const totals = data?.totals;
  const totalOpsPerSec = totals?.total_ops_per_sec ?? overview?.ops_per_sec ?? 0;
  const totalOps = totals?.total_ops ?? 0;
  const totalErrors = totals?.total_errors ?? 0;
  const recentTraces = data?.recent_traces ?? [];
  const recentLogs = data?.recent_logs ?? [];

  const isWarming = warming || (loading && data === null);

  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-6">
      <div className="w-full max-w-[1360px] mx-auto flex flex-col gap-5">
        {/* Header Bar */}
        <div className="flex items-center justify-between gap-3 flex-wrap">
          <div className="flex items-center gap-2.5 flex-wrap">
            <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em] text-ink">
              {t("dashboard.title")}
            </h1>
            <StatusPill
              state="running"
              label={t("dashboard.statusBadge", {
                sec: scrapeSec,
                retention: formatRetentionHours(retentionHours, t("common.off")),
                addr: otlpAddr,
              })}
            />
            {isWarming && (
              <span className="inline-flex items-center gap-1.5 text-[11.5px] font-mono text-muted px-2 py-0.5 rounded-full bg-subtle border border-line">
                <Loader2 className="w-3 h-3 animate-spin" />
                <span>{t("dashboard.warmingUp")}</span>
              </span>
            )}
          </div>

          <div className="flex items-center gap-2 flex-wrap">
            <SegmentedTabs
              items={timeWindowTabs}
              value={timeWindow}
              onChange={(id) => setTimeWindow(id as TimeWindowKey)}
            />
            <Button
              size="sm"
              variant={autoRefresh ? "default" : "subtle"}
              onClick={() => setAutoRefresh((v) => !v)}
              title={
                autoRefresh ? t("dashboard.pauseAutoRefresh") : t("dashboard.resumeAutoRefresh")
              }
            >
              {autoRefresh ? (
                <>
                  <span className="w-1.5 h-1.5 rounded-full bg-ok-dot animate-pulse shrink-0" />
                  <span>{t("dashboard.live5s")}</span>
                </>
              ) : (
                <>
                  <Play className="w-3.5 h-3.5" />
                  <span>{t("common.paused")}</span>
                </>
              )}
            </Button>
            <Button
              size="sm"
              disabled={loading}
              onClick={() => void fetchDashboard({ allowWarmupRetry: false })}
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              <span>{t("common.refresh")}</span>
            </Button>
            <Button size="sm" onClick={() => onOpenService("otlp")}>
              <span>{t("dashboard.openOtlp")}</span>
              <ArrowUpRight className="w-3.5 h-3.5" />
            </Button>
            {otlp && (
              <Button size="sm" onClick={() => onConfigure(otlp)}>
                <SlidersHorizontal className="w-3.5 h-3.5" />
                <span>{t("common.configure")}</span>
              </Button>
            )}
          </div>
        </div>

        {/* Core KPI Row (4 high-contrast cards pinned at top) */}
        <DashboardKpiRow
          memSeries={memSeries}
          goroutineSeries={goroutineSeries}
          runningSeries={runningSeries}
          memLatest={memLatest}
          managedMemBytes={managedMemBytes}
          managedCpuPct={managedCpuPct}
          managedProcs={managedProcs}
          goroutinesLatest={goroutinesLatest}
          runningInNs={runningInNs}
          totalInNs={totalInNs}
          activeProject={activeProject}
          totals={totals}
          overview={overview}
          totalOpsPerSec={totalOpsPerSec}
          totalOps={totalOps}
          totalErrors={totalErrors}
        />

        {/* Host & Engine Trend Charts (2-col desktop, 1-col mobile) */}
        <div className="grid grid-cols-1 xl:grid-cols-2 gap-4">
          {/* Left: Process Memory & Goroutines */}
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

            {managedMemSeries && managedMemSeries.points.length > 0 && (
              <AreaTrendChart
                title={`${rt("chart.managedMemory")} · ${rt("chart.managedMeta", {
                  cpu: `${managedCpuPct.toFixed(1)}%`,
                  procs: Math.round(managedProcs),
                })}`}
                points={managedMemSeries.points}
                formatVal={(v) => `${v.toFixed(1)} MB`}
                formatAxis={(v) => formatAxisValue(v, "mb")}
                stroke="var(--engine-postgres)"
                warming={isWarming}
                zeroBaseline
              />
            )}
          </section>

          {/* Right: Per-Engine Metric Trends */}
          <section className="bg-surface border border-line rounded-[12px] p-4 shadow-xs flex flex-col gap-3 min-w-0">
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
                {t("dashboard.engineMetrics")}
              </h2>
              <SegmentedTabs
                items={engineMetricTabs}
                value={selectedMetric}
                onChange={(id) => setSelectedMetric(id as EngineMetricKey)}
              />
            </div>

            <MultiEngineTrendChart
              seriesList={engineChartSeries}
              metric={selectedMetric}
              warming={isWarming}
              selectedKey={selectedEngineKey}
              onSelectKey={setSelectedEngineKey}
            />
          </section>
        </div>

        {/* Middleware Telemetry Matrix Table */}
        <MiddlewareTelemetryTable
          monitoredServices={monitoredServices}
          serviceMap={serviceMap}
          multiProject={multiProject}
          totals={totals}
          isWarming={isWarming}
          onOpenService={onOpenService}
        />

        {/* Recent Self-Traces & Lifecycle Logs (2-col grid) */}
        <RecentActivityPanels
          recentTraces={recentTraces}
          recentLogs={recentLogs}
          totals={totals}
          onOpenTrace={(tr) => void openTraceDrawer(tr)}
          onOpenLog={setDrawerLog}
          onOpenService={onOpenService}
        />
      </div>

      {/* Trace Inspector SlideDrawer */}
      <TraceInspectorDrawer
        summary={drawerTraceSummary}
        detail={drawerTrace}
        loading={drawerTraceLoading}
        onClose={() => {
          setDrawerTraceSummary(null);
          setDrawerTrace(null);
        }}
        onCopy={onCopy}
        onOpenOtlpTraces={() => {
          setDrawerTraceSummary(null);
          setDrawerTrace(null);
          onOpenService("otlp", "traces");
        }}
      />

      {/* Log Record Inspector SlideDrawer */}
      <LogInspectorDrawer
        log={drawerLog}
        onClose={() => setDrawerLog(null)}
        onCopy={onCopy}
        onOpenOtlpLogs={() => {
          setDrawerLog(null);
          onOpenService("otlp", "logs");
        }}
      />
    </div>
  );
}
