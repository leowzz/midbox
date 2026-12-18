import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Pause, Play, RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { api } from "@/api/client";
import { Button, IconButton, Modal } from "@/components/ui";
import { WorkbenchShell } from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import type { WorkbenchProps } from "@/workbenches/registry";
import { LogsTab } from "./LogsTab";
import { MetricsTab } from "./MetricsTab";
import { QuickStartTab } from "./QuickStartTab";
import { TracesTab } from "./TracesTab";
import type {
  OtlpLogRecord,
  OtlpLogsResult,
  OtlpMetricPoint,
  OtlpMetricSeries,
  OtlpMetricsResult,
  OtlpSeedResult,
  OtlpSummary,
  OtlpTab,
  OtlpTraceDetail,
  OtlpTraceSummary,
  OtlpTracesResult,
  OtlpWaterfallSpan,
  SnippetLang,
  TimeWindowKey,
  TraceStatusFilter,
} from "./types";
import { resolveOtlpTab } from "./utils";

export default function OtlpWorkbench({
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
  const wt = useScopedT(otlpMessages);

  const [activeTab, setActiveTab] = useState<OtlpTab>(() => resolveOtlpTab(initialTab));
  useEffect(() => {
    setActiveTab(resolveOtlpTab(initialTab));
  }, [initialTab]);

  const handleTabChange = (next: string) => {
    const resolved = resolveOtlpTab(next);
    setActiveTab(resolved);
    onTabNavigate?.(resolved);
  };

  const running = service.state === "running";
  const endpoint = `http://${service.host}:${service.port}`;

  const [autoRefresh, setAutoRefresh] = useState(true);
  const [summary, setSummary] = useState<OtlpSummary | null>(null);
  const [timeWindow, setTimeWindow] = useState<TimeWindowKey>("all");

  // Traces tab state
  const [traceService, setTraceService] = useState("");
  const [traceStatus, setTraceStatus] = useState<TraceStatusFilter>("all");
  const [traceQuery, setTraceQuery] = useState("");
  const [traces, setTraces] = useState<OtlpTraceSummary[]>([]);
  const [tracesTotal, setTracesTotal] = useState(0);
  const [selectedTrace, setSelectedTrace] = useState<OtlpTraceDetail | null>(null);
  const [selectedSpan, setSelectedSpan] = useState<OtlpWaterfallSpan | null>(null);
  const traceReqIdRef = useRef(0);

  // Metrics tab state
  const [metricFilter, setMetricFilter] = useState("");
  const [metricService, setMetricService] = useState("");
  const [metricSeries, setMetricSeries] = useState<OtlpMetricSeries[]>([]);
  const [selectedMetricKey, setSelectedMetricKey] = useState<string | null>(null);
  const [selectedMetricPoints, setSelectedMetricPoints] = useState<OtlpMetricPoint[]>([]);
  const [selectedMetricMeta, setSelectedMetricMeta] = useState<OtlpMetricSeries | null>(null);
  const [selectedDimensionKey, setSelectedDimensionKey] = useState<string | null>(null);

  // Logs tab state
  const [logService, setLogService] = useState("");
  const [logComponent, setLogComponent] = useState("");
  const [logComponents, setLogComponents] = useState<string[]>([]);
  const [logSeverity, setLogSeverity] = useState("ALL");
  const [logTraceId, setLogTraceId] = useState("");
  const [logQuery, setLogQuery] = useState("");
  const [logs, setLogs] = useState<OtlpLogRecord[]>([]);
  const [logsTotal, setLogsTotal] = useState(0);
  const [selectedLog, setSelectedLog] = useState<OtlpLogRecord | null>(null);

  // Quick Start state
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("curl");
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingAll, setClearingAll] = useState(false);

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "otlp", action, params),
    [project],
  );

  const loadSummary = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpSummary>("summary");
      setSummary(res);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  const loadTraces = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpTracesResult>("traces", {
        service: traceService,
        status: traceStatus === "all" ? "" : traceStatus,
        q: traceQuery,
        window: timeWindow,
        limit: 150,
      });
      setTraces(res.traces || []);
      setTracesTotal(res.total || 0);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running, timeWindow, traceService, traceStatus, traceQuery]);

  const openTraceDetail = useCallback(
    async (traceId: string) => {
      if (!running || !traceId) return;
      const reqId = ++traceReqIdRef.current;
      try {
        const res = await inspect<OtlpTraceDetail>("trace", { trace_id: traceId });
        if (reqId !== traceReqIdRef.current) return;
        setSelectedTrace(res);
        setSelectedSpan(null);
      } catch (err) {
        if (reqId !== traceReqIdRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running],
  );

  const loadMetricSeries = useCallback(
    async (overrideQ?: string) => {
      if (!running) return;
      try {
        const q = overrideQ !== undefined ? overrideQ : metricFilter;
        const res = await inspect<OtlpMetricsResult>("metrics", {
          service: metricService,
          q,
          window: timeWindow,
          limit: 500,
        });
        const list = res.series || [];
        setMetricSeries(list);
        setSelectedMetricKey((prev) => {
          if (prev && list.some((s) => `${s.service}::${s.name}` === prev)) {
            return prev;
          }
          return list.length > 0 ? `${list[0].service}::${list[0].name}` : null;
        });
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, metricFilter, metricService, onToast, running, timeWindow],
  );

  const loadMetricPoints = useCallback(
    async (key: string | null) => {
      if (!running || !key) {
        setSelectedMetricPoints([]);
        setSelectedMetricMeta(null);
        return;
      }
      const sep = key.indexOf("::");
      const svc = sep >= 0 ? key.slice(0, sep) : "";
      const name = sep >= 0 ? key.slice(sep + 2) : key;
      try {
        const res = await inspect<OtlpMetricsResult>("metrics", {
          name,
          service: svc,
          window: timeWindow,
          limit: 1000,
        });
        setSelectedMetricPoints(res.points || []);
        setSelectedMetricMeta(res.metric ?? null);
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      }
    },
    [inspect, onToast, running, timeWindow],
  );

  const loadLogs = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<OtlpLogsResult>("logs", {
        service: logService,
        component: logComponent,
        severity: logSeverity === "ALL" ? "" : logSeverity,
        trace_id: logTraceId,
        q: logQuery,
        window: timeWindow,
        limit: 250,
      });
      setLogs(res.logs || []);
      setLogsTotal(res.total || 0);
      setLogComponents(res.components || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [
    inspect,
    logComponent,
    logQuery,
    logService,
    logSeverity,
    logTraceId,
    onToast,
    running,
    timeWindow,
  ]);

  const refreshActiveView = useCallback(async () => {
    if (!running) return;
    await loadSummary();
    if (activeTab === "traces") {
      await loadTraces();
    } else if (activeTab === "metrics") {
      await loadMetricSeries();
      if (selectedMetricKey) {
        await loadMetricPoints(selectedMetricKey);
      }
    } else if (activeTab === "logs") {
      await loadLogs();
    }
  }, [
    activeTab,
    loadLogs,
    loadMetricPoints,
    loadMetricSeries,
    loadSummary,
    loadTraces,
    running,
    selectedMetricKey,
  ]);

  // Initial & tab-change load
  useEffect(() => {
    if (!running) {
      setSummary(null);
      setTraces([]);
      setSelectedTrace(null);
      setSelectedSpan(null);
      setMetricSeries([]);
      setSelectedMetricPoints([]);
      setLogs([]);
      setLogComponents([]);
      return;
    }
    void loadSummary();
  }, [project, running, loadSummary]);

  useEffect(() => {
    if (!running) return;
    if (activeTab === "traces") {
      void loadTraces();
    } else if (activeTab === "metrics") {
      void loadMetricSeries();
    } else if (activeTab === "logs") {
      void loadLogs();
    }
  }, [activeTab, running, loadTraces, loadMetricSeries, loadLogs]);

  useEffect(() => {
    if (activeTab === "metrics" && running) {
      void loadMetricPoints(selectedMetricKey);
    }
  }, [activeTab, running, selectedMetricKey, loadMetricPoints]);

  // Periodic live refresh (safe because /services/otlp/inspect is excluded from HTTP span middleware)
  useEffect(() => {
    if (!running || !autoRefresh) return;
    const timer = window.setInterval(() => {
      void refreshActiveView();
    }, 5000);
    return () => window.clearInterval(timer);
  }, [running, autoRefresh, refreshActiveView]);

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<OtlpSeedResult>("seed_demo");
      onToast(
        wt("toast.demoSeeded", {
          spans: res.spans_seeded,
          metrics: res.metrics_seeded,
          logs: res.logs_seeded,
        }),
      );
      await refreshActiveView();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleClear = async (signal: "all" | "traces" | "metrics" | "logs" = "all") => {
    setClearingAll(true);
    try {
      await inspect("clear", { signal });
      setConfirmClearOpen(false);
      if (signal === "all" || signal === "traces") {
        setSelectedTrace(null);
        setSelectedSpan(null);
      }
      if (signal === "all" || signal === "logs") {
        setSelectedLog(null);
      }
      const clearedKey =
        signal === "traces"
          ? "toast.clearedTraces"
          : signal === "metrics"
            ? "toast.clearedMetrics"
            : signal === "logs"
              ? "toast.clearedLogs"
              : "toast.clearedAll";
      onToast(wt(clearedKey));
      await refreshActiveView();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setClearingAll(false);
    }
  };

  const handleBackFromTrace = useCallback(() => {
    setSelectedTrace(null);
    setSelectedSpan(null);
  }, []);

  const jumpToTrace = useCallback(
    (traceId: string) => {
      if (!traceId) return;
      setSelectedLog(null);
      setActiveTab("traces");
      onTabNavigate?.("traces");
      void openTraceDetail(traceId);
    },
    [onTabNavigate, openTraceDetail],
  );

  const jumpToTraceLogs = useCallback(
    (traceId: string) => {
      setLogTraceId(traceId);
      setLogService("");
      setLogComponent("");
      setLogSeverity("ALL");
      setActiveTab("logs");
      onTabNavigate?.("logs");
    },
    [onTabNavigate],
  );

  const discoveredServices = useMemo(() => summary?.services ?? [], [summary]);

  const tabs = useMemo(
    () => [
      { id: "traces", label: wt("tab.traces"), badge: summary?.traces ?? 0 },
      { id: "metrics", label: wt("tab.metrics"), badge: summary?.metric_series ?? 0 },
      { id: "logs", label: wt("tab.logs"), badge: summary?.logs ?? 0 },
      { id: "quickstart", label: t("common.quickStart") },
    ],
    [summary, t, wt],
  );

  return (
    <WorkbenchShell
      service={service}
      tabs={tabs}
      activeTab={activeTab}
      onTabChange={handleTabChange}
      onCopy={onCopy}
      onConfigure={onConfigure}
      onServiceAction={onServiceAction}
      actions={
        running && activeTab !== "quickstart" ? (
          <>
            <IconButton
              subtle
              active={autoRefresh}
              onClick={() => setAutoRefresh((v) => !v)}
              title={autoRefresh ? wt("action.pauseRefresh") : wt("action.resumeRefresh")}
              aria-label={
                autoRefresh ? wt("action.pauseRefreshAria") : wt("action.resumeRefreshAria")
              }
            >
              {autoRefresh ? <Pause className="w-3.5 h-3.5" /> : <Play className="w-3.5 h-3.5" />}
            </IconButton>
            <IconButton
              subtle
              onClick={() => void refreshActiveView()}
              title={wt("action.refreshTelemetry")}
              aria-label={wt("action.refreshTelemetry")}
            >
              <RefreshCw className="w-3.5 h-3.5" />
            </IconButton>
            <IconButton
              subtle
              onClick={() => setConfirmClearOpen(true)}
              title={wt("action.clearAllTitle")}
              aria-label={wt("action.clearAllAria")}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
            <Button size="sm" variant="default" onClick={() => void handleSeedDemo()}>
              <Sparkles className="w-3.5 h-3.5" />
              <span>{t("common.seedDemo")}</span>
            </Button>
          </>
        ) : undefined
      }
    >
      {/* Compact Telemetry KPI Strip */}
      {summary && (
        <div className="grid grid-cols-2 sm:grid-cols-5 gap-2.5 shrink-0">
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.tracesSpans")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.traces.toLocaleString()}
              <span className="text-[11.5px] text-muted font-normal">
                {" "}
                / {summary.spans.toLocaleString()}
              </span>
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.errorSpans")}
            </span>
            <span
              className={`text-[15px] font-mono font-semibold tnum mt-0.5 ${
                summary.error_spans > 0 ? "text-err" : "text-ink"
              }`}
            >
              {summary.error_spans.toLocaleString()}
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.metrics")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.metric_series.toLocaleString()}
              <span className="text-[11.5px] text-muted font-normal">
                {" "}
                {wt("kpi.pointsSuffix", { count: summary.metrics.toLocaleString() })}
              </span>
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.logs")}
            </span>
            <span className="text-[15px] font-mono font-semibold tnum text-ink mt-0.5">
              {summary.logs.toLocaleString()}
            </span>
          </div>
          <div className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col">
            <span className="text-[10.5px] uppercase tracking-[0.04em] text-faint font-semibold">
              {wt("kpi.selfMonitor")}
            </span>
            <div className="flex items-center gap-1.5 mt-1">
              <span
                className={`w-2 h-2 rounded-full ${
                  summary.self_monitor ? "bg-ok-dot" : "bg-line-strong"
                }`}
              />
              <span className="text-[12.5px] font-mono font-medium text-ink">
                {summary.self_monitor
                  ? wt("kpi.selfMonitorActive", { sec: summary.scrape_interval_sec })
                  : t("common.off")}
              </span>
            </div>
          </div>
        </div>
      )}

      {/* TAB 1: TRACES */}
      {activeTab === "traces" && (
        <TracesTab
          traces={traces}
          tracesTotal={tracesTotal}
          traceQuery={traceQuery}
          onTraceQueryChange={setTraceQuery}
          traceService={traceService}
          onTraceServiceChange={setTraceService}
          traceStatus={traceStatus}
          onTraceStatusChange={setTraceStatus}
          timeWindow={timeWindow}
          onTimeWindowChange={setTimeWindow}
          discoveredServices={discoveredServices}
          selectedTrace={selectedTrace}
          selectedSpan={selectedSpan}
          onOpenTraceDetail={(traceId) => void openTraceDetail(traceId)}
          onSelectSpan={setSelectedSpan}
          onBackFromTrace={handleBackFromTrace}
          onCopy={onCopy}
          onJumpToTraceLogs={jumpToTraceLogs}
        />
      )}

      {/* TAB 2: METRICS */}
      {activeTab === "metrics" && (
        <MetricsTab
          metricFilter={metricFilter}
          onMetricFilterChange={setMetricFilter}
          onMetricFilterSubmit={(override) => void loadMetricSeries(override)}
          metricService={metricService}
          onMetricServiceChange={setMetricService}
          timeWindow={timeWindow}
          onTimeWindowChange={setTimeWindow}
          discoveredServices={discoveredServices}
          metricSeries={metricSeries}
          selectedMetricKey={selectedMetricKey}
          onSelectMetricKey={setSelectedMetricKey}
          selectedMetricPoints={selectedMetricPoints}
          selectedMetricMeta={selectedMetricMeta}
          selectedDimensionKey={selectedDimensionKey}
          onSelectDimensionKey={setSelectedDimensionKey}
        />
      )}

      {/* TAB 3: LOGS */}
      {activeTab === "logs" && (
        <LogsTab
          logs={logs}
          logsTotal={logsTotal}
          logQuery={logQuery}
          onLogQueryChange={setLogQuery}
          logService={logService}
          onLogServiceChange={setLogService}
          logComponent={logComponent}
          onLogComponentChange={setLogComponent}
          logComponents={logComponents}
          logSeverity={logSeverity}
          onLogSeverityChange={setLogSeverity}
          logTraceId={logTraceId}
          onLogTraceIdChange={setLogTraceId}
          timeWindow={timeWindow}
          onTimeWindowChange={setTimeWindow}
          discoveredServices={discoveredServices}
          selectedLog={selectedLog}
          onSelectLog={setSelectedLog}
          onJumpToTrace={jumpToTrace}
          onCopy={onCopy}
        />
      )}

      {/* TAB 4: QUICK START */}
      {activeTab === "quickstart" && (
        <QuickStartTab
          host={service.host}
          port={service.port}
          grpcPort={typeof service.options?.grpc_port === "number" ? service.options.grpc_port : 4317}
          endpoint={endpoint}
          summary={summary}
          snippetLang={snippetLang}
          onSnippetLangChange={setSnippetLang}
          onBrowseMidboxMetrics={() => {
            setMetricService("midbox");
            handleTabChange("metrics");
          }}
          onBrowseMidboxTraces={() => {
            setTraceService("midbox");
            handleTabChange("traces");
          }}
          onSeedDemo={() => void handleSeedDemo()}
          onCopy={onCopy}
        />
      )}

      {/* Clear All Telemetry Confirmation Modal */}
      <Modal
        open={confirmClearOpen}
        title={wt("modal.clearTitle")}
        onClose={() => setConfirmClearOpen(false)}
      >
        <div className="px-[18px] py-4 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.clearDescPart1")}
            <strong className="text-ink font-mono">
              {(summary?.traces ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart2")}
            <strong className="text-ink font-mono">
              {(summary?.metrics ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart3")}
            <strong className="text-ink font-mono">
              {(summary?.logs ?? 0).toLocaleString()}
            </strong>
            {wt("modal.clearDescPart4")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button onClick={() => setConfirmClearOpen(false)} disabled={clearingAll}>
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={clearingAll}
              onClick={() => void handleClear("all")}
            >
              <Trash2 className="w-3.5 h-3.5" />
              <span>{clearingAll ? wt("modal.clearing") : wt("modal.clearAll")}</span>
            </Button>
          </div>
        </div>
      </Modal>
    </WorkbenchShell>
  );
}
