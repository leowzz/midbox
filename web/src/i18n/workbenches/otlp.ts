import type { LocaleMessages } from "@/i18n";

const zh = {
  // Tabs
  "tab.traces": "链路追踪",
  "tab.metrics": "指标",
  "tab.logs": "日志",

  // Top-bar actions
  "action.pauseRefresh": "暂停 5 秒自动刷新",
  "action.resumeRefresh": "恢复 5 秒自动刷新",
  "action.pauseRefreshAria": "暂停自动刷新",
  "action.resumeRefreshAria": "恢复自动刷新",
  "action.refreshTelemetry": "刷新遥测数据",
  "action.clearAllTitle": "清空全部已存储的遥测数据",
  "action.clearAllAria": "清空遥测数据",

  // Toasts
  "toast.demoSeeded": "已填充示例遥测：{spans} 个 Span、{metrics} 个指标点、{logs} 条日志",
  "toast.clearedAll": "已清空全部遥测数据",
  "toast.clearedTraces": "已清空链路追踪数据",
  "toast.clearedMetrics": "已清空指标数据",
  "toast.clearedLogs": "已清空日志数据",

  // KPI strip
  "kpi.tracesSpans": "链路 / Span",
  "kpi.errorSpans": "错误 Span",
  "kpi.metrics": "指标序列",
  "kpi.pointsSuffix": "({count} 点)",
  "kpi.logs": "日志",
  "kpi.selfMonitor": "自监控",
  "kpi.selfMonitorActive": "已开启 ({sec}s)",

  // Shared filters & retention
  "filter.allServices": "全部服务",
  "filter.midboxSelf": "midbox（自监控）",
  "filter.allTime": "全部时间",
  "retention.unlimited": "不限",

  // Table columns
  "col.service": "服务",
  "col.rootOperation": "根操作",
  "col.status": "状态",
  "col.spans": "Span 数",
  "col.duration": "耗时",
  "col.timestamp": "时间戳",
  "col.distribution": "分布",
  "col.attributes": "属性",
  "col.severity": "级别",
  "col.message": "消息",
  "col.traceId": "Trace ID",

  // Traces tab & Waterfall
  "traces.searchPlaceholder": "搜索 Trace ID、操作名、属性...",
  "traces.countSummary": "{count} 条链路",
  "traces.filterServiceAria": "按服务过滤链路",
  "traces.filterStatusAria": "按状态过滤链路",
  "traces.filterWindowAria": "按时间窗口过滤链路",
  "traces.statusAll": "全部状态",
  "traces.statusOk": "仅正常 (OK)",
  "traces.statusError": "仅错误",
  "traces.errInline": "（{count} 错误）",
  "traces.empty": "暂未采集到链路数据。请向 /v1/traces 发送 OTLP/HTTP 请求，或点击「填充示例数据」。",
  "waterfall.back": "链路列表",
  "waterfall.copyTraceId": "复制完整 Trace ID",
  "waterfall.spansCount": "{count} 个 Span",
  "waterfall.correlatedLogs": "关联日志",
  "waterfall.serviceAndOp": "服务与操作",

  // Span Detail Drawer
  "span.detailTitle": "Span 详情",
  "span.metadata": "元数据",
  "span.root": "(根 Span)",
  "span.attributes": "Span 属性",
  "span.eventsCount": "Span 事件 ({count})",
  "span.resourceAttributes": "资源属性",
  "span.resource": "资源",
  "span.rawJson": "原始 Span JSON",

  // Metrics tab
  "metrics.filterPlaceholder": "过滤指标名称...",
  "metrics.seriesCount": "{count} 个序列",
  "metrics.filterServiceAria": "按服务过滤指标",
  "metrics.filterWindowAria": "按时间窗口过滤指标",
  "metrics.empty": "暂未记录指标数据。请开启自监控，或向 /v1/metrics 发送请求。",
  "metrics.itemSeriesSub": "{service} · {count} 个序列",
  "metrics.itemLatestSub": "{service} · 最新 {value}",
  "metrics.defaultSeries": "默认",
  "metrics.selfMonitorBadge": "自监控",
  "metrics.unitLabel": "单位：{unit}",
  "metrics.selectSeries": "请选择一个指标序列",
  "metrics.seriesDimension": "序列维度",
  "metrics.statLatest": "最新",
  "metrics.statMin": "最小",
  "metrics.statAvg": "平均",
  "metrics.statMax": "最大",
  "metrics.chartEmpty": "该指标暂未记录数据点。",
  "metrics.samplesCount": "{count} 个采样点",
  "metrics.chartAria": "指标时序趋势图",
  "metrics.latestDataPoints": "最新数据点",
  "metrics.noSamples": "暂无采样记录。",
  "metrics.emptyTitle": "未选择指标",
  "metrics.emptyDesc": "从左侧选择任意指标序列，查看其趋势图与近期采样点。",

  // Logs tab & Drawer
  "logs.searchPlaceholder": "搜索日志消息、属性、Trace ID...",
  "logs.countSummary": "{count} 条记录",
  "logs.filterServiceAria": "按服务过滤日志",
  "logs.filterSeverityAria": "按日志级别过滤",
  "logs.filterWindowAria": "按时间窗口过滤日志",
  "logs.allLevels": "全部级别",
  "logs.empty": "暂未采集到日志数据。请向 /v1/logs 发送 OTLP/HTTP 请求，或点击「填充示例数据」。",
  "logs.openTraceTitle": "查看链路 {id}",
  "logs.detailTitle": "日志详情",
  "logs.openTrace": "查看链路",
  "logs.rawJson": "原始日志 JSON",

  // Quick Start tab
  "quickstart.selfMonTitle": "MidBox 自监控",
  "quickstart.statusActive": "已开启",
  "quickstart.statusDisabled": "已关闭",
  "quickstart.selfMonDescPrefix":
    "自动采集 MidBox 宿主内存、Goroutine、各服务操作量与存储指标、控制台 API 请求 Span 以及生命周期日志，统一归属在 ",
  "quickstart.selfMonDescSuffix": " 下。",
  "quickstart.scrapeInterval": "采集周期：{sec}s",
  "quickstart.retention": "保留时长：{retention}",
  "quickstart.wal": "WAL：{value}",
  "quickstart.inMemory": "仅内存",
  "quickstart.browseMetrics": "浏览 midbox.* 指标",
  "quickstart.browseTraces": "浏览 MidBox 链路",
  "quickstart.endpointsTitle": "OTLP/HTTP 接入端点",
  "quickstart.seedDemoTelemetry": "填充示例遥测",
  "quickstart.endpointsDescPart1": "同时支持 ",
  "quickstart.endpointsDescPart2": "（OpenTelemetry SDK 默认格式）与 ",
  "quickstart.endpointsDescPart3": "，并可选开启 ",
  "quickstart.endpointsDescPart4": " 压缩。",
  "quickstart.colSignal": "信号类型",
  "quickstart.colEndpoint": "端点地址",
  "quickstart.signalHealth": "健康检查",
  "quickstart.sdkTitle": "OpenTelemetry SDK 配置示例",

  // Clear Confirmation Modal
  "modal.clearTitle": "清空遥测数据",
  "modal.clearDescPart1": "确定删除当前命名空间下已存储的全部链路（",
  "modal.clearDescPart2": " 条）、指标数据点（",
  "modal.clearDescPart3": " 个）和日志（",
  "modal.clearDescPart4": " 条）吗？此操作不可撤销。",
  "modal.clearing": "清空中...",
  "modal.clearAll": "全部清空",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Tabs
  "tab.traces": "Traces",
  "tab.metrics": "Metrics",
  "tab.logs": "Logs",

  // Top-bar actions
  "action.pauseRefresh": "Pause 5s live refresh",
  "action.resumeRefresh": "Resume 5s live refresh",
  "action.pauseRefreshAria": "Pause live refresh",
  "action.resumeRefreshAria": "Resume live refresh",
  "action.refreshTelemetry": "Refresh telemetry",
  "action.clearAllTitle": "Clear all stored telemetry",
  "action.clearAllAria": "Clear telemetry",

  // Toasts
  "toast.demoSeeded": "Seeded {spans} spans, {metrics} metric points, and {logs} logs",
  "toast.clearedAll": "Cleared all telemetry",
  "toast.clearedTraces": "Cleared traces telemetry",
  "toast.clearedMetrics": "Cleared metrics telemetry",
  "toast.clearedLogs": "Cleared logs telemetry",

  // KPI strip
  "kpi.tracesSpans": "Traces / Spans",
  "kpi.errorSpans": "Error Spans",
  "kpi.metrics": "Metrics",
  "kpi.pointsSuffix": "({count} pts)",
  "kpi.logs": "Logs",
  "kpi.selfMonitor": "Self-Monitor",
  "kpi.selfMonitorActive": "Active ({sec}s)",

  // Shared filters & retention
  "filter.allServices": "All services",
  "filter.midboxSelf": "midbox (self)",
  "filter.allTime": "All time",
  "retention.unlimited": "Unlimited",

  // Table columns
  "col.service": "Service",
  "col.rootOperation": "Root Operation",
  "col.status": "Status",
  "col.spans": "Spans",
  "col.duration": "Duration",
  "col.timestamp": "Timestamp",
  "col.distribution": "Distribution",
  "col.attributes": "Attributes",
  "col.severity": "Severity",
  "col.message": "Message",
  "col.traceId": "Trace ID",

  // Traces tab & Waterfall
  "traces.searchPlaceholder": "Search trace ID, operation, attr...",
  "traces.countSummary": "{count} traces",
  "traces.filterServiceAria": "Filter traces by service",
  "traces.filterStatusAria": "Filter traces by status",
  "traces.filterWindowAria": "Filter traces by time window",
  "traces.statusAll": "All status",
  "traces.statusOk": "OK only",
  "traces.statusError": "Errors only",
  "traces.errInline": " ({count} err)",
  "traces.empty":
    "No traces ingested yet. Send OTLP/HTTP requests to /v1/traces or click Seed Demo.",
  "waterfall.back": "Traces",
  "waterfall.copyTraceId": "Copy full Trace ID",
  "waterfall.spansCount": "{count} spans",
  "waterfall.correlatedLogs": "Correlated Logs",
  "waterfall.serviceAndOp": "Service & Operation",

  // Span Detail Drawer
  "span.detailTitle": "Span Detail",
  "span.metadata": "Metadata",
  "span.root": "(root)",
  "span.attributes": "Span Attributes",
  "span.eventsCount": "Span Events ({count})",
  "span.resourceAttributes": "Resource Attributes",
  "span.resource": "Resource",
  "span.rawJson": "Raw Span JSON",

  // Metrics tab
  "metrics.filterPlaceholder": "Filter metric name...",
  "metrics.seriesCount": "{count} series",
  "metrics.filterServiceAria": "Filter metrics by service",
  "metrics.filterWindowAria": "Filter metrics by time window",
  "metrics.empty": "No metrics recorded yet. Enable self_monitor or POST to /v1/metrics.",
  "metrics.itemSeriesSub": "{service} · {count} series",
  "metrics.itemLatestSub": "{service} · latest {value}",
  "metrics.defaultSeries": "default",
  "metrics.selfMonitorBadge": "self-monitor",
  "metrics.unitLabel": "unit: {unit}",
  "metrics.selectSeries": "Select a metric series",
  "metrics.seriesDimension": "Series",
  "metrics.statLatest": "Latest",
  "metrics.statMin": "Min",
  "metrics.statAvg": "Avg",
  "metrics.statMax": "Max",
  "metrics.chartEmpty": "No data points recorded for this metric yet.",
  "metrics.samplesCount": "{count} samples",
  "metrics.chartAria": "Metric time series chart",
  "metrics.latestDataPoints": "Latest Data Points",
  "metrics.noSamples": "No samples recorded.",
  "metrics.emptyTitle": "No metric selected",
  "metrics.emptyDesc":
    "Choose a metric series on the left to inspect its sparkline chart and recent samples.",

  // Logs tab & Drawer
  "logs.searchPlaceholder": "Search log message, attr, trace...",
  "logs.countSummary": "{count} records",
  "logs.filterServiceAria": "Filter logs by service",
  "logs.filterSeverityAria": "Filter logs by severity",
  "logs.filterWindowAria": "Filter logs by time window",
  "logs.allLevels": "All levels",
  "logs.empty": "No logs ingested yet. Send OTLP/HTTP requests to /v1/logs or click Seed Demo.",
  "logs.openTraceTitle": "Open trace {id}",
  "logs.detailTitle": "Log Detail",
  "logs.openTrace": "Open Trace",
  "logs.rawJson": "Raw Log JSON",

  // Quick Start tab
  "quickstart.selfMonTitle": "MidBox Self-Monitoring",
  "quickstart.statusActive": "Active",
  "quickstart.statusDisabled": "Disabled",
  "quickstart.selfMonDescPrefix":
    "Automatically collects MidBox host memory, goroutines, per-service operations & storage metrics, console API request spans, and lifecycle logs under ",
  "quickstart.selfMonDescSuffix": ".",
  "quickstart.scrapeInterval": "Scrape: {sec}s",
  "quickstart.retention": "Retention: {retention}",
  "quickstart.wal": "WAL: {value}",
  "quickstart.inMemory": "In-memory",
  "quickstart.browseMetrics": "Browse midbox.* Metrics",
  "quickstart.browseTraces": "Browse MidBox Traces",
  "quickstart.endpointsTitle": "OTLP/HTTP Endpoints",
  "quickstart.seedDemoTelemetry": "Seed Demo Telemetry",
  "quickstart.endpointsDescPart1": "Accepts both ",
  "quickstart.endpointsDescPart2": " (default for OpenTelemetry SDKs) and ",
  "quickstart.endpointsDescPart3": " with optional ",
  "quickstart.endpointsDescPart4": ".",
  "quickstart.colSignal": "Signal",
  "quickstart.colEndpoint": "Endpoint",
  "quickstart.signalHealth": "Health",
  "quickstart.sdkTitle": "OpenTelemetry SDK Configuration",

  // Clear Confirmation Modal
  "modal.clearTitle": "Clear Telemetry",
  "modal.clearDescPart1": "Delete all stored traces (",
  "modal.clearDescPart2": "), metric points (",
  "modal.clearDescPart3": "), and logs (",
  "modal.clearDescPart4": ") from this namespace? This action cannot be undone.",
  "modal.clearing": "Clearing...",
  "modal.clearAll": "Clear All",
};

export const otlpMessages: LocaleMessages<Key> = { zh, en };
