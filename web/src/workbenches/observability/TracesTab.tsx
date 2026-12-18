import { useEffect, useMemo } from "react";
import { AlertCircle, CheckCircle2, FileText } from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  ResourceTable,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import { TraceWaterfallView } from "./TraceWaterfallView";
import type {
  OtlpTraceDetail,
  OtlpTraceSummary,
  OtlpWaterfallSpan,
  TimeWindowKey,
  TraceStatusFilter,
} from "./types";
import {
  formatDurationMs,
  formatNanoTime,
  mapToKeyValueRows,
  shortId,
  TIME_WINDOW_OPTIONS,
} from "./utils";

interface TracesTabProps {
  traces: OtlpTraceSummary[];
  tracesTotal: number;
  traceQuery: string;
  onTraceQueryChange: (value: string) => void;
  traceService: string;
  onTraceServiceChange: (value: string) => void;
  traceStatus: TraceStatusFilter;
  onTraceStatusChange: (value: TraceStatusFilter) => void;
  timeWindow: TimeWindowKey;
  onTimeWindowChange: (value: TimeWindowKey) => void;
  discoveredServices: string[];
  selectedTrace: OtlpTraceDetail | null;
  selectedSpan: OtlpWaterfallSpan | null;
  onOpenTraceDetail: (traceId: string) => void;
  onSelectSpan: (span: OtlpWaterfallSpan | null) => void;
  onBackFromTrace: () => void;
  onCopy: (text: string) => void;
  onJumpToTraceLogs: (traceId: string) => void;
}

export function TracesTab({
  traces,
  tracesTotal,
  traceQuery,
  onTraceQueryChange,
  traceService,
  onTraceServiceChange,
  traceStatus,
  onTraceStatusChange,
  timeWindow,
  onTimeWindowChange,
  discoveredServices,
  selectedTrace,
  selectedSpan,
  onOpenTraceDetail,
  onSelectSpan,
  onBackFromTrace,
  onCopy,
  onJumpToTraceLogs,
}: TracesTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(otlpMessages);

  // Press Esc to exit Trace Waterfall back to Traces list (when no modal/drawer is open)
  useEffect(() => {
    if (!selectedTrace || selectedSpan !== null) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return;
      if (document.querySelector('[role="dialog"]')) return;
      e.preventDefault();
      onBackFromTrace();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [selectedTrace, selectedSpan, onBackFromTrace]);

  const traceColumns = useMemo<TableColumn<OtlpTraceSummary>[]>(
    () => [
      {
        key: "service",
        header: wt("col.service"),
        width: "150px",
        render: (row) => (
          <div className="flex items-center gap-1.5 flex-wrap">
            <span
              className={`text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] ${
                row.service === "midbox"
                  ? "bg-accent text-accent-fg font-semibold"
                  : "bg-subtle border border-line text-ink"
              }`}
            >
              {row.service}
            </span>
            {row.services.length > 1 && (
              <span className="text-[10.5px] text-faint">+{row.services.length - 1}</span>
            )}
          </div>
        ),
      },
      {
        key: "root_span",
        header: wt("col.rootOperation"),
        render: (row) => (
          <div className="min-w-0">
            <div className="font-semibold text-ink truncate max-w-[380px]" title={row.root_span}>
              {row.root_span}
            </div>
            <div className="text-[11px] text-faint font-mono">{shortId(row.trace_id, 16)}</div>
          </div>
        ),
      },
      {
        key: "status",
        header: wt("col.status"),
        width: "92px",
        render: (row) => (
          <span
            className={`inline-flex items-center gap-1 text-[11px] font-medium px-2 py-0.5 rounded-full ${
              row.has_error ? "bg-err-soft text-err" : "bg-ok-soft text-ok"
            }`}
          >
            {row.has_error ? (
              <AlertCircle className="w-3 h-3" />
            ) : (
              <CheckCircle2 className="w-3 h-3" />
            )}
            {row.status}
          </span>
        ),
      },
      {
        key: "spans",
        header: wt("col.spans"),
        width: "80px",
        align: "right",
        render: (row) => (
          <span className="text-muted">
            {row.span_count}
            {row.error_count > 0 && (
              <span className="text-err">{wt("traces.errInline", { count: row.error_count })}</span>
            )}
          </span>
        ),
      },
      {
        key: "duration",
        header: wt("col.duration"),
        width: "104px",
        align: "right",
        render: (row) => <span className="font-semibold text-ink">{formatDurationMs(row.duration_ms)}</span>,
      },
      {
        key: "time",
        header: wt("col.timestamp"),
        width: "116px",
        align: "right",
        render: (row) => <span className="text-faint">{formatNanoTime(row.start_time_unix_nano)}</span>,
      },
    ],
    [wt],
  );

  return (
    <>
      {selectedTrace ? (
        <TraceWaterfallView
          trace={selectedTrace}
          selectedSpanId={selectedSpan?.span_id ?? null}
          onSelectSpan={(sp) => onSelectSpan(sp)}
          onBack={onBackFromTrace}
          onCopy={onCopy}
          onOpenLogs={onJumpToTraceLogs}
        />
      ) : (
        <ResourceTable
          title={wt("tab.traces")}
          filter={traceQuery}
          filterPlaceholder={wt("traces.searchPlaceholder")}
          onFilterChange={onTraceQueryChange}
          summary={wt("traces.countSummary", { count: tracesTotal.toLocaleString() })}
          actions={
            <div className="flex items-center gap-1.5 flex-wrap">
              <select
                aria-label={wt("traces.filterServiceAria")}
                value={traceService}
                onChange={(e) => onTraceServiceChange(e.target.value)}
                className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
              >
                <option value="">{wt("filter.allServices")}</option>
                {discoveredServices.map((svc) => (
                  <option key={svc} value={svc}>
                    {svc === "midbox" ? wt("filter.midboxSelf") : svc}
                  </option>
                ))}
              </select>
              <select
                aria-label={wt("traces.filterStatusAria")}
                value={traceStatus}
                onChange={(e) => onTraceStatusChange(e.target.value as TraceStatusFilter)}
                className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
              >
                <option value="all">{wt("traces.statusAll")}</option>
                <option value="ok">{wt("traces.statusOk")}</option>
                <option value="error">{wt("traces.statusError")}</option>
              </select>
              <select
                aria-label={wt("traces.filterWindowAria")}
                value={timeWindow}
                onChange={(e) => onTimeWindowChange(e.target.value as TimeWindowKey)}
                className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
              >
                {TIME_WINDOW_OPTIONS.map((opt) => (
                  <option key={opt.id} value={opt.id}>
                    {opt.id === "all" ? wt("filter.allTime") : opt.label}
                  </option>
                ))}
              </select>
            </div>
          }
          columns={traceColumns}
          rows={traces}
          rowKey={(r) => r.trace_id}
          onRowClick={(row) => onOpenTraceDetail(row.trace_id)}
          emptyText={wt("traces.empty")}
        />
      )}

      {/* Span Detail SlideDrawer */}
      <SlideDrawer
        open={selectedSpan !== null}
        title={selectedSpan?.name ?? wt("span.detailTitle")}
        subtitle={
          selectedSpan
            ? `${selectedSpan.service} · span ${selectedSpan.span_id} · ${formatDurationMs(selectedSpan.duration_ms)}`
            : undefined
        }
        size="lg"
        onClose={() => onSelectSpan(null)}
        headerActions={
          selectedSpan ? (
            <Button
              size="xs"
              variant="default"
              onClick={() => onJumpToTraceLogs(selectedSpan.trace_id)}
            >
              <FileText className="w-3 h-3" />
              <span>{wt("tab.logs")}</span>
            </Button>
          ) : undefined
        }
      >
        {selectedSpan && (
          <div className="flex flex-col gap-4">
            <KeyValueTable
              keyHeader={wt("span.metadata")}
              valueHeader={t("common.value")}
              rows={[
                { key: "service.name", value: selectedSpan.service },
                { key: "trace_id", value: selectedSpan.trace_id },
                { key: "span_id", value: selectedSpan.span_id },
                { key: "parent_span_id", value: selectedSpan.parent_span_id || wt("span.root") },
                { key: "kind", value: selectedSpan.kind || "UNSPECIFIED" },
                {
                  key: "status",
                  value: selectedSpan.status_message
                    ? `${selectedSpan.status_code}: ${selectedSpan.status_message}`
                    : selectedSpan.status_code,
                },
                { key: "duration", value: formatDurationMs(selectedSpan.duration_ms) },
                { key: "start_time", value: formatNanoTime(selectedSpan.start_time_unix_nano) },
                { key: "end_time", value: formatNanoTime(selectedSpan.end_time_unix_nano) },
              ]}
            />

            {mapToKeyValueRows(selectedSpan.attributes).length > 0 && (
              <div className="flex flex-col gap-1.5">
                <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                  {wt("span.attributes")}
                </div>
                <KeyValueTable
                  keyHeader={t("common.attribute")}
                  valueHeader={t("common.value")}
                  rows={mapToKeyValueRows(selectedSpan.attributes)}
                />
              </div>
            )}

            {selectedSpan.events && selectedSpan.events.length > 0 && (
              <div className="flex flex-col gap-2">
                <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                  {wt("span.eventsCount", { count: selectedSpan.events.length })}
                </div>
                {selectedSpan.events.map((ev, idx) => (
                  <div
                    key={`${ev.name}-${idx}`}
                    className="border border-line rounded-[8px] p-3 bg-subtle flex flex-col gap-2"
                  >
                    <div className="flex items-center justify-between gap-2 font-mono text-[12px]">
                      <span className="font-semibold text-ink">{ev.name}</span>
                      <span className="text-faint">{formatNanoTime(ev.time_unix_nano)}</span>
                    </div>
                    {mapToKeyValueRows(ev.attributes).length > 0 && (
                      <KeyValueTable
                        keyHeader={t("common.attribute")}
                        valueHeader={t("common.value")}
                        rows={mapToKeyValueRows(ev.attributes)}
                      />
                    )}
                  </div>
                ))}
              </div>
            )}

            {mapToKeyValueRows(selectedSpan.resource_attributes).length > 0 && (
              <div className="flex flex-col gap-1.5">
                <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                  {wt("span.resourceAttributes")}
                </div>
                <KeyValueTable
                  keyHeader={wt("span.resource")}
                  valueHeader={t("common.value")}
                  rows={mapToKeyValueRows(selectedSpan.resource_attributes)}
                />
              </div>
            )}

            <JsonCodeBlock
              label={wt("span.rawJson")}
              value={selectedSpan}
              onCopy={onCopy}
              maxHeight="max-h-[260px]"
            />
          </div>
        )}
      </SlideDrawer>
    </>
  );
}
