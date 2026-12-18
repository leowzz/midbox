import { useMemo } from "react";
import { GitBranch, X } from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  ResourceTable,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import {
  extractKeyAttributes,
  extractLogComponent,
  extractLogEvent,
  formatFullLocalTime,
  formatLogTimestamp,
  getComponentDisplay,
  localDateKey,
} from "./logFormatters";
import type { OtlpLogRecord, TimeWindowKey } from "./types";
import {
  mapToKeyValueRows,
  severityBadgeClass,
  shortId,
  TIME_WINDOW_OPTIONS,
} from "./utils";

interface LogsTabProps {
  logs: OtlpLogRecord[];
  logsTotal: number;
  logQuery: string;
  onLogQueryChange: (value: string) => void;
  logService: string;
  onLogServiceChange: (value: string) => void;
  logComponent: string;
  onLogComponentChange: (value: string) => void;
  logComponents: string[];
  logSeverity: string;
  onLogSeverityChange: (value: string) => void;
  logTraceId: string;
  onLogTraceIdChange: (value: string) => void;
  timeWindow: TimeWindowKey;
  onTimeWindowChange: (value: TimeWindowKey) => void;
  discoveredServices: string[];
  selectedLog: OtlpLogRecord | null;
  onSelectLog: (log: OtlpLogRecord | null) => void;
  onJumpToTrace: (traceId: string) => void;
  onCopy: (text: string) => void;
}

export function LogsTab({
  logs,
  logsTotal,
  logQuery,
  onLogQueryChange,
  logService,
  onLogServiceChange,
  logComponent,
  onLogComponentChange,
  logComponents,
  logSeverity,
  onLogSeverityChange,
  logTraceId,
  onLogTraceIdChange,
  timeWindow,
  onTimeWindowChange,
  discoveredServices,
  selectedLog,
  onSelectLog,
  onJumpToTrace,
  onCopy,
}: LogsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(otlpMessages);

  const logsSpanMultipleDates = useMemo(() => {
    let firstDay: string | null = null;
    for (const row of logs) {
      const day = localDateKey(row.time_unix_nano);
      if (!day) continue;
      if (firstDay === null) {
        firstDay = day;
      } else if (day !== firstDay) {
        return true;
      }
    }
    return false;
  }, [logs]);

  const discoveredComponents = useMemo(() => {
    if (!logComponent || logComponents.some((c) => c.toLowerCase() === logComponent.toLowerCase())) {
      return logComponents;
    }
    return [logComponent, ...logComponents];
  }, [logComponent, logComponents]);

  const logColumns = useMemo<TableColumn<OtlpLogRecord>[]>(
    () => [
      {
        key: "time",
        header: wt("col.timestamp"),
        width: logsSpanMultipleDates ? "138px" : "98px",
        render: (row) => (
          <span
            className="text-faint font-mono tnum whitespace-nowrap"
            title={formatFullLocalTime(row.time_unix_nano)}
          >
            {formatLogTimestamp(row.time_unix_nano, logsSpanMultipleDates)}
          </span>
        ),
      },
      {
        key: "severity",
        header: wt("col.severity"),
        width: "76px",
        render: (row) => (
          <span
            className={`inline-block text-[10.5px] font-semibold px-2 py-0.5 rounded-[5px] uppercase whitespace-nowrap ${severityBadgeClass(row.severity_text)}`}
          >
            {row.severity_text}
          </span>
        ),
      },
      {
        key: "service",
        header: wt("col.service"),
        width: "110px",
        render: (row) => (
          <span
            className={`inline-block max-w-[120px] truncate text-[11px] px-1.5 py-0.5 rounded-[5px] whitespace-nowrap ${
              row.service === "midbox"
                ? "bg-accent text-accent-fg font-semibold"
                : "bg-subtle border border-line text-ink"
            }`}
            title={row.service}
          >
            {row.service}
          </span>
        ),
      },
      {
        key: "component",
        header: wt("col.component"),
        width: "112px",
        render: (row) => {
          const { value } = extractLogComponent(row);
          if (!value) return <span className="text-faint">—</span>;
          const display = getComponentDisplay(value);
          if (display.isMidbox) {
            return (
              <span
                className="inline-flex items-center gap-1.5 text-[11px] font-medium px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-ink whitespace-nowrap"
                title={value}
              >
                <span
                  className="w-[6px] h-[6px] rounded-full shrink-0"
                  style={{ backgroundColor: display.colorVar }}
                />
                <span>{display.label}</span>
              </span>
            );
          }
          return (
            <span
              className="inline-block max-w-[128px] truncate text-[11px] font-mono px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line/80 text-muted whitespace-nowrap"
              title={value}
            >
              {value}
            </span>
          );
        },
      },
      {
        key: "event",
        header: wt("col.event"),
        width: "164px",
        render: (row) => {
          const { value } = extractLogEvent(row);
          if (!value) return <span className="text-faint">—</span>;
          return (
            <span
              className="inline-block max-w-[180px] truncate text-[11px] font-mono bg-subtle border border-line px-1.5 py-0.5 rounded text-ink whitespace-nowrap"
              title={value}
            >
              {value}
            </span>
          );
        },
      },
      {
        key: "body",
        header: wt("col.message"),
        render: (row) => (
          <span
            className="block min-w-[200px] max-w-[380px] xl:max-w-[460px] truncate text-ink"
            title={row.body}
          >
            {row.body || "—"}
          </span>
        ),
      },
      {
        key: "attributes",
        header: wt("col.keyAttributes"),
        render: (row) => {
          const { pills, remaining, remainingTitle } = extractKeyAttributes(row, 4);
          if (pills.length === 0) return <span className="text-faint">—</span>;
          return (
            <div className="flex items-center gap-1 flex-wrap min-w-[180px]">
              {pills.map((pill) => (
                <span
                  key={pill.key}
                  title={pill.title}
                  className={`inline-block max-w-[210px] truncate text-[11px] font-mono px-1.5 py-[1px] rounded-[4px] whitespace-nowrap ${
                    pill.tone === "error"
                      ? "bg-err-soft text-err border border-err/25 font-medium"
                      : pill.tone === "warn"
                        ? "bg-warn-soft text-warn border border-warn/25 font-medium"
                        : "bg-subtle border border-line text-muted"
                  }`}
                >
                  {pill.text}
                </span>
              ))}
              {remaining > 0 && (
                <span
                  title={remainingTitle}
                  className="inline-block text-[10.5px] font-mono px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line/70 text-faint whitespace-nowrap"
                >
                  +{remaining}
                </span>
              )}
            </div>
          );
        },
      },
      {
        key: "trace",
        header: wt("col.traceId"),
        width: "118px",
        align: "right",
        render: (row) =>
          row.trace_id ? (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                onJumpToTrace(row.trace_id!);
              }}
              title={wt("logs.openTraceTitle", { id: row.trace_id })}
              className="inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-code border border-line text-[11px] font-mono text-ink hover:border-line-strong hover:bg-hover cursor-pointer whitespace-nowrap"
            >
              <GitBranch className="w-3 h-3 text-muted" />
              <span>{shortId(row.trace_id, 10)}</span>
            </button>
          ) : (
            <span className="text-faint">—</span>
          ),
      },
    ],
    [logsSpanMultipleDates, onJumpToTrace, wt],
  );

  return (
    <>
      <ResourceTable
        title={wt("tab.logs")}
        filter={logQuery}
        filterPlaceholder={wt("logs.searchPlaceholder")}
        onFilterChange={onLogQueryChange}
        summary={wt("logs.countSummary", { count: logsTotal.toLocaleString() })}
        actions={
          <div className="flex items-center gap-1.5 flex-wrap">
            {logTraceId && (
              <button
                type="button"
                onClick={() => onLogTraceIdChange("")}
                title={t("common.clearFilter")}
                aria-label={t("common.clearFilter")}
                className="inline-flex items-center gap-1 h-7 px-2 rounded-[6px] bg-code border border-line text-[11.5px] font-mono text-ink cursor-pointer hover:border-line-strong"
              >
                <span>trace:{shortId(logTraceId, 10)}</span>
                <X className="w-3 h-3 text-muted" />
              </button>
            )}
            <select
              aria-label={wt("logs.filterServiceAria")}
              value={logService}
              onChange={(e) => onLogServiceChange(e.target.value)}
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
              aria-label={wt("logs.filterComponentAria")}
              value={logComponent}
              onChange={(e) => onLogComponentChange(e.target.value)}
              className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
            >
              <option value="">{wt("filter.allComponents")}</option>
              {discoveredComponents.map((comp) => {
                const disp = getComponentDisplay(comp);
                return (
                  <option key={comp} value={comp}>
                    {disp.isMidbox ? disp.label : comp}
                  </option>
                );
              })}
            </select>
            <select
              aria-label={wt("logs.filterSeverityAria")}
              value={logSeverity}
              onChange={(e) => onLogSeverityChange(e.target.value)}
              className="field-input h-7 !py-0 !px-2 text-[12px] font-mono"
            >
              <option value="ALL">{wt("logs.allLevels")}</option>
              <option value="DEBUG">DEBUG</option>
              <option value="INFO">INFO</option>
              <option value="WARN">WARN</option>
              <option value="ERROR">ERROR</option>
              <option value="FATAL">FATAL</option>
            </select>
            <select
              aria-label={wt("logs.filterWindowAria")}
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
        columns={logColumns}
        rows={logs}
        rowKey={(r, idx) => `${r.time_unix_nano}-${r.span_id ?? ""}-${idx}`}
        onRowClick={(row) => onSelectLog(row)}
        emptyText={wt("logs.empty")}
      />

      <SlideDrawer
        open={selectedLog !== null}
        title={
          selectedLog ? `${selectedLog.severity_text} · ${selectedLog.service}` : wt("logs.detailTitle")
        }
        subtitle={selectedLog ? formatFullLocalTime(selectedLog.time_unix_nano) : undefined}
        size="md"
        onClose={() => onSelectLog(null)}
        headerActions={
          selectedLog?.trace_id ? (
            <Button
              size="xs"
              variant="primary"
              onClick={() => onJumpToTrace(selectedLog.trace_id!)}
            >
              <GitBranch className="w-3 h-3" />
              <span>{wt("logs.openTrace")}</span>
            </Button>
          ) : undefined
        }
      >
        {selectedLog && (
          <div className="flex flex-col gap-4">
            <div className="bg-code border border-line rounded-[8px] p-3 font-mono text-[12.5px] leading-relaxed whitespace-pre-wrap break-words text-ink">
              {selectedLog.body}
            </div>

            <KeyValueTable
              keyHeader={t("common.field")}
              valueHeader={t("common.value")}
              rows={[
                { key: "service", value: selectedLog.service },
                ...(extractLogComponent(selectedLog).value
                  ? [{ key: "component", value: extractLogComponent(selectedLog).value }]
                  : []),
                ...(extractLogEvent(selectedLog).value
                  ? [{ key: "event", value: extractLogEvent(selectedLog).value }]
                  : []),
                {
                  key: "severity",
                  value: `${selectedLog.severity_text} (${selectedLog.severity_number})`,
                },
                { key: "timestamp", value: formatFullLocalTime(selectedLog.time_unix_nano) },
                { key: "trace_id", value: selectedLog.trace_id || "-" },
                { key: "span_id", value: selectedLog.span_id || "-" },
              ]}
            />

            {mapToKeyValueRows(selectedLog.attributes).length > 0 && (
              <div className="flex flex-col gap-1.5">
                <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                  {wt("col.attributes")}
                </div>
                <KeyValueTable
                  keyHeader={t("common.attribute")}
                  valueHeader={t("common.value")}
                  rows={mapToKeyValueRows(selectedLog.attributes)}
                />
              </div>
            )}

            <JsonCodeBlock
              label={wt("logs.rawJson")}
              value={selectedLog}
              onCopy={onCopy}
              maxHeight="max-h-[240px]"
            />
          </div>
        )}
      </SlideDrawer>
    </>
  );
}
