import { ArrowUpRight, Copy, Loader2 } from "lucide-react";
import { Button, EngineDot, SlideDrawer, StatusPill } from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";
import type { DashboardLogRecord, DashboardTraceDetail, DashboardTraceSummary } from "./types";
import {
  formatDurationMs,
  formatTimePrecise,
  getLogAttrString,
  mapToKeyValueRows,
  severityBadgeClass,
} from "./utils";

function AttrKeyValueTable({
  rows,
  keyHeader = "Key",
  valueHeader = "Value",
}: {
  rows: Array<{ key: string; value: string }>;
  keyHeader?: string;
  valueHeader?: string;
}) {
  return (
    <div className="border border-line rounded-[8px] overflow-x-auto bg-surface">
      <table className="w-full border-collapse font-mono text-[12px]">
        <thead>
          <tr>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em] whitespace-nowrap">
              {keyHeader}
            </th>
            <th className="text-left px-3 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
              {valueHeader}
            </th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.key} className="hover:bg-hover/60 transition-colors">
              <td className="px-3 py-2 border-b border-line/70 align-top text-muted whitespace-nowrap pr-4">
                {row.key}
              </td>
              <td className="px-3 py-2 border-b border-line/70 align-top text-ink break-words">
                {row.value}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function TraceInspectorDrawer({
  summary,
  detail,
  loading,
  onClose,
  onCopy,
  onOpenOtlpTraces,
}: {
  summary: DashboardTraceSummary | null;
  detail: DashboardTraceDetail | null;
  loading: boolean;
  onClose: () => void;
  onCopy: (text: string, label?: string) => void;
  onOpenOtlpTraces: () => void;
}) {
  const { t } = useI18n();

  return (
    <SlideDrawer
      open={summary !== null}
      title={summary?.root_span || t("dashboard.traceDetail")}
      subtitle={summary ? `trace_id: ${summary.trace_id}` : undefined}
      size="lg"
      onClose={onClose}
      headerActions={
        summary && (
          <Button size="xs" variant="default" onClick={onOpenOtlpTraces}>
            <span>{t("dashboard.otlpTraces")}</span>
            <ArrowUpRight className="w-3 h-3" />
          </Button>
        )
      }
    >
      {loading ? (
        <div className="py-10 grid place-items-center text-[12.5px] text-muted">
          <span className="inline-flex items-center gap-2">
            <Loader2 className="w-4 h-4 animate-spin" />
            <span>{t("dashboard.loadingSpans")}</span>
          </span>
        </div>
      ) : detail ? (
        <div className="flex flex-col gap-4">
          <div className="flex items-center gap-2 flex-wrap font-mono text-[12px] tnum">
            <StatusPill
              state={detail.has_error ? "error" : "running"}
              label={detail.has_error ? "ERROR" : "OK"}
            />
            <span className="text-ink font-semibold">
              {formatDurationMs(detail.duration_ms)}
            </span>
            <span className="text-faint">·</span>
            <span className="text-muted">
              {t("dashboard.spansCount", { count: detail.span_count })}
            </span>
            <span className="text-faint">·</span>
            <span className="text-muted">{formatTimePrecise(detail.start_time_unix_nano)}</span>
            <button
              type="button"
              onClick={() => onCopy(detail.trace_id, t("dashboard.copiedTraceId"))}
              className="ml-auto inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-muted hover:text-ink cursor-pointer text-[11px]"
            >
              <Copy className="w-3 h-3" />
              <span>{t("dashboard.copyId")}</span>
            </button>
          </div>

          <div className="border border-line rounded-[8px] overflow-hidden divide-y divide-line/70">
            {detail.spans.map((sp) => {
              const totalNs = Math.max(
                1,
                detail.end_time_unix_nano - detail.start_time_unix_nano,
              );
              const offsetPct = Math.max(
                0,
                Math.min(
                  100,
                  ((sp.start_time_unix_nano - detail.start_time_unix_nano) / totalNs) * 100,
                ),
              );
              const widthPct = Math.max(
                1.5,
                Math.min(
                  100 - offsetPct,
                  ((sp.end_time_unix_nano - sp.start_time_unix_nano) / totalNs) * 100,
                ),
              );
              const isErr = sp.status_code === "ERROR";
              const attrRows = mapToKeyValueRows(sp.attributes);
              return (
                <div key={sp.span_id} className="px-3.5 py-2.5 flex flex-col gap-2 bg-surface">
                  <div className="flex items-center justify-between gap-2">
                    <div
                      className="flex items-center gap-1.5 min-w-0"
                      style={{ paddingLeft: `${Math.min(sp.depth, 6) * 12}px` }}
                    >
                      {sp.depth > 0 && <span className="text-faint font-mono text-[11px]">└</span>}
                      <span
                        className={`font-mono text-[12px] font-medium truncate ${
                          isErr ? "text-err" : "text-ink"
                        }`}
                      >
                        {sp.name}
                      </span>
                    </div>
                    <span className="font-mono text-[11.5px] tnum text-muted shrink-0">
                      {formatDurationMs(sp.duration_ms)}
                    </span>
                  </div>
                  <div className="relative h-2 rounded-full bg-subtle overflow-hidden">
                    <div
                      style={{ left: `${offsetPct}%`, width: `${widthPct}%` }}
                      className={`absolute inset-y-0 rounded-full ${
                        isErr ? "bg-err" : "bg-accent"
                      }`}
                    />
                  </div>
                  {sp.status_message && (
                    <div className="text-[11.5px] font-mono text-err bg-err-soft px-2.5 py-1.5 rounded-[6px]">
                      {sp.status_message}
                    </div>
                  )}
                  {attrRows.length > 0 && (
                    <AttrKeyValueTable
                      rows={attrRows}
                      keyHeader={t("common.attribute")}
                      valueHeader={t("common.value")}
                    />
                  )}
                </div>
              );
            })}
          </div>
        </div>
      ) : (
        <div className="py-8 text-center text-[12.5px] text-faint">
          {t("dashboard.traceEvicted")}
        </div>
      )}
    </SlideDrawer>
  );
}

export function LogInspectorDrawer({
  log,
  onClose,
  onCopy,
  onOpenOtlpLogs,
}: {
  log: DashboardLogRecord | null;
  onClose: () => void;
  onCopy: (text: string, label?: string) => void;
  onOpenOtlpLogs: () => void;
}) {
  const { t } = useI18n();

  return (
    <SlideDrawer
      open={log !== null}
      title={t("dashboard.logRecord")}
      subtitle={log ? formatTimePrecise(log.time_unix_nano) : undefined}
      size="md"
      onClose={onClose}
      headerActions={
        <Button size="xs" variant="default" onClick={onOpenOtlpLogs}>
          <span>{t("dashboard.otlpLogs")}</span>
          <ArrowUpRight className="w-3 h-3" />
        </Button>
      }
    >
      {log && (
        <div className="flex flex-col gap-4">
          <div className="flex items-center gap-2 flex-wrap">
            <span
              className={`text-[11px] font-mono font-semibold px-2 py-0.5 rounded-[5px] ${severityBadgeClass(log.severity_text)}`}
            >
              {log.severity_text || "INFO"}
            </span>
            {(() => {
              const midboxSvc = getLogAttrString(log, "midbox.service");
              const midboxEvent = getLogAttrString(log, "midbox.event");
              if (!midboxSvc) {
                return <span className="text-[11.5px] font-mono text-muted">{log.service}</span>;
              }
              const svcVis = getEngineVisual(midboxSvc);
              return (
                <>
                  <span className="inline-flex items-center gap-1.5 text-[11px] font-mono font-medium px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                    <EngineDot colorVar={svcVis.colorVar} size={6} />
                    <span>{midboxSvc}</span>
                  </span>
                  {midboxEvent && (
                    <span className="text-[11px] font-mono text-faint">{midboxEvent}</span>
                  )}
                </>
              );
            })()}
            {log.trace_id && (
              <button
                type="button"
                onClick={() => onCopy(log.trace_id || "", t("dashboard.copiedTraceId"))}
                className="ml-auto inline-flex items-center gap-1 px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-[11px] font-mono text-muted hover:text-ink cursor-pointer"
              >
                <span>trace:{log.trace_id.slice(0, 12)}</span>
                <Copy className="w-3 h-3" />
              </button>
            )}
          </div>

          <div className="bg-code border border-line rounded-[8px] px-3.5 py-3 font-mono text-[12.5px] text-ink whitespace-pre-wrap break-words leading-relaxed">
            {log.body}
          </div>

          {mapToKeyValueRows(log.attributes).length > 0 && (
            <div className="flex flex-col gap-1.5">
              <div className="text-[11px] font-semibold uppercase tracking-[0.05em] text-faint">
                {t("dashboard.attributes")}
              </div>
              <AttrKeyValueTable
                rows={mapToKeyValueRows(log.attributes)}
                keyHeader={t("common.key")}
                valueHeader={t("common.value")}
              />
            </div>
          )}

          {mapToKeyValueRows(log.resource_attributes).length > 0 && (
            <div className="flex flex-col gap-1.5">
              <div className="text-[11px] font-semibold uppercase tracking-[0.05em] text-faint">
                {t("dashboard.resourceAttributes")}
              </div>
              <AttrKeyValueTable
                rows={mapToKeyValueRows(log.resource_attributes)}
                keyHeader={t("common.key")}
                valueHeader={t("common.value")}
              />
            </div>
          )}
        </div>
      )}
    </SlideDrawer>
  );
}
