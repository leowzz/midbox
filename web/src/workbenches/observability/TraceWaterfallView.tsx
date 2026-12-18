import { ArrowLeft, FileText } from "lucide-react";
import { Button, StatusPill } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import type { OtlpTraceDetail, OtlpWaterfallSpan } from "./types";
import { formatDurationMs } from "./utils";

interface TraceWaterfallViewProps {
  trace: OtlpTraceDetail;
  selectedSpanId: string | null;
  onSelectSpan: (span: OtlpWaterfallSpan) => void;
  onBack: () => void;
  onCopy: (text: string) => void;
  onOpenLogs: (traceId: string) => void;
}

export function TraceWaterfallView({
  trace,
  selectedSpanId,
  onSelectSpan,
  onBack,
  onCopy,
  onOpenLogs,
}: TraceWaterfallViewProps) {
  const wt = useScopedT(otlpMessages);
  const totalNs = Math.max(1, trace.end_time_unix_nano - trace.start_time_unix_nano);
  const ticks = [0, 0.25, 0.5, 0.75, 1];

  return (
    <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-w-0 min-h-0">
      {/* Header strip */}
      <div className="flex items-center justify-between gap-3 px-4 py-2.5 border-b border-line bg-subtle flex-wrap shrink-0">
        <div className="flex items-center gap-2.5 min-w-0 flex-wrap">
          <Button size="sm" variant="default" onClick={onBack}>
            <ArrowLeft className="w-3.5 h-3.5" />
            <span>{wt("waterfall.back")}</span>
          </Button>
          <span className="font-semibold text-[13.5px] text-ink truncate max-w-[320px]">
            {trace.root_span}
          </span>
          <StatusPill
            state={trace.has_error ? "error" : "running"}
            label={trace.has_error ? "ERROR" : "OK"}
          />
          <button
            type="button"
            onClick={() => onCopy(trace.trace_id)}
            title={wt("waterfall.copyTraceId")}
            className="text-[11.5px] font-mono tnum px-2 py-0.5 rounded-[5px] bg-code border border-line text-muted hover:text-ink cursor-pointer"
          >
            {trace.trace_id}
          </button>
        </div>

        <div className="flex items-center gap-2 text-[11.5px] font-mono tnum text-muted">
          <span>{wt("waterfall.spansCount", { count: trace.span_count })}</span>
          <span>·</span>
          <span className="text-ink font-semibold">{formatDurationMs(trace.duration_ms)}</span>
          <Button size="xs" variant="default" onClick={() => onOpenLogs(trace.trace_id)}>
            <FileText className="w-3 h-3" />
            <span>{wt("waterfall.correlatedLogs")}</span>
          </Button>
        </div>
      </div>

      {/* Timeline column header */}
      <div className="grid grid-cols-[minmax(240px,38%)_1fr] border-b border-line bg-surface px-4 py-1.5 text-[10.5px] font-mono text-faint shrink-0">
        <div className="uppercase tracking-[0.04em]">{wt("waterfall.serviceAndOp")}</div>
        <div className="relative h-4 normal-case">
          {ticks.map((frac) => (
            <span
              key={frac}
              style={{ left: `${frac * 100}%` }}
              className={`absolute top-0 tnum ${
                frac === 1
                  ? "-translate-x-full"
                  : frac === 0
                    ? ""
                    : "-translate-x-1/2"
              }`}
            >
              {formatDurationMs(trace.duration_ms * frac)}
            </span>
          ))}
        </div>
      </div>

      {/* Waterfall rows */}
      <div className="flex-1 overflow-y-auto min-h-0 divide-y divide-line/60">
        {trace.spans.map((sp) => {
          const offsetPct = Math.max(
            0,
            Math.min(100, ((sp.start_time_unix_nano - trace.start_time_unix_nano) / totalNs) * 100),
          );
          const rawWidthPct = ((sp.end_time_unix_nano - sp.start_time_unix_nano) / totalNs) * 100;
          const widthPct = Math.max(0.8, Math.min(100 - offsetPct, rawWidthPct));
          const isErr = sp.status_code === "ERROR";
          const isSelected = selectedSpanId === sp.span_id;

          return (
            <button
              key={`${sp.span_id}-${sp.start_time_unix_nano}`}
              type="button"
              onClick={() => onSelectSpan(sp)}
              className={`w-full grid grid-cols-[minmax(240px,38%)_1fr] items-center px-4 py-2 text-left cursor-pointer border-0 transition-colors ${
                isSelected
                  ? "bg-hover shadow-[inset_3px_0_0_var(--accent)]"
                  : "bg-transparent hover:bg-hover/60"
              }`}
            >
              {/* Indented hierarchy label */}
              <div
                className="flex items-center gap-1.5 min-w-0 pr-3"
                style={{ paddingLeft: `${Math.min(sp.depth, 8) * 16}px` }}
              >
                {sp.depth > 0 && (
                  <span className="text-faint font-mono text-[11px] shrink-0">└</span>
                )}
                <span
                  className={`text-[10px] font-mono px-1.5 py-[1px] rounded-[4px] shrink-0 ${
                    sp.service === "midbox"
                      ? "bg-accent text-accent-fg font-semibold"
                      : "bg-subtle border border-line text-muted"
                  }`}
                >
                  {sp.service}
                </span>
                <span
                  className={`text-[12px] font-mono truncate ${
                    isErr ? "text-err font-semibold" : "text-ink"
                  }`}
                  title={sp.name}
                >
                  {sp.name}
                </span>
              </div>

              {/* Relative horizontal duration bar */}
              <div className="relative h-6 flex items-center">
                {ticks.slice(1, -1).map((frac) => (
                  <span
                    key={frac}
                    style={{ left: `${frac * 100}%` }}
                    className="absolute inset-y-0 w-px bg-line/60 pointer-events-none"
                  />
                ))}
                <div
                  style={{
                    left: `${offsetPct}%`,
                    width: `${widthPct}%`,
                  }}
                  className={`absolute h-[14px] rounded-[4px] transition-opacity ${
                    isErr ? "bg-err" : "bg-accent/85"
                  }`}
                />
                <span
                  style={{
                    left:
                      offsetPct + widthPct > 82
                        ? `${Math.max(0, offsetPct - 1)}%`
                        : `${Math.min(99, offsetPct + widthPct + 1)}%`,
                  }}
                  className={`absolute text-[10.5px] font-mono tnum whitespace-nowrap ${
                    offsetPct + widthPct > 82 ? "-translate-x-full text-muted" : "text-muted"
                  }`}
                >
                  {formatDurationMs(sp.duration_ms)}
                </span>
              </div>
            </button>
          );
        })}
      </div>
    </div>
  );
}
