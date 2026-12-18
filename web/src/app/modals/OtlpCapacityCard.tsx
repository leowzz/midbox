import { useI18n } from "@/i18n";

function clampOptionInt(value: unknown, fallback: number, min: number, max: number): number {
  const n = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

function formatEstimateDuration(seconds: number, locale: "zh" | "en"): string {
  if (!Number.isFinite(seconds) || seconds < 1) {
    return locale === "zh" ? "不足 1 秒" : "< 1s";
  }
  const s = Math.floor(seconds);
  if (s < 60) {
    return locale === "zh" ? `约 ${s} 秒` : `≈ ${s}s`;
  }
  if (s < 3600) {
    const mins = Math.floor(s / 60);
    const remSec = s % 60;
    if (locale === "zh") {
      return remSec > 0 && mins < 10 ? `约 ${mins} 分钟 ${remSec} 秒` : `约 ${mins} 分钟`;
    }
    return remSec > 0 && mins < 10 ? `≈ ${mins}m ${remSec}s` : `≈ ${mins}m`;
  }
  if (s < 86400) {
    const hours = Math.floor(s / 3600);
    const mins = Math.floor((s % 3600) / 60);
    if (locale === "zh") {
      return mins > 0 ? `约 ${hours} 小时 ${mins} 分钟` : `约 ${hours} 小时`;
    }
    return mins > 0 ? `≈ ${hours}h ${mins}m` : `≈ ${hours}h`;
  }
  const days = Math.floor(s / 86400);
  const hours = Math.floor((s % 86400) / 3600);
  if (locale === "zh") {
    return hours > 0 ? `约 ${days} 天 ${hours} 小时` : `约 ${days} 天`;
  }
  return hours > 0 ? `≈ ${days}d ${hours}h` : `≈ ${days}d`;
}

function resolveSignalCap(value: unknown, fallback: number): number {
  const n = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(n) || n <= 0) return fallback;
  return Math.min(500000, Math.max(100, Math.trunc(n)));
}

export function OtlpCapacityCard({
  options,
  runningServiceCount,
}: {
  options: Record<string, unknown>;
  runningServiceCount: number;
}) {
  const { locale, t } = useI18n();

  const selfMonitor = options.self_monitor !== undefined ? Boolean(options.self_monitor) : true;
  const scrapeIntervalSec = clampOptionInt(options.scrape_interval_sec, 20, 1, 300);
  const maxRecords = clampOptionInt(options.max_records, 10000, 100, 500000);
  const maxSpans = resolveSignalCap(options.max_spans, maxRecords);
  const maxMetrics = resolveSignalCap(options.max_metrics, maxRecords);
  const maxLogs = resolveSignalCap(options.max_logs, maxRecords);
  const retentionHours = clampOptionInt(options.retention_hours, 6, 0, 8760);

  const engines = Math.max(1, runningServiceCount);
  const pointsPerScrape = 3 + engines * 6;
  const maxScrapes = Math.floor(maxMetrics / pointsPerScrape);
  const metricWindowSec = maxScrapes * scrapeIntervalSec;
  const retentionSec = retentionHours > 0 ? retentionHours * 3600 : Number.POSITIVE_INFINITY;
  const effectiveMetricSec = Math.min(metricWindowSec, retentionSec);
  const cappedByMetrics = metricWindowSec < retentionSec;

  const estTraces = Math.floor(maxSpans / 5);
  // Based on compact value-struct ring storage (live heap benchmark @ 100k each:
  // ~208 B/span, ~23 B/metric point, ~176 B/log) with headroom for attributes and GC.
  const peakMemMB = (maxSpans * 0.24 + maxMetrics * 0.03 + maxLogs * 0.2) / 1024;
  const formattedMemMB =
    peakMemMB >= 100 ? Math.round(peakMemMB).toLocaleString("en-US") : peakMemMB.toFixed(1);

  return (
    <div className="rounded-[9px] border border-line bg-subtle p-3 flex flex-col gap-2.5">
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <div className="flex items-center gap-1.5 min-w-0">
          <span
            className="w-1.5 h-1.5 rounded-full shrink-0"
            style={{ background: "var(--engine-otlp)" }}
          />
          <span className="text-[11px] font-semibold uppercase tracking-[0.06em] text-muted">
            {t("modal.otlpEstTitle")}
          </span>
        </div>
        <span className="text-[11px] font-mono tnum text-muted bg-surface border border-line px-1.5 py-0.5 rounded-[5px]">
          {t("modal.otlpEstPeakMem", { mb: formattedMemMB })}
        </span>
      </div>

      {selfMonitor ? (
        <div className="flex flex-col gap-1.5">
          <div className="flex items-baseline justify-between gap-2">
            <span className="text-[12px] text-muted">{t("modal.otlpEstMetricWindow")}</span>
            <span className="text-[13px] font-semibold font-mono tnum text-ink">
              {formatEstimateDuration(effectiveMetricSec, locale)}
            </span>
          </div>
          <div className="text-[11px] font-mono tnum text-faint leading-relaxed">
            {t("modal.otlpEstBreakdown", {
              interval: scrapeIntervalSec,
              engines,
              points: pointsPerScrape,
              scrapes: maxScrapes.toLocaleString("en-US"),
            })}
          </div>
          <div
            className={`text-[11.5px] leading-snug rounded-[6px] px-2.5 py-1.5 border ${
              cappedByMetrics
                ? "text-warn bg-warn-soft border-warn/20"
                : "text-ok bg-ok-soft border-ok/20"
            }`}
          >
            {cappedByMetrics
              ? t("modal.otlpEstCappedByMetrics")
              : t("modal.otlpEstCappedByRetention", { hours: retentionHours })}
          </div>
        </div>
      ) : (
        <div className="text-[11.5px] leading-snug text-muted bg-surface border border-line rounded-[6px] px-2.5 py-1.5 tnum">
          {t("modal.otlpEstSelfMonOff", {
            maxMetrics: maxMetrics.toLocaleString("en-US"),
          })}
        </div>
      )}

      <div className="pt-2 border-t border-line flex flex-col gap-1.5 text-[11.5px]">
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <span className="text-muted">{t("modal.otlpEstSpansLabel")}</span>
          <span className="font-mono tnum text-ink">
            {t("modal.otlpEstSpansValue", {
              spans: maxSpans.toLocaleString("en-US"),
              traces: estTraces.toLocaleString("en-US"),
            })}
          </span>
        </div>
        <div className="flex items-baseline justify-between gap-2 flex-wrap">
          <span className="text-muted">{t("modal.otlpEstLogsLabel")}</span>
          <span className="font-mono tnum text-ink">
            {t("modal.otlpEstLogsValue", {
              logs: maxLogs.toLocaleString("en-US"),
            })}
          </span>
        </div>
      </div>
    </div>
  );
}
