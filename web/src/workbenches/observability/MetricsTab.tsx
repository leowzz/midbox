import { useEffect, useMemo, type Dispatch, type SetStateAction } from "react";
import { Activity } from "lucide-react";
import { EmptyState } from "@/components/ui";
import {
  SplitBrowser,
  StructuredTable,
  type BrowserItem,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import { MetricSparklineChart } from "./MetricSparklineChart";
import type {
  MetricDimensionGroup,
  MetricStats,
  OtlpMetricPoint,
  OtlpMetricSeries,
  TimeWindowKey,
} from "./types";
import {
  formatMetricNumber,
  formatMetricUnit,
  formatNanoTime,
  mapToKeyValueRows,
  metricPointSeriesDescriptor,
  TIME_WINDOW_OPTIONS,
} from "./utils";

interface MetricsTabProps {
  metricFilter: string;
  onMetricFilterChange: (value: string) => void;
  onMetricFilterSubmit: (override?: string) => void;
  metricService: string;
  onMetricServiceChange: (value: string) => void;
  timeWindow: TimeWindowKey;
  onTimeWindowChange: (value: TimeWindowKey) => void;
  discoveredServices: string[];
  metricSeries: OtlpMetricSeries[];
  selectedMetricKey: string | null;
  onSelectMetricKey: (id: string) => void;
  selectedMetricPoints: OtlpMetricPoint[];
  selectedMetricMeta: OtlpMetricSeries | null;
  selectedDimensionKey: string | null;
  onSelectDimensionKey: Dispatch<SetStateAction<string | null>>;
}

export function MetricsTab({
  metricFilter,
  onMetricFilterChange,
  onMetricFilterSubmit,
  metricService,
  onMetricServiceChange,
  timeWindow,
  onTimeWindowChange,
  discoveredServices,
  metricSeries,
  selectedMetricKey,
  onSelectMetricKey,
  selectedMetricPoints,
  selectedMetricMeta,
  selectedDimensionKey,
  onSelectDimensionKey,
}: MetricsTabProps) {
  const { t } = useI18n();
  const wt = useScopedT(otlpMessages);

  // Group multi-dimensional metric points (e.g. midbox.service.* by midbox.service) into clean series
  const metricDimensionGroups = useMemo<MetricDimensionGroup[]>(() => {
    if (selectedMetricPoints.length === 0) return [];
    const projects = new Set<string>();
    for (const p of selectedMetricPoints) {
      const pr = p.attributes?.["midbox.project"];
      if (pr) projects.add(String(pr));
    }
    const multiProject = projects.size > 1;
    const defaultLabel = wt("metrics.defaultSeries");
    const map = new Map<string, MetricDimensionGroup>();
    for (const p of selectedMetricPoints) {
      const desc = metricPointSeriesDescriptor(p, multiProject, defaultLabel);
      const existing = map.get(desc.key);
      if (existing) {
        existing.points.push(p);
      } else {
        map.set(desc.key, { key: desc.key, label: desc.label, points: [p] });
      }
    }
    return Array.from(map.values()).sort((a, b) => a.label.localeCompare(b.label));
  }, [selectedMetricPoints, wt]);

  useEffect(() => {
    if (metricDimensionGroups.length === 0) {
      onSelectDimensionKey(null);
      return;
    }
    onSelectDimensionKey((prev) =>
      prev && metricDimensionGroups.some((g) => g.key === prev)
        ? prev
        : metricDimensionGroups[0].key,
    );
  }, [metricDimensionGroups, onSelectDimensionKey]);

  const activeMetricPoints = useMemo(() => {
    if (metricDimensionGroups.length <= 1) return selectedMetricPoints;
    const chosen =
      metricDimensionGroups.find((g) => g.key === selectedDimensionKey) ??
      metricDimensionGroups[0];
    return chosen ? chosen.points : selectedMetricPoints;
  }, [metricDimensionGroups, selectedDimensionKey, selectedMetricPoints]);

  const activeMetricStats = useMemo<MetricStats | null>(() => {
    if (activeMetricPoints.length === 0) return null;
    let min = activeMetricPoints[0].value;
    let max = activeMetricPoints[0].value;
    let sum = 0;
    let latest = activeMetricPoints[0];
    for (const p of activeMetricPoints) {
      if (p.time_unix_nano >= latest.time_unix_nano) latest = p;
      if (p.value < min) min = p.value;
      if (p.value > max) max = p.value;
      sum += p.value;
    }
    return {
      latest: latest.value,
      min,
      max,
      avg: sum / activeMetricPoints.length,
    };
  }, [activeMetricPoints]);

  const reversedMetricPoints = useMemo(
    () => [...activeMetricPoints].reverse(),
    [activeMetricPoints],
  );

  const metricBrowserItems = useMemo<BrowserItem[]>(
    () =>
      metricSeries.map((s) => ({
        id: `${s.service}::${s.name}`,
        label: s.name,
        sublabel:
          (s.series_count ?? 1) > 1
            ? wt("metrics.itemSeriesSub", { service: s.service, count: s.series_count })
            : wt("metrics.itemLatestSub", {
                service: s.service,
                value: formatMetricNumber(s.latest_value, s.unit),
              }),
        badge: s.self_monitor ? "midbox" : s.type,
        badgeClass: s.self_monitor
          ? "bg-accent text-accent-fg"
          : s.type === "histogram"
            ? "badge-hash"
            : s.type === "sum"
              ? "badge-string"
              : "badge-zset",
      })),
    [metricSeries, wt],
  );

  const metricPointColumns = useMemo<TableColumn<OtlpMetricPoint>[]>(
    () => [
      {
        key: "time",
        header: wt("col.timestamp"),
        width: "130px",
        render: (row) => <span className="text-muted">{formatNanoTime(row.time_unix_nano)}</span>,
      },
      {
        key: "value",
        header: t("common.value"),
        width: "130px",
        align: "right",
        render: (row) => (
          <span className="font-semibold text-ink">
            {formatMetricNumber(row.value, row.unit)}
          </span>
        ),
      },
      {
        key: "detail",
        header: wt("col.distribution"),
        width: "150px",
        render: (row) =>
          row.type === "histogram" ? (
            <span className="text-muted">
              n={row.count ?? 0}, sum={formatMetricNumber(row.sum ?? 0)}
            </span>
          ) : (
            <span className="text-faint">{row.type}</span>
          ),
      },
      {
        key: "attrs",
        header: wt("col.attributes"),
        render: (row) => {
          const pairs = mapToKeyValueRows(row.attributes);
          if (pairs.length === 0) return <span className="text-faint">-</span>;
          return (
            <div className="flex items-center gap-1.5 flex-wrap">
              {pairs.map((p) => (
                <span
                  key={p.key}
                  className="text-[11px] px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line text-muted"
                >
                  {p.key}={p.value}
                </span>
              ))}
            </div>
          );
        },
      },
    ],
    [t, wt],
  );

  return (
    <SplitBrowser
      filter={metricFilter}
      filterPlaceholder={wt("metrics.filterPlaceholder")}
      filterResetValue=""
      liveFilter
      onFilterChange={onMetricFilterChange}
      onFilterSubmit={onMetricFilterSubmit}
      countLabel={wt("metrics.seriesCount", { count: metricSeries.length })}
      toolbarExtra={
        <div className="flex items-center gap-1 shrink-0">
          <select
            aria-label={wt("metrics.filterServiceAria")}
            value={metricService}
            onChange={(e) => onMetricServiceChange(e.target.value)}
            className="field-input h-7 !py-0 !px-1.5 text-[11.5px] font-mono max-w-[82px]"
          >
            <option value="">{t("common.all")}</option>
            {discoveredServices.map((svc) => (
              <option key={svc} value={svc}>
                {svc}
              </option>
            ))}
          </select>
          <select
            aria-label={wt("metrics.filterWindowAria")}
            value={timeWindow}
            onChange={(e) => onTimeWindowChange(e.target.value as TimeWindowKey)}
            className="field-input h-7 !py-0 !px-1.5 text-[11.5px] font-mono max-w-[66px]"
          >
            {TIME_WINDOW_OPTIONS.map((opt) => (
              <option key={opt.id} value={opt.id}>
                {opt.id === "all" ? t("common.all") : opt.label}
              </option>
            ))}
          </select>
        </div>
      }
      items={metricBrowserItems}
      selectedId={selectedMetricKey}
      emptyText={wt("metrics.empty")}
      onSelect={onSelectMetricKey}
      detailHeader={
        selectedMetricMeta ? (
          <div className="flex items-center justify-between gap-2 w-full min-w-0 flex-wrap">
            <div className="flex items-center gap-2 min-w-0">
              <Activity className="w-3.5 h-3.5 text-muted shrink-0" />
              <span className="font-mono font-semibold text-[13px] text-ink truncate">
                {selectedMetricMeta.name}
              </span>
              {selectedMetricMeta.self_monitor && (
                <span className="text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] bg-accent text-accent-fg font-semibold shrink-0">
                  {wt("metrics.selfMonitorBadge")}
                </span>
              )}
            </div>
            <div className="flex items-center gap-2 text-[11.5px] font-mono tnum text-muted">
              <span>{selectedMetricMeta.service}</span>
              <span>·</span>
              <span className="uppercase">{selectedMetricMeta.type}</span>
              {formatMetricUnit(selectedMetricMeta.unit) && (
                <>
                  <span>·</span>
                  <span>
                    {wt("metrics.unitLabel", { unit: formatMetricUnit(selectedMetricMeta.unit) })}
                  </span>
                </>
              )}
            </div>
          </div>
        ) : (
          <span className="text-[12.5px] text-muted">{wt("metrics.selectSeries")}</span>
        )
      }
      detailBody={
        selectedMetricMeta ? (
          <div className="flex flex-col gap-4">
            {selectedMetricMeta.description && (
              <p className="m-0 text-[12.5px] text-muted">{selectedMetricMeta.description}</p>
            )}

            {metricDimensionGroups.length > 1 && (
              <div className="flex items-center gap-1.5 flex-wrap">
                <span className="text-[11px] font-mono uppercase tracking-[0.04em] text-faint mr-1">
                  {wt("metrics.seriesDimension")}
                </span>
                {metricDimensionGroups.map((g) => {
                  const active = g.key === selectedDimensionKey;
                  const lastPt = g.points[g.points.length - 1];
                  return (
                    <button
                      key={g.key}
                      type="button"
                      onClick={() => onSelectDimensionKey(g.key)}
                      className={`inline-flex items-center gap-1.5 h-6 px-2.5 rounded-[6px] text-[11.5px] font-mono tnum border cursor-pointer transition-colors ${
                        active
                          ? "bg-accent text-accent-fg border-accent font-semibold"
                          : "bg-subtle text-muted border-line hover:text-ink hover:border-line-strong"
                      }`}
                    >
                      <span>{g.label}</span>
                      {lastPt && (
                        <span className={active ? "opacity-80" : "text-faint"}>
                          {formatMetricNumber(lastPt.value, selectedMetricMeta.unit)}
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            )}

            <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5">
              <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                  {wt("metrics.statLatest")}
                </div>
                <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                  {formatMetricNumber(
                    activeMetricStats?.latest ?? selectedMetricMeta.latest_value,
                    selectedMetricMeta.unit,
                  )}
                </div>
              </div>
              <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                  {wt("metrics.statMin")}
                </div>
                <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                  {formatMetricNumber(
                    activeMetricStats?.min ?? selectedMetricMeta.min_value,
                    selectedMetricMeta.unit,
                  )}
                </div>
              </div>
              <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                  {wt("metrics.statAvg")}
                </div>
                <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                  {formatMetricNumber(
                    activeMetricStats?.avg ?? selectedMetricMeta.avg_value,
                    selectedMetricMeta.unit,
                  )}
                </div>
              </div>
              <div className="bg-subtle border border-line rounded-[8px] px-3 py-2">
                <div className="text-[10px] uppercase tracking-[0.04em] text-faint font-semibold">
                  {wt("metrics.statMax")}
                </div>
                <div className="font-mono font-semibold text-[14px] tnum text-ink mt-0.5">
                  {formatMetricNumber(
                    activeMetricStats?.max ?? selectedMetricMeta.max_value,
                    selectedMetricMeta.unit,
                  )}
                </div>
              </div>
            </div>

            <MetricSparklineChart
              points={activeMetricPoints}
              unit={selectedMetricMeta.unit}
            />

            <div className="flex flex-col gap-1.5">
              <div className="text-[11.5px] font-semibold text-muted uppercase tracking-[0.04em]">
                {wt("metrics.latestDataPoints")}
              </div>
              <StructuredTable
                columns={metricPointColumns}
                rows={reversedMetricPoints.slice(0, 80)}
                rowKey={(r, i) => `${r.time_unix_nano}-${i}`}
                emptyText={wt("metrics.noSamples")}
              />
            </div>
          </div>
        ) : (
          <EmptyState
            icon={<Activity className="w-4 h-4" />}
            title={wt("metrics.emptyTitle")}
            description={wt("metrics.emptyDesc")}
          />
        )
      }
    />
  );
}
