import { useId, useMemo, useState } from "react";
import { Loader2 } from "lucide-react";
import { EngineDot } from "@/components/ui";
import { useI18n } from "@/i18n";
import type { DashboardPoint, EngineChartSeries, EngineMetricKey } from "./types";
import { formatAxisValue, formatEngineMetricValue, formatTimeShort } from "./utils";

export function MultiEngineTrendChart({
  seriesList,
  metric,
  warming,
  onSelectKey,
  selectedKey,
}: {
  seriesList: EngineChartSeries[];
  metric: EngineMetricKey;
  warming: boolean;
  selectedKey: string | null;
  onSelectKey: (key: string | null) => void;
}) {
  const { t } = useI18n();
  const gradId = useId().replace(/:/g, "");
  const [hoverTs, setHoverTs] = useState<number | null>(null);

  const visibleSeries = useMemo(
    () => (selectedKey ? seriesList.filter((s) => s.key === selectedKey) : seriesList),
    [seriesList, selectedKey],
  );

  const allPoints = useMemo(() => {
    const pts: DashboardPoint[] = [];
    for (const s of visibleSeries) {
      for (const p of s.points) pts.push(p);
    }
    return pts;
  }, [visibleSeries]);

  const width = 560;
  const height = 226;
  const padL = metric === "storage_bytes" ? 62 : 48;
  const padR = 14;
  const padT = 14;
  const padB = 26;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  if (allPoints.length === 0) {
    return (
      <div className="h-[226px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12px] text-faint">
        {warming ? (
          <span className="inline-flex items-center gap-2">
            <Loader2 className="w-3.5 h-3.5 animate-spin" />
            <span>{t("dashboard.collectingEngineTelemetry")}</span>
          </span>
        ) : (
          t("dashboard.noEngineSamples")
        )}
      </div>
    );
  }

  let minTs = allPoints[0].timestamp_ns;
  let maxTs = allPoints[0].timestamp_ns;
  let minV = allPoints[0].value;
  let maxV = allPoints[0].value;
  for (const p of allPoints) {
    if (p.timestamp_ns < minTs) minTs = p.timestamp_ns;
    if (p.timestamp_ns > maxTs) maxTs = p.timestamp_ns;
    if (p.value < minV) minV = p.value;
    if (p.value > maxV) maxV = p.value;
  }

  // Anchor bottom at 0 for rate/count/storage charts when values are non-negative.
  const isIntegerMetric =
    metric === "items" || metric === "connections" || metric === "errors_total";
  if (minV >= 0) minV = 0;
  if (isIntegerMetric) {
    if (maxV <= 2) {
      maxV = 2;
    } else {
      maxV = Math.ceil(maxV * 1.1);
      if (maxV % 2 !== 0) maxV += 1;
    }
  } else if (minV === maxV) {
    if (metric === "storage_bytes") {
      maxV = minV === 0 ? 1024 : maxV * 1.25;
    } else {
      maxV = minV === 0 ? 2 : maxV * 1.25;
    }
  } else {
    maxV = maxV + (maxV - minV) * 0.1;
  }

  const rangeTs = maxTs - minTs;
  const rangeV = maxV - minV || 1;
  const midV = (minV + maxV) / 2;

  const xForTs = (ts: number) =>
    rangeTs > 0 ? padL + ((ts - minTs) / rangeTs) * innerW : padL + innerW / 2;
  const yForVal = (val: number) => padT + innerH - ((val - minV) / rangeV) * innerH;

  const plotted = visibleSeries.map((s) => {
    const coords = s.points.map((p) => ({
      x: xForTs(p.timestamp_ns),
      y: yForVal(p.value),
      point: p,
    }));
    const linePath = coords
      .map((c, idx) => `${idx === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
      .join(" ");
    const areaPath =
      visibleSeries.length === 1 && coords.length > 1
        ? `${linePath} L${coords[coords.length - 1].x.toFixed(1)},${(padT + innerH).toFixed(1)} L${coords[0].x.toFixed(1)},${(padT + innerH).toFixed(1)} Z`
        : "";
    return { ...s, coords, linePath, areaPath };
  });

  // Collect sorted unique timestamps for crisp snapping on pointer move.
  const uniqueTimestamps = Array.from(new Set(allPoints.map((p) => p.timestamp_ns))).sort(
    (a, b) => a - b,
  );

  const handlePointerMove = (e: React.MouseEvent<SVGRectElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    if (rect.width <= 0 || uniqueTimestamps.length === 0) return;
    const frac = Math.min(1, Math.max(0, (e.clientX - rect.left) / rect.width));
    const targetTs = rangeTs > 0 ? minTs + frac * rangeTs : uniqueTimestamps[0];
    let bestTs = uniqueTimestamps[0];
    let bestDist = Infinity;
    for (const ts of uniqueTimestamps) {
      const d = Math.abs(ts - targetTs);
      if (d < bestDist) {
        bestDist = d;
        bestTs = ts;
      }
    }
    setHoverTs(bestTs);
  };

  const hoverSnapshot =
    hoverTs !== null
      ? plotted
          .map((s) => {
            if (s.coords.length === 0) return null;
            let best = s.coords[0];
            let bestDist = Math.abs(best.point.timestamp_ns - hoverTs);
            for (const c of s.coords) {
              const d = Math.abs(c.point.timestamp_ns - hoverTs);
              if (d < bestDist) {
                bestDist = d;
                best = c;
              }
            }
            return {
              key: s.key,
              label: s.label,
              color: s.color,
              coord: best,
            };
          })
          .filter((item): item is NonNullable<typeof item> => item !== null)
          .sort((a, b) => b.coord.point.value - a.coord.point.value)
      : null;

  const hoverX = hoverTs !== null ? xForTs(hoverTs) : null;
  const hoverPct = hoverX !== null ? (hoverX / width) * 100 : 0;
  const flipTooltip = hoverPct > 58;

  return (
    <div className="flex flex-col gap-2.5">
      <div className="relative rounded-[8px] border border-line bg-subtle/40 px-1.5 pt-1 pb-0.5">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-[226px] select-none block"
          role="img"
          aria-label={t("dashboard.engineTrendChartAria")}
        >
          {visibleSeries.length === 1 && (
            <defs>
              <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={visibleSeries[0].color} stopOpacity="0.18" />
                <stop offset="100%" stopColor={visibleSeries[0].color} stopOpacity="0.01" />
              </linearGradient>
            </defs>
          )}

          {[
            { y: padT, label: formatAxisValue(maxV, metric) },
            { y: padT + innerH / 2, label: formatAxisValue(midV, metric) },
            { y: padT + innerH, label: formatAxisValue(minV, metric) },
          ].map((tick) => (
            <g key={tick.y}>
              <line
                x1={padL}
                x2={width - padR}
                y1={tick.y}
                y2={tick.y}
                stroke="var(--border)"
                strokeDasharray="3 3"
                strokeWidth="1"
              />
              <text
                x={padL - 7}
                y={tick.y + 3.5}
                textAnchor="end"
                fill="var(--text-subtle)"
                fontSize="10"
                fontFamily="var(--font-mono)"
              >
                {tick.label}
              </text>
            </g>
          ))}

          {plotted.map((s) => (
            <g key={s.key}>
              {s.areaPath && <path d={s.areaPath} fill={`url(#${gradId})`} />}
              {s.coords.length > 1 ? (
                <path
                  d={s.linePath}
                  fill="none"
                  stroke={s.color}
                  strokeWidth="1.9"
                  strokeLinejoin="round"
                  strokeLinecap="round"
                />
              ) : (
                s.coords.length === 1 && (
                  <circle cx={s.coords[0].x} cy={s.coords[0].y} r="3.2" fill={s.color} />
                )
              )}
            </g>
          ))}

          {hoverX !== null && (
            <line
              x1={hoverX}
              x2={hoverX}
              y1={padT}
              y2={padT + innerH}
              stroke="var(--border-strong)"
              strokeDasharray="2 2"
              strokeWidth="1"
            />
          )}

          {hoverSnapshot &&
            hoverSnapshot.map((item) => (
              <circle
                key={item.key}
                cx={item.coord.x}
                cy={item.coord.y}
                r="3.8"
                fill={item.color}
                stroke="var(--surface)"
                strokeWidth="1.6"
              />
            ))}

          <text
            x={padL}
            y={height - 6}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatTimeShort(minTs)}
          </text>
          {rangeTs > 0 && (
            <text
              x={padL + innerW / 2}
              y={height - 6}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(Math.round((minTs + maxTs) / 2))}
            </text>
          )}
          {rangeTs > 0 && (
            <text
              x={width - padR}
              y={height - 6}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(maxTs)}
            </text>
          )}

          <rect
            x={padL}
            y={padT}
            width={innerW}
            height={innerH}
            fill="transparent"
            className="cursor-crosshair"
            onMouseMove={handlePointerMove}
            onMouseLeave={() => setHoverTs(null)}
          />
        </svg>

        {hoverSnapshot && hoverTs !== null && (
          <div
            style={{
              left: `${Math.min(96, Math.max(4, hoverPct))}%`,
              transform: flipTooltip ? "translate(-105%, 0)" : "translate(6%, 0)",
            }}
            className="pointer-events-none absolute top-2 z-20 bg-surface border border-line-strong rounded-[8px] px-2.5 py-2 shadow-md font-mono text-[11px] tnum min-w-[148px]"
          >
            <div className="text-faint text-[10px] mb-1">{formatTimeShort(hoverTs)}</div>
            <div className="flex flex-col gap-1">
              {hoverSnapshot.slice(0, 8).map((item) => (
                <div key={item.key} className="flex items-center justify-between gap-3">
                  <span className="inline-flex items-center gap-1.5 text-muted truncate">
                    <EngineDot colorVar={item.color} size={6} />
                    <span>{item.label}</span>
                  </span>
                  <span className="text-ink font-semibold whitespace-nowrap">
                    {formatEngineMetricValue(item.coord.point.value, metric)}
                  </span>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>

      {/* Interactive color legend */}
      {seriesList.length > 0 && (
        <div className="flex items-center flex-wrap gap-x-3 gap-y-1.5 text-[11.5px]">
          {seriesList.map((s) => {
            const active = selectedKey === null || selectedKey === s.key;
            return (
              <button
                key={s.key}
                type="button"
                onClick={() => onSelectKey(selectedKey === s.key ? null : s.key)}
                className={`inline-flex items-center gap-1.5 bg-transparent border-0 p-0 cursor-pointer transition-opacity ${
                  active ? "opacity-100 text-ink" : "opacity-40 text-muted hover:opacity-80"
                }`}
              >
                <EngineDot colorVar={s.color} size={7} />
                <span className="font-medium">{s.label}</span>
                <span className="font-mono text-muted tnum">
                  {formatEngineMetricValue(s.latest, metric)}
                </span>
              </button>
            );
          })}
        </div>
      )}
    </div>
  );
}
