import { useState } from "react";
import { formatBytes } from "@/api/client";
import { useScopedT } from "@/i18n";
import { otlpMessages } from "@/i18n/workbenches/otlp";
import type { OtlpMetricPoint } from "./types";
import { formatMetricNumber, formatNanoTime, isByteUnit } from "./utils";

interface MetricSparklineChartProps {
  points: OtlpMetricPoint[];
  unit?: string;
}

export function MetricSparklineChart({ points, unit }: MetricSparklineChartProps) {
  const wt = useScopedT(otlpMessages);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  if (points.length === 0) {
    return (
      <div className="h-[180px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12.5px] text-faint">
        {wt("metrics.chartEmpty")}
      </div>
    );
  }

  const width = 760;
  const height = 186;
  const padL = isByteUnit(unit) ? 66 : 56;
  const padR = 16;
  const padT = 16;
  const padB = 28;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (minV === maxV) {
    const delta = minV === 0 ? 1 : Math.abs(minV) * 0.2;
    minV = Math.max(0, minV - delta);
    maxV = maxV + delta;
  }
  const rangeV = maxV - minV || 1;

  const coords = points.map((p, idx) => {
    const x =
      points.length === 1
        ? padL + innerW / 2
        : padL + (idx / (points.length - 1)) * innerW;
    const y = padT + innerH - ((p.value - minV) / rangeV) * innerH;
    return { x, y, point: p };
  });

  const linePath = coords
    .map((c, idx) => `${idx === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(" ");
  const areaPath =
    coords.length > 1
      ? `${linePath} L${coords[coords.length - 1].x.toFixed(1)},${(padT + innerH).toFixed(1)} L${coords[0].x.toFixed(1)},${(padT + innerH).toFixed(1)} Z`
      : "";

  const activePoint = hoverIdx !== null ? coords[hoverIdx] : coords[coords.length - 1];
  const midV = (minV + maxV) / 2;

  return (
    <div className="border border-line rounded-[8px] bg-surface p-3 flex flex-col gap-2">
      <div className="flex items-center justify-between gap-2 text-[11.5px] font-mono tnum text-muted">
        <span>
          {activePoint
            ? `${formatMetricNumber(activePoint.point.value, unit)} @ ${formatNanoTime(activePoint.point.time_unix_nano)}`
            : "-"}
        </span>
        <span className="text-faint">{wt("metrics.samplesCount", { count: points.length })}</span>
      </div>
      <div className="w-full overflow-hidden">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-[180px] select-none"
          role="img"
          aria-label={wt("metrics.chartAria")}
          onMouseLeave={() => setHoverIdx(null)}
        >
          <defs>
            <linearGradient id="otlp-metric-fill" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--accent)" stopOpacity="0.18" />
              <stop offset="100%" stopColor="var(--accent)" stopOpacity="0.01" />
            </linearGradient>
          </defs>

          {/* Horizontal grid lines & Y-axis labels */}
          {[
            { y: padT, label: isByteUnit(unit) ? formatBytes(Math.max(0, maxV)) : formatMetricNumber(maxV) },
            { y: padT + innerH / 2, label: isByteUnit(unit) ? formatBytes(Math.max(0, midV)) : formatMetricNumber(midV) },
            { y: padT + innerH, label: isByteUnit(unit) ? formatBytes(Math.max(0, minV)) : formatMetricNumber(minV) },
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
                x={padL - 8}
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

          {/* Area & Line */}
          {areaPath && <path d={areaPath} fill="url(#otlp-metric-fill)" />}
          {coords.length > 1 && (
            <path
              d={linePath}
              fill="none"
              stroke="var(--accent)"
              strokeWidth="2"
              strokeLinejoin="round"
              strokeLinecap="round"
            />
          )}

          {/* Data point markers */}
          {coords.map((c, idx) => {
            const isHovered = hoverIdx === idx || (hoverIdx === null && idx === coords.length - 1);
            return (
              <g key={`${c.point.time_unix_nano}-${idx}`}>
                <circle
                  cx={c.x}
                  cy={c.y}
                  r={isHovered ? 4.5 : coords.length <= 40 ? 2.5 : 0}
                  fill={isHovered ? "var(--accent)" : "var(--surface)"}
                  stroke="var(--accent)"
                  strokeWidth="1.5"
                />
                <circle
                  cx={c.x}
                  cy={c.y}
                  r={10}
                  fill="transparent"
                  className="cursor-pointer"
                  onMouseEnter={() => setHoverIdx(idx)}
                />
              </g>
            );
          })}

          {/* X-axis start / mid / end labels */}
          <text
            x={padL}
            y={height - 6}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatNanoTime(points[0].time_unix_nano)}
          </text>
          {points.length > 2 && (
            <text
              x={padL + innerW / 2}
              y={height - 6}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatNanoTime(points[Math.floor(points.length / 2)].time_unix_nano)}
            </text>
          )}
          {points.length > 1 && (
            <text
              x={width - padR}
              y={height - 6}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatNanoTime(points[points.length - 1].time_unix_nano)}
            </text>
          )}
        </svg>
      </div>
    </div>
  );
}
