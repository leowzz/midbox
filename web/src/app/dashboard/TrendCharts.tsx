import { useCallback, useEffect, useId, useState } from "react";
import { Loader2 } from "lucide-react";
import { useI18n } from "@/i18n";
import type { DashboardPoint } from "./types";
import { formatTimeShort } from "./utils";

// Measure the chart container width so custom SVG charts render 1:1 without horizontal letterboxing.
export function useChartWidth(fallback = 560) {
  const [node, setNode] = useState<HTMLDivElement | null>(null);
  const [width, setWidth] = useState(fallback);

  const ref = useCallback((el: HTMLDivElement | null) => {
    setNode(el);
  }, []);

  useEffect(() => {
    if (!node) return;
    const update = () => {
      const next = Math.max(260, Math.round(node.clientWidth));
      setWidth((prev) => (Math.abs(prev - next) >= 2 ? next : prev));
    };
    update();
    if (typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(update);
    ro.observe(node);
    return () => ro.disconnect();
  }, [node]);

  return { ref, width };
}

// --- Inline KPI Sparkline ---

export function MiniSparkline({
  points,
  stroke = "var(--accent)",
}: {
  points: DashboardPoint[];
  stroke?: string;
}) {
  const gradId = useId().replace(/:/g, "");
  const w = 104;
  const h = 30;
  const padY = 4;

  if (points.length === 0) {
    return (
      <svg viewBox={`0 0 ${w} ${h}`} className="w-[104px] h-[30px] shrink-0 opacity-45" aria-hidden="true">
        <line
          x1="2"
          x2={w - 2}
          y1={h / 2}
          y2={h / 2}
          stroke="var(--border-strong)"
          strokeDasharray="2 3"
          strokeWidth="1.2"
        />
      </svg>
    );
  }

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (minV === maxV) {
    const d = minV === 0 ? 1 : Math.abs(minV) * 0.2;
    minV = Math.max(0, minV - d);
    maxV = maxV + d;
  }
  const rangeV = maxV - minV || 1;
  const innerH = h - padY * 2;

  const coords = points.map((p, i) => {
    const x = points.length === 1 ? w / 2 : 2 + (i / (points.length - 1)) * (w - 6);
    const y = padY + innerH - ((p.value - minV) / rangeV) * innerH;
    return { x, y };
  });

  const line = coords
    .map((c, i) => `${i === 0 ? "M" : "L"}${c.x.toFixed(1)},${c.y.toFixed(1)}`)
    .join(" ");
  const area =
    coords.length > 1
      ? `${line} L${coords[coords.length - 1].x.toFixed(1)},${h} L${coords[0].x.toFixed(1)},${h} Z`
      : "";
  const last = coords[coords.length - 1];

  return (
    <svg viewBox={`0 0 ${w} ${h}`} className="w-[104px] h-[30px] shrink-0" aria-hidden="true">
      <defs>
        <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={stroke} stopOpacity="0.18" />
          <stop offset="100%" stopColor={stroke} stopOpacity="0.01" />
        </linearGradient>
      </defs>
      {area && <path d={area} fill={`url(#${gradId})`} />}
      {coords.length > 1 && (
        <path
          d={line}
          fill="none"
          stroke={stroke}
          strokeWidth="1.75"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      )}
      <circle cx={last.x} cy={last.y} r="2.4" fill={stroke} />
    </svg>
  );
}

// --- Interactive Single-Series Area Chart (Process Memory / Goroutines) ---

export function AreaTrendChart({
  title,
  points,
  formatVal,
  formatAxis,
  stroke = "var(--accent)",
  warming = false,
  integer = false,
  zeroBaseline = false,
}: {
  title: string;
  points: DashboardPoint[];
  formatVal: (v: number) => string;
  formatAxis: (v: number) => string;
  stroke?: string;
  warming?: boolean;
  integer?: boolean;
  zeroBaseline?: boolean;
}) {
  const { t } = useI18n();
  const gradId = useId().replace(/:/g, "");
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const { ref: containerRef, width: measuredWidth } = useChartWidth(560);

  const width = Math.max(260, measuredWidth - 12);
  const height = 136;
  const padL = 44;
  const padR = 12;
  const padT = 12;
  const padB = 22;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;

  if (points.length === 0) {
    return (
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between text-[12px]">
          <span className="font-medium text-ink">{title}</span>
          <span className="font-mono text-[11px] text-faint tnum">
            {warming ? t("dashboard.collectingSample") : t("dashboard.noSamples")}
          </span>
        </div>
        <div className="h-[132px] rounded-[8px] border border-line bg-subtle grid place-items-center text-[12px] text-faint">
          {warming ? (
            <span className="inline-flex items-center gap-2">
              <Loader2 className="w-3.5 h-3.5 animate-spin" />
              <span>{t("dashboard.waitingTelemetry")}</span>
            </span>
          ) : (
            t("dashboard.noSamplesYet")
          )}
        </div>
      </div>
    );
  }

  const vals = points.map((p) => p.value);
  let minV = Math.min(...vals);
  let maxV = Math.max(...vals);
  if (zeroBaseline) {
    minV = 0;
    if (integer) {
      maxV = Math.max(2, Math.ceil(maxV * 1.15));
      if (maxV % 2 !== 0) {
        maxV += 1;
      }
    } else {
      maxV = maxV <= 0 ? 1 : maxV * 1.15;
    }
  } else if (integer) {
    if (minV === maxV) {
      const base = Math.round(minV);
      if (base <= 0) {
        minV = 0;
        maxV = 2;
      } else {
        const pad = Math.max(1, Math.ceil(base * 0.15));
        minV = Math.max(0, base - pad);
        maxV = base + pad;
      }
    } else {
      const span = maxV - minV;
      minV = Math.max(0, Math.floor(minV - span * 0.1));
      maxV = Math.ceil(maxV + span * 0.1);
    }
    if (maxV - minV < 2) {
      maxV = minV + 2;
    }
    if ((maxV - minV) % 2 !== 0) {
      maxV += 1;
    }
  } else if (minV === maxV) {
    const pad = minV === 0 ? 1 : Math.abs(minV) * 0.15;
    minV = Math.max(0, minV - pad);
    maxV = maxV + pad;
  } else {
    const span = maxV - minV;
    minV = Math.max(0, minV - span * 0.1);
    maxV = maxV + span * 0.1;
  }
  const rangeV = maxV - minV || 1;
  const midV = (minV + maxV) / 2;

  const minTs = points[0].timestamp_ns;
  const maxTs = points[points.length - 1].timestamp_ns;
  const rangeTs = maxTs - minTs;

  const coords = points.map((p, idx) => {
    const x =
      points.length === 1
        ? padL + innerW / 2
        : rangeTs > 0
          ? padL + ((p.timestamp_ns - minTs) / rangeTs) * innerW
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

  const activeIdx = hoverIdx !== null && hoverIdx < coords.length ? hoverIdx : null;
  const hovered = activeIdx !== null ? coords[activeIdx] : null;
  const latest = coords[coords.length - 1];

  const handlePointerMove = (e: React.MouseEvent<SVGRectElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    if (rect.width <= 0) return;
    const relX = ((e.clientX - rect.left) / rect.width) * innerW + padL;
    let best = 0;
    let bestDist = Infinity;
    for (let i = 0; i < coords.length; i++) {
      const d = Math.abs(coords[i].x - relX);
      if (d < bestDist) {
        bestDist = d;
        best = i;
      }
    }
    setHoverIdx(best);
  };

  const tooltipLeftPct = hovered ? (hovered.x / width) * 100 : 0;
  const flipTooltip = tooltipLeftPct > 62;

  return (
    <div className="flex flex-col gap-1.5">
      <div className="flex items-center justify-between gap-2 text-[12px]">
        <span className="font-medium text-ink">{title}</span>
        <span className="font-mono text-[11.5px] tnum">
          {hovered ? (
            <>
              <span className="text-ink font-semibold">{formatVal(hovered.point.value)}</span>
              <span className="text-faint ml-1.5">{formatTimeShort(hovered.point.timestamp_ns)}</span>
            </>
          ) : (
            <span className="text-ink font-semibold">{formatVal(latest.point.value)}</span>
          )}
        </span>
      </div>

      <div
        ref={containerRef}
        className="relative rounded-[8px] border border-line bg-subtle/40 px-1.5 pt-1 pb-0.5"
      >
        <svg
          viewBox={`0 0 ${width} ${height}`}
          style={{ height }}
          className="w-full select-none block"
          role="img"
          aria-label={t("dashboard.trendChartAria", { title })}
        >
          <defs>
            <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={stroke} stopOpacity="0.16" />
              <stop offset="100%" stopColor={stroke} stopOpacity="0.01" />
            </linearGradient>
          </defs>

          {[
            { y: padT, label: formatAxis(maxV) },
            { y: padT + innerH / 2, label: formatAxis(midV) },
            { y: padT + innerH, label: formatAxis(minV) },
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

          {areaPath && <path d={areaPath} fill={`url(#${gradId})`} />}
          {coords.length > 1 && (
            <path
              d={linePath}
              fill="none"
              stroke={stroke}
              strokeWidth="1.9"
              strokeLinejoin="round"
              strokeLinecap="round"
            />
          )}

          {hovered && (
            <line
              x1={hovered.x}
              x2={hovered.x}
              y1={padT}
              y2={padT + innerH}
              stroke="var(--border-strong)"
              strokeDasharray="2 2"
              strokeWidth="1"
            />
          )}

          {hovered ? (
            <circle
              cx={hovered.x}
              cy={hovered.y}
              r="4"
              fill={stroke}
              stroke="var(--surface)"
              strokeWidth="1.8"
            />
          ) : (
            <circle cx={latest.x} cy={latest.y} r="3" fill={stroke} />
          )}

          <text
            x={padL}
            y={height - 5}
            textAnchor="start"
            fill="var(--text-subtle)"
            fontSize="10"
            fontFamily="var(--font-mono)"
          >
            {formatTimeShort(points[0].timestamp_ns)}
          </text>
          {points.length > 2 && (
            <text
              x={padL + innerW / 2}
              y={height - 5}
              textAnchor="middle"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(points[Math.floor(points.length / 2)].timestamp_ns)}
            </text>
          )}
          {points.length > 1 && (
            <text
              x={width - padR}
              y={height - 5}
              textAnchor="end"
              fill="var(--text-subtle)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatTimeShort(points[points.length - 1].timestamp_ns)}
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
            onMouseLeave={() => setHoverIdx(null)}
          />
        </svg>

        {hovered && (
          <div
            style={{
              left: `${Math.min(96, Math.max(4, tooltipLeftPct))}%`,
              transform: flipTooltip ? "translate(-105%, 0)" : "translate(6%, 0)",
            }}
            className="pointer-events-none absolute top-2 z-20 bg-surface border border-line-strong rounded-[7px] px-2.5 py-1.5 shadow-md font-mono text-[11px] tnum whitespace-nowrap"
          >
            <div className="text-faint text-[10px]">{formatTimeShort(hovered.point.timestamp_ns)}</div>
            <div className="text-ink font-semibold mt-0.5">{formatVal(hovered.point.value)}</div>
          </div>
        )}
      </div>
    </div>
  );
}
