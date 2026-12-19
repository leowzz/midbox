import { useMemo, useState } from "react";
import { ArrowDown, ArrowUp, ArrowUpDown, ArrowUpRight } from "lucide-react";
import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { StatusDot } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { dashboardRuntimeMessages } from "@/i18n/messages/dashboard_runtime";
import { getEngineVisual } from "@/workbenches/theme";
import type { DashboardServiceEntry, DashboardTotals } from "./types";
import { formatRate, serviceEntryKey } from "./utils";

const COLUMNS = [
  { key: "service", labelKey: "dashboard.colService", scoped: false, align: "left" },
  { key: "ops_per_sec", labelKey: "common.opsPerSec", scoped: false, align: "right" },
  { key: "ops_total", labelKey: "dashboard.colTotalOps", scoped: false, align: "right" },
  { key: "connections", labelKey: "common.connections", scoped: false, align: "right" },
  { key: "errors_total", labelKey: "common.errors", scoped: false, align: "right" },
  { key: "items", labelKey: "common.items", scoped: false, align: "right" },
  { key: "memory_bytes", labelKey: "col.memory", scoped: true, align: "right" },
  { key: "cpu_percent", labelKey: "col.cpu", scoped: true, align: "right" },
  { key: "storage_bytes", labelKey: "common.storage", scoped: false, align: "right" },
] as const;

type TelemetrySortKey = (typeof COLUMNS)[number]["key"];
type SortDirection = "desc" | "asc";

export function MiddlewareTelemetryTable({
  monitoredServices,
  serviceMap,
  multiProject,
  totals,
  isWarming,
  onOpenService,
}: {
  monitoredServices: DashboardServiceEntry[];
  serviceMap: Map<string, ServiceSnapshot>;
  multiProject: boolean;
  totals?: DashboardTotals;
  isWarming: boolean;
  onOpenService: (type: string, tab?: string) => void;
}) {
  const { t } = useI18n();
  const rt = useScopedT(dashboardRuntimeMessages);
  const [sortKey, setSortKey] = useState<TelemetrySortKey | null>(null);
  const [sortDir, setSortDir] = useState<SortDirection>("desc");

  const handleSort = (key: TelemetrySortKey) => {
    if (sortKey === key) {
      setSortDir((prev) => (prev === "desc" ? "asc" : "desc"));
    } else {
      setSortKey(key);
      setSortDir("desc");
    }
  };

  const rows = useMemo(() => {
    const decorated = monitoredServices.map((entry) => {
      const snap = serviceMap.get(entry.service);
      const vis = getEngineVisual(entry.service);
      const displayName = vis.navLabel ?? snap?.meta.display_name ?? entry.service;
      return {
        entry,
        snap,
        displayName,
        key: serviceEntryKey(entry),
      };
    });

    if (!sortKey) return decorated;

    const dir = sortDir === "desc" ? -1 : 1;
    const compareNameAsc = (
      a: (typeof decorated)[number],
      b: (typeof decorated)[number],
    ): number => {
      const byName = a.displayName.localeCompare(b.displayName, undefined, {
        sensitivity: "base",
      });
      if (byName !== 0) return byName;
      const byProject = (a.entry.project ?? "").localeCompare(b.entry.project ?? "", undefined, {
        sensitivity: "base",
      });
      if (byProject !== 0) return byProject;
      return a.entry.service.localeCompare(b.entry.service);
    };

    return decorated.sort((a, b) => {
      if (sortKey === "service") {
        return compareNameAsc(a, b) * dir;
      }
      const diff = (a.entry[sortKey] ?? 0) - (b.entry[sortKey] ?? 0);
      if (diff !== 0) return diff * dir;
      return compareNameAsc(a, b);
    });
  }, [monitoredServices, serviceMap, sortKey, sortDir]);

  const activeColCellBg = (key: TelemetrySortKey) =>
    sortKey === key ? "bg-subtle/50 group-hover:bg-transparent" : "";

  return (
    <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden">
      <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line flex-wrap">
        <div className="flex items-center gap-2">
          <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
            {t("dashboard.middlewareTelemetry")}
          </h2>
          <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
            {monitoredServices.length}
          </span>
        </div>
        {totals && (
          <span className="text-[11.5px] font-mono text-muted tnum">
            {t("dashboard.totalStorageAndItems", {
              storage: formatBytes(totals.total_storage_bytes),
              items: Math.round(totals.total_items).toLocaleString(),
            })}
          </span>
        )}
      </div>

      {monitoredServices.length === 0 ? (
        <div className="px-4 py-8 text-center text-[12.5px] text-faint">
          {isWarming
            ? t("dashboard.collectingMiddlewareMetrics")
            : t("dashboard.noMiddlewareMetrics")}
        </div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full border-collapse font-mono text-[12.5px] tnum">
            <thead>
              <tr>
                {COLUMNS.map((col) => {
                  const isActive = sortKey === col.key;
                  const label = col.scoped
                    ? rt(col.labelKey as keyof typeof dashboardRuntimeMessages.zh)
                    : t(col.labelKey as Parameters<typeof t>[0]);
                  const ariaSort = isActive
                    ? sortDir === "desc"
                      ? "descending"
                      : "ascending"
                    : "none";
                  const sortIcon = isActive ? (
                    sortDir === "desc" ? (
                      <ArrowDown className="w-3 h-3 shrink-0 text-ink" />
                    ) : (
                      <ArrowUp className="w-3 h-3 shrink-0 text-ink" />
                    )
                  ) : (
                    <ArrowUpDown className="w-3 h-3 shrink-0 opacity-30 group-hover:opacity-80 transition-opacity" />
                  );

                  return (
                    <th
                      key={col.key}
                      aria-sort={ariaSort}
                      className={`p-0 border-b border-line transition-colors ${
                        isActive ? "bg-hover/70" : "bg-subtle"
                      }`}
                    >
                      <button
                        type="button"
                        onClick={() => handleSort(col.key)}
                        title={
                          isActive
                            ? `${label} (${t(sortDir === "desc" ? "dashboard.sortDesc" : "dashboard.sortAsc")})`
                            : t("dashboard.sortByCol", { col: label })
                        }
                        className={`group w-full flex items-center gap-1 px-4 py-2.5 bg-transparent border-0 cursor-pointer select-none font-semibold text-[10.5px] uppercase tracking-[0.05em] whitespace-nowrap transition-colors ${
                          col.align === "right" ? "justify-end" : "justify-start"
                        } ${isActive ? "text-ink" : "text-faint hover:text-ink"}`}
                      >
                        {col.align === "right" && sortIcon}
                        <span>{label}</span>
                        {col.align === "left" && sortIcon}
                      </button>
                    </th>
                  );
                })}
              </tr>
            </thead>
            <tbody className="[&>tr:last-child>td]:border-b-0">
              {rows.map(({ entry: row, snap, displayName, key }) => (
                <tr
                  key={key}
                  onClick={() => onOpenService(row.service)}
                  className="group cursor-pointer hover:bg-hover/70 transition-colors"
                >
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 font-sans ${activeColCellBg("service")}`}
                  >
                    <div className="flex items-center gap-2.5">
                      <EngineLogo type={row.service} size={17} />
                      <span className="font-medium text-ink">{displayName}</span>
                      {multiProject && row.project && (
                        <span className="text-[10.5px] font-mono text-faint px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line">
                          {row.project}
                        </span>
                      )}
                      {snap && <StatusDot state={snap.state} />}
                      <ArrowUpRight className="w-3 h-3 text-faint opacity-0 group-hover:opacity-75 transition-opacity shrink-0" />
                    </div>
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.ops_per_sec > 0 ? "text-ink font-semibold" : "text-faint"
                    } ${activeColCellBg("ops_per_sec")}`}
                  >
                    {formatRate(row.ops_per_sec)}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.ops_total > 0 ? "text-ink font-medium" : "text-faint"
                    } ${activeColCellBg("ops_total")}`}
                  >
                    {Math.round(row.ops_total).toLocaleString()}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.connections > 0 ? "text-ink font-medium" : "text-faint"
                    } ${activeColCellBg("connections")}`}
                  >
                    {Math.round(row.connections).toLocaleString()}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.errors_total > 0 ? "text-err font-semibold" : "text-faint"
                    } ${activeColCellBg("errors_total")}`}
                  >
                    {Math.round(row.errors_total).toLocaleString()}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.items > 0 ? "text-ink font-medium" : "text-faint"
                    } ${activeColCellBg("items")}`}
                  >
                    {Math.round(row.items).toLocaleString()}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right whitespace-nowrap ${
                      (row.memory_bytes ?? 0) > 0 ? "text-ink font-medium" : "text-faint"
                    } ${activeColCellBg("memory_bytes")}`}
                  >
                    {(row.memory_bytes ?? 0) > 0 ? (
                      <span className="inline-flex items-center justify-end gap-1.5">
                        <span>{formatBytes(row.memory_bytes ?? 0)}</span>
                        {(row.processes ?? 0) > 0 && (
                          <span className="text-[10px] px-1.5 py-[1px] rounded bg-subtle border border-line text-muted font-normal">
                            {rt("table.procsShort", { count: Math.round(row.processes ?? 0) })}
                          </span>
                        )}
                      </span>
                    ) : (
                      "—"
                    )}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right whitespace-nowrap ${
                      (row.cpu_percent ?? 0) > 0
                        ? "text-ink font-medium"
                        : (row.memory_bytes ?? 0) > 0 || (row.processes ?? 0) > 0
                          ? "text-muted"
                          : "text-faint"
                    } ${activeColCellBg("cpu_percent")}`}
                  >
                    {(row.memory_bytes ?? 0) > 0 || (row.processes ?? 0) > 0 || (row.cpu_percent ?? 0) > 0
                      ? `${(row.cpu_percent ?? 0).toFixed(1)}%`
                      : "—"}
                  </td>
                  <td
                    className={`px-4 py-2.5 border-b border-line/70 text-right ${
                      row.storage_bytes > 0 ? "text-ink font-medium" : "text-faint"
                    } ${activeColCellBg("storage_bytes")}`}
                  >
                    {formatBytes(row.storage_bytes)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
