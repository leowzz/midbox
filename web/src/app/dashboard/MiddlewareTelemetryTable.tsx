import { formatBytes } from "@/api/client";
import type { ServiceSnapshot } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { StatusDot } from "@/components/ui";
import { useI18n } from "@/i18n";
import { getEngineVisual } from "@/workbenches/theme";
import type { DashboardServiceEntry, DashboardTotals } from "./types";
import { formatRate, serviceEntryKey } from "./utils";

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

  return (
    <section className="bg-surface border border-line rounded-[12px] shadow-xs overflow-hidden">
      <div className="flex items-center justify-between gap-2 px-4 py-3 border-b border-line">
        <div className="flex items-center gap-2">
          <h2 className="m-0 text-[14px] font-semibold tracking-[-0.015em] text-ink">
            {t("dashboard.middlewareTelemetry")}
          </h2>
          <span className="text-[11px] font-mono tnum px-2 py-[1px] rounded-full bg-subtle border border-line text-muted">
            {monitoredServices.length}
          </span>
        </div>
        {totals && (
          <span className="text-[11.5px] font-mono text-faint tnum">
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
                <th className="text-left px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("dashboard.colService")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("common.opsPerSec")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("dashboard.colTotalOps")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("common.connections")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("common.errors")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("common.items")}
                </th>
                <th className="text-right px-4 py-2 border-b border-line bg-subtle text-faint font-semibold text-[10.5px] uppercase tracking-[0.05em]">
                  {t("common.storage")}
                </th>
              </tr>
            </thead>
            <tbody>
              {monitoredServices.map((row) => {
                const snap = serviceMap.get(row.service);
                const vis = getEngineVisual(row.service);
                const displayName = vis.navLabel ?? snap?.meta.display_name ?? row.service;
                const key = serviceEntryKey(row);
                return (
                  <tr
                    key={key}
                    onClick={() => onOpenService(row.service)}
                    className="cursor-pointer hover:bg-hover/70 transition-colors"
                  >
                    <td className="px-4 py-2.5 border-b border-line/70 font-sans">
                      <div className="flex items-center gap-2.5">
                        <EngineLogo type={row.service} size={17} />
                        <span className="font-medium text-ink">{displayName}</span>
                        {multiProject && row.project && (
                          <span className="text-[10.5px] font-mono text-faint px-1.5 py-[1px] rounded-[4px] bg-subtle border border-line">
                            {row.project}
                          </span>
                        )}
                        {snap && <StatusDot state={snap.state} />}
                      </div>
                    </td>
                    <td className="px-4 py-2.5 border-b border-line/70 text-right text-ink font-semibold">
                      {formatRate(row.ops_per_sec)}
                    </td>
                    <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                      {Math.round(row.ops_total).toLocaleString()}
                    </td>
                    <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                      {Math.round(row.connections).toLocaleString()}
                    </td>
                    <td
                      className={`px-4 py-2.5 border-b border-line/70 text-right ${
                        row.errors_total > 0 ? "text-err font-semibold" : "text-faint"
                      }`}
                    >
                      {Math.round(row.errors_total).toLocaleString()}
                    </td>
                    <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                      {Math.round(row.items).toLocaleString()}
                    </td>
                    <td className="px-4 py-2.5 border-b border-line/70 text-right text-muted">
                      {formatBytes(row.storage_bytes)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
