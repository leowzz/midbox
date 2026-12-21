import {
  CheckCircle2,
  Globe,
  Loader2,
  Plus,
  PowerOff,
  Puzzle,
  Trash2,
} from "lucide-react";
import { Button, EmptyState, IconButton } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlExtensionEntry } from "../types";

interface LocalExtensionsTableProps {
  running: boolean;
  loading: boolean;
  hasData: boolean;
  items: SqlExtensionEntry[];
  requiredSet: Set<string>;
  search: string;
  enablingName: string | null;
  onEnable: (ext: SqlExtensionEntry) => void;
  onDisable: (name: string) => void;
  onRemoveOverlay: (name: string) => void;
  onSearchInCatalog: (q: string) => void;
}

export function LocalExtensionsTable({
  running,
  loading,
  hasData,
  items,
  requiredSet,
  search,
  enablingName,
  onEnable,
  onDisable,
  onRemoveOverlay,
  onSearchInCatalog,
}: LocalExtensionsTableProps) {
  const wt = useScopedT(sqlMessages);

  if (loading && !hasData) {
    return (
      <div className="flex items-center justify-center py-14 text-muted text-[13px] gap-2">
        <Loader2 className="w-4 h-4 animate-spin" />
        <span>{wt("ext.heroTitle")}</span>
      </div>
    );
  }

  if (items.length === 0) {
    return (
      <div className="rounded-[10px] border border-line bg-surface py-10">
        <EmptyState
          icon={<Puzzle className="w-5 h-5" />}
          title={wt("ext.emptyTitle")}
          description={wt("ext.emptyDesc")}
          action={
            search.trim() ? (
              <Button
                variant="primary"
                size="sm"
                onClick={() => onSearchInCatalog(search.trim())}
              >
                <Globe className="w-3.5 h-3.5" />
                <span>{wt("ext.searchInCatalogBtn", { q: search.trim() })}</span>
              </Button>
            ) : undefined
          }
        />
      </div>
    );
  }

  return (
    <div className="rounded-[10px] border border-line bg-surface overflow-hidden">
      <table className="w-full border-collapse text-left">
        <thead>
          <tr className="border-b border-line bg-subtle/60 text-[11px] font-semibold uppercase tracking-wider text-faint">
            <th className="py-2.5 px-4">{wt("ext.colName")}</th>
            <th className="py-2.5 px-3 w-[120px]">{wt("ext.colVersion")}</th>
            {running && (
              <th className="py-2.5 px-3 w-[110px]">{wt("ext.colStatus")}</th>
            )}
            <th className="py-2.5 px-4 w-[180px] text-right">
              {wt("ext.colActions")}
            </th>
          </tr>
        </thead>
        <tbody className="divide-y divide-line">
          {items.map((ext) => {
            const isOverlay = ext.source === "overlay";
            const isMarketplace = isOverlay && Boolean(ext.source_url);
            const isRequired = requiredSet.has(ext.name.toLowerCase());
            const verDisplay =
              ext.installed_version || ext.default_version || ext.version || "—";
            const isEnabling = enablingName === ext.name;

            return (
              <tr
                key={ext.name}
                className="hover:bg-hover/60 transition-colors"
              >
                <td className="py-2.5 px-4 align-top">
                  <div className="flex items-center gap-1.5 flex-wrap">
                    <span className="font-mono text-[13px] font-semibold text-ink">
                      {ext.name}
                    </span>
                    <span
                      title={isMarketplace ? ext.source_url : undefined}
                      className={`inline-flex items-center gap-1 h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium border ${
                        isOverlay
                          ? "bg-accent-soft text-accent border-accent/25"
                          : "bg-subtle text-muted border-line"
                      }`}
                    >
                      {isMarketplace && <Globe className="w-2.5 h-2.5" />}
                      <span>
                        {isMarketplace
                          ? wt("ext.badgeMarketplace")
                          : isOverlay
                            ? wt("ext.badgeOverlay")
                            : wt("ext.badgeBuiltin")}
                      </span>
                    </span>
                    {isRequired && (
                      <span className="inline-flex items-center h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium bg-subtle text-ink border border-line-strong">
                        {wt("ext.badgeRequired")}
                      </span>
                    )}
                    {ext.pending_restart && (
                      <span className="inline-flex items-center h-4.5 px-1.5 rounded-[4px] text-[10.5px] font-medium bg-warn-bg text-warn border border-warn-border">
                        {wt("ext.badgePendingRestart")}
                      </span>
                    )}
                  </div>
                  {ext.comment && (
                    <p className="text-[12px] text-muted mt-0.5 leading-snug">
                      {ext.comment}
                    </p>
                  )}
                </td>

                <td className="py-2.5 px-3 align-middle font-mono text-[12px] text-muted whitespace-nowrap">
                  {verDisplay}
                </td>

                {running && (
                  <td className="py-2.5 px-3 align-middle whitespace-nowrap">
                    {ext.installed ? (
                      <span className="inline-flex items-center gap-1 h-5 px-2 rounded-full text-[11px] font-medium bg-ok-bg text-ok border border-ok-border">
                        <CheckCircle2 className="w-3 h-3" />
                        <span>{wt("ext.badgeEnabled")}</span>
                      </span>
                    ) : (
                      <span className="inline-flex items-center h-5 px-2 rounded-full text-[11px] font-medium bg-subtle text-muted border border-line">
                        {wt("ext.badgeAvailable")}
                      </span>
                    )}
                  </td>
                )}

                <td className="py-2.5 px-4 align-middle text-right whitespace-nowrap">
                  <div className="inline-flex items-center justify-end gap-1.5">
                    {running ? (
                      ext.installed ? (
                        <Button
                          size="sm"
                          onClick={() => onDisable(ext.name)}
                        >
                          <PowerOff className="w-3 h-3 text-err" />
                          <span>{wt("ext.disableBtn")}</span>
                        </Button>
                      ) : (
                        <Button
                          size="sm"
                          disabled={
                            Boolean(enablingName) || ext.pending_restart
                          }
                          title={
                            ext.pending_restart
                              ? wt("ext.restartBanner")
                              : undefined
                          }
                          onClick={() => onEnable(ext)}
                        >
                          {isEnabling ? (
                            <Loader2 className="w-3 h-3 animate-spin" />
                          ) : (
                            <Plus className="w-3 h-3" />
                          )}
                          <span>
                            {isEnabling
                              ? wt("ext.enabling")
                              : wt("ext.enableBtn")}
                          </span>
                        </Button>
                      )
                    ) : (
                      <span
                        title={wt("ext.requiresRunning")}
                        className="text-[11px] text-faint mr-1"
                      >
                        --
                      </span>
                    )}

                    {isOverlay && (
                      <IconButton
                        subtle
                        onClick={() => onRemoveOverlay(ext.name)}
                        title={wt("ext.removeOverlayBtn")}
                        aria-label={wt("ext.removeOverlayBtn")}
                      >
                        <Trash2 className="w-3.5 h-3.5 text-err" />
                      </IconButton>
                    )}
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
