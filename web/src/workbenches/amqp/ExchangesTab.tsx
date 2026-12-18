import { useMemo } from "react";
import { Link2, RefreshCw } from "lucide-react";
import { Button, IconButton } from "@/components/ui";
import { ResourceTable } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { rabbitmqMessages } from "@/i18n/workbenches/rabbitmq";
import type { BindingInfo, ExchangeInfo } from "./types";

interface ExchangesTabProps {
  exchanges: ExchangeInfo[];
  bindings: BindingInfo[];
  exchangeFilter: string;
  onExchangeFilterChange: (value: string) => void;
  selectedExchange: ExchangeInfo | null;
  displayExchangeName: (name: string) => string;
  onOpenNewBinding: () => void;
  onRefresh: () => void;
  onSelectExchange: (exchange: ExchangeInfo) => void;
}

export function ExchangesTab({
  exchanges,
  bindings,
  exchangeFilter,
  onExchangeFilterChange,
  selectedExchange,
  displayExchangeName,
  onOpenNewBinding,
  onRefresh,
  onSelectExchange,
}: ExchangesTabProps) {
  const wt = useScopedT(rabbitmqMessages);

  const filteredExchanges = useMemo(() => {
    const q = exchangeFilter.trim().toLowerCase();
    if (!q) return exchanges;
    return exchanges.filter(
      (ex) =>
        displayExchangeName(ex.name).toLowerCase().includes(q) ||
        ex.type.toLowerCase().includes(q),
    );
  }, [displayExchangeName, exchangeFilter, exchanges]);

  return (
    <ResourceTable
      title={wt("exchanges.title")}
      filter={exchangeFilter}
      filterPlaceholder={wt("exchanges.filterPlaceholder")}
      onFilterChange={onExchangeFilterChange}
      summary={wt("exchanges.summary", {
        exchanges: filteredExchanges.length,
        bindings: bindings.length,
      })}
      actions={
        <>
          <Button size="sm" onClick={onOpenNewBinding}>
            <Link2 className="w-3.5 h-3.5" />
            <span>{wt("btn.addBinding")}</span>
          </Button>
          <IconButton
            subtle
            onClick={onRefresh}
            title={wt("action.refreshExchanges")}
            aria-label={wt("action.refreshExchanges")}
          >
            <RefreshCw className="w-3.5 h-3.5" />
          </IconButton>
        </>
      }
      columns={[
        {
          key: "name",
          header: wt("col.exchange"),
          render: (ex) => (
            <span className="font-semibold text-ink">{displayExchangeName(ex.name)}</span>
          ),
        },
        {
          key: "type",
          header: wt("col.type"),
          width: "110px",
          render: (ex) => (
            <span className="text-[11px] font-mono px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
              {ex.type}
            </span>
          ),
        },
        {
          key: "flags",
          header: wt("col.features"),
          render: (ex) => (
            <div className="flex items-center gap-1">
              {ex.durable && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-ink">
                  D
                </span>
              )}
              {ex.auto_delete && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted">
                  AD
                </span>
              )}
              {ex.built_in && (
                <span className="text-[10.5px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-faint">
                  {wt("badge.builtIn")}
                </span>
              )}
            </div>
          ),
        },
        {
          key: "bindings",
          header: wt("col.bindings"),
          width: "100px",
          align: "right",
          render: (ex) =>
            ex.name === "" ? (
              <span className="text-faint">{wt("badge.implicit")}</span>
            ) : (
              ex.bindings.toLocaleString()
            ),
        },
      ]}
      rows={filteredExchanges}
      rowKey={(ex) => ex.name || "__default__"}
      selectedKey={selectedExchange ? selectedExchange.name || "__default__" : null}
      onRowClick={onSelectExchange}
      emptyText={wt("exchanges.emptyFilter")}
    />
  );
}
