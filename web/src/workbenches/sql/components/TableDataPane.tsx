import { ChevronLeft, ChevronRight, RefreshCw, Table2, X } from "lucide-react";
import { Button, EmptyState, IconButton } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import { PAGE_SIZE, type SqlResultColumn } from "../types";
import { SqlDataGrid } from "./SqlDataGrid";

interface TableDataPaneProps {
  whereInput: string;
  appliedWhere: string;
  onWhereInputChange: (val: string) => void;
  onApplyWhere: () => void;
  onClearWhere: () => void;
  columns: SqlResultColumn[];
  rows: unknown[][];
  loadingRows: boolean;
  orderBy: string | null;
  orderDir: "asc" | "desc";
  onSort: (colName: string) => void;
  onRefreshRows: () => void;
  onInspectRow: (row: unknown[]) => void;
}

export function TableDataPane({
  whereInput,
  appliedWhere,
  onWhereInputChange,
  onApplyWhere,
  onClearWhere,
  columns,
  rows,
  loadingRows,
  orderBy,
  orderDir,
  onSort,
  onRefreshRows,
  onInspectRow,
}: TableDataPaneProps) {
  const { t } = useI18n();
  const wt = useScopedT(sqlMessages);

  return (
    <div className="flex flex-col gap-3">
      <form
        onSubmit={(e) => {
          e.preventDefault();
          onApplyWhere();
        }}
        className="flex items-center gap-2 flex-wrap"
      >
        <div className="flex-1 min-w-[200px] flex items-center gap-1.5 relative">
          <span className="text-[11px] font-mono font-semibold text-faint shrink-0">
            {wt("browser.whereLabel")}
          </span>
          <div className="relative flex-1 min-w-0 flex items-center">
            <input
              type="text"
              value={whereInput}
              onChange={(e) => onWhereInputChange(e.target.value)}
              placeholder={wt("browser.wherePlaceholder")}
              className="field-input font-mono w-full h-7 !py-0 !pr-7 text-[12px]"
            />
            {whereInput && (
              <button
                type="button"
                aria-label={t("common.clearFilter")}
                onClick={onClearWhere}
                className="absolute right-1.5 p-0.5 text-faint hover:text-ink cursor-pointer bg-transparent border-0"
              >
                <X className="w-3 h-3" />
              </button>
            )}
          </div>
        </div>
        <Button type="submit" size="sm" variant="primary" disabled={loadingRows}>
          {wt("browser.applyFilter")}
        </Button>
        <IconButton
          subtle
          disabled={loadingRows}
          onClick={onRefreshRows}
          title={t("common.refresh")}
          aria-label={t("common.refresh")}
        >
          <RefreshCw className={`w-3.5 h-3.5 ${loadingRows ? "animate-spin" : ""}`} />
        </IconButton>
      </form>

      {rows.length === 0 && !loadingRows ? (
        <EmptyState
          icon={<Table2 className="w-4 h-4" />}
          title={wt("browser.noRowsTitle")}
          description={wt("browser.noRowsDesc")}
          action={
            appliedWhere ? (
              <Button onClick={onClearWhere}>{t("common.clearFilter")}</Button>
            ) : undefined
          }
        />
      ) : (
        <SqlDataGrid
          columns={columns}
          rows={rows}
          sortable
          orderBy={orderBy}
          orderDir={orderDir}
          onSort={onSort}
          onRowClick={onInspectRow}
          emptyText={wt("browser.noRowsTitle")}
        />
      )}
    </div>
  );
}

export function TableDataFooter({
  page,
  totalRows,
  rowCount,
  loadingRows,
  onPageChange,
}: {
  page: number;
  totalRows: number;
  rowCount: number;
  loadingRows: boolean;
  onPageChange: (nextPage: number) => void;
}) {
  const wt = useScopedT(sqlMessages);
  const totalPages = Math.max(1, Math.ceil(totalRows / PAGE_SIZE));

  return (
    <div className="flex items-center justify-between gap-2 px-3.5 py-2 border-t border-line bg-subtle text-[11.5px] font-mono text-muted tnum shrink-0 flex-wrap">
      <div className="flex items-center gap-3 min-w-0">
        <span>
          {totalRows === 0
            ? wt("browser.pagerZero")
            : wt("browser.pagerRange", {
                from: page * PAGE_SIZE + 1,
                to: Math.min((page + 1) * PAGE_SIZE, totalRows),
                total: totalRows.toLocaleString(),
              })}
        </span>
        {rowCount > 0 && (
          <span className="hidden lg:inline text-[11px] font-sans text-faint">
            {wt("browser.rowClickHint")}
          </span>
        )}
      </div>
      <div className="flex items-center gap-1.5">
        <Button
          size="xs"
          disabled={page === 0 || loadingRows}
          onClick={() => onPageChange(Math.max(0, page - 1))}
        >
          <ChevronLeft className="w-3 h-3" />
          <span>{wt("browser.prev")}</span>
        </Button>
        <span className="px-1">
          {page + 1} / {totalPages}
        </span>
        <Button
          size="xs"
          disabled={page + 1 >= totalPages || loadingRows}
          onClick={() => onPageChange(page + 1)}
        >
          <span>{wt("browser.next")}</span>
          <ChevronRight className="w-3 h-3" />
        </Button>
      </div>
    </div>
  );
}
