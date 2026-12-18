import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import { useScopedT } from "@/i18n";
import { sqlMessages } from "@/i18n/workbenches/sql";
import type { SqlResultColumn } from "../types";
import { formatSqlCell } from "../utils";

interface SqlDataGridProps {
  columns: SqlResultColumn[];
  rows: unknown[][];
  sortable?: boolean;
  orderBy?: string | null;
  orderDir?: "asc" | "desc";
  onSort?: (colName: string) => void;
  onRowClick?: (row: unknown[], index: number) => void;
  emptyText?: string;
}

export function SqlDataGrid({
  columns,
  rows,
  sortable = false,
  orderBy = null,
  orderDir = "asc",
  onSort,
  onRowClick,
  emptyText,
}: SqlDataGridProps) {
  const wt = useScopedT(sqlMessages);

  if (columns.length === 0) {
    return null;
  }

  return (
    <div className="border border-line rounded-[8px] overflow-auto bg-surface">
      <table className="w-full border-collapse font-mono text-[12px] tnum">
        <thead>
          <tr>
            {columns.map((col, colIdx) => {
              const isSorted = sortable && orderBy === col.name;
              const sortTitle = !sortable
                ? undefined
                : isSorted
                  ? orderDir === "asc"
                    ? wt("browser.sortAsc")
                    : wt("browser.sortDesc")
                  : wt("browser.sortNone");

              return (
                <th
                  key={`${col.name}-${colIdx}`}
                  className="sticky top-0 z-[1] px-3 py-2 border-b border-line bg-subtle text-left align-bottom whitespace-nowrap select-none"
                >
                  {sortable && onSort ? (
                    <button
                      type="button"
                      onClick={() => onSort(col.name)}
                      title={sortTitle}
                      className="inline-flex items-center gap-1.5 text-left bg-transparent border-0 p-0 cursor-pointer group"
                    >
                      <span className="flex flex-col">
                        <span
                          className={`text-[11.5px] font-semibold tracking-[0.01em] transition-colors ${
                            isSorted ? "text-ink" : "text-ink/85 group-hover:text-ink"
                          }`}
                        >
                          {col.name}
                        </span>
                        {col.type_name && (
                          <span className="text-[10px] font-normal text-faint">
                            {col.type_name}
                          </span>
                        )}
                      </span>
                      <span className="text-faint group-hover:text-ink transition-colors">
                        {isSorted ? (
                          orderDir === "asc" ? (
                            <ArrowUp className="w-3 h-3 text-ink" />
                          ) : (
                            <ArrowDown className="w-3 h-3 text-ink" />
                          )
                        ) : (
                          <ArrowUpDown className="w-3 h-3 opacity-45 group-hover:opacity-100" />
                        )}
                      </span>
                    </button>
                  ) : (
                    <span className="inline-flex flex-col">
                      <span className="text-[11.5px] font-semibold text-ink/90 tracking-[0.01em]">
                        {col.name}
                      </span>
                      {col.type_name && (
                        <span className="text-[10px] font-normal text-faint">
                          {col.type_name}
                        </span>
                      )}
                    </span>
                  )}
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {rows.length === 0 ? (
            <tr>
              <td
                colSpan={columns.length}
                className="px-4 py-8 text-center text-[12.5px] font-sans text-faint"
              >
                {emptyText ?? wt("query.zeroRows")}
              </td>
            </tr>
          ) : (
            rows.map((row, rowIdx) => (
              <tr
                key={rowIdx}
                onClick={onRowClick ? () => onRowClick(row, rowIdx) : undefined}
                className={`transition-colors ${
                  onRowClick ? "cursor-pointer hover:bg-hover/70" : "hover:bg-hover/40"
                }`}
              >
                {columns.map((col, colIdx) => {
                  const cell = formatSqlCell(row[colIdx]);
                  return (
                    <td
                      key={`${col.name}-${colIdx}`}
                      title={cell.isLong || cell.isJson ? cell.raw : undefined}
                      className={`px-3 py-1.5 border-b border-line/70 align-top max-w-[320px] ${
                        cell.isNumber ? "text-right" : "text-left"
                      }`}
                    >
                      {cell.isNull ? (
                        <span className="inline-block text-[10.5px] italic px-1.5 py-[1px] rounded-[4px] bg-subtle text-faint border border-line/60">
                          NULL
                        </span>
                      ) : cell.isBool ? (
                        <span
                          className={`inline-block text-[11px] font-medium px-1.5 py-[1px] rounded-[4px] ${
                            cell.display === "true"
                              ? "bg-ok-soft text-ok"
                              : "bg-subtle text-muted"
                          }`}
                        >
                          {cell.display}
                        </span>
                      ) : cell.isJson ? (
                        <span className="inline-flex items-center gap-1 max-w-full">
                          <span className="text-[9.5px] uppercase font-semibold px-1 py-[1px] rounded-[4px] bg-subtle border border-line text-muted shrink-0">
                            JSON
                          </span>
                          <span className="truncate text-ink/90">{cell.display}</span>
                        </span>
                      ) : (
                        <span
                          className={`block truncate ${
                            cell.isNumber ? "text-ink font-medium" : "text-ink"
                          }`}
                        >
                          {cell.display}
                        </span>
                      )}
                    </td>
                  );
                })}
              </tr>
            ))
          )}
        </tbody>
      </table>
    </div>
  );
}
