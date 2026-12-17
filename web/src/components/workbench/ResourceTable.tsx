import type { ReactNode } from "react";
import { Search } from "lucide-react";
import { StructuredTable, type TableColumn } from "./DataViewers";

interface ResourceTableProps<T> {
  title?: string;
  filter?: string;
  filterPlaceholder?: string;
  onFilterChange?: (val: string) => void;
  summary?: string;
  actions?: ReactNode;
  columns: TableColumn<T>[];
  rows: T[];
  rowKey: (row: T, index: number) => string;
  selectedKey?: string | null;
  onRowClick?: (row: T) => void;
  emptyText?: string;
}

export function ResourceTable<T>({
  title,
  filter,
  filterPlaceholder = "Filter records...",
  onFilterChange,
  summary,
  actions,
  columns,
  rows,
  rowKey,
  selectedKey,
  onRowClick,
  emptyText,
}: ResourceTableProps<T>) {
  return (
    <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-w-0 min-h-0">
      <div className="flex items-center justify-between gap-2.5 px-3.5 py-2.5 border-b border-line bg-subtle flex-wrap shrink-0">
        <div className="flex items-center gap-2.5 min-w-0">
          {title && <span className="text-[12.5px] font-semibold text-ink">{title}</span>}
          {onFilterChange && (
            <div className="relative flex items-center w-[210px] sm:w-[250px]">
              <Search className="w-[13px] h-[13px] absolute left-2.5 text-faint pointer-events-none" />
              <input
                type="text"
                value={filter ?? ""}
                onChange={(e) => onFilterChange(e.target.value)}
                placeholder={filterPlaceholder}
                className="field-input font-mono w-full h-7 !py-0 !pl-7 !pr-2 text-[12px]"
              />
            </div>
          )}
          {summary && <span className="text-[11.5px] font-mono text-faint tnum">{summary}</span>}
        </div>
        {actions && <div className="flex items-center gap-1.5">{actions}</div>}
      </div>

      <div className="flex-1 overflow-auto p-3.5 min-h-0">
        <StructuredTable
          columns={columns}
          rows={rows}
          rowKey={rowKey}
          selectedKey={selectedKey}
          onRowClick={onRowClick}
          emptyText={emptyText}
        />
      </div>
    </div>
  );
}
