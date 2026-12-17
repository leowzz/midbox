import { useRef, type ReactNode } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { Search } from "lucide-react";
import { Button } from "@/components/ui";

export interface KeyItem {
  id: string;
  label: string;
  badge?: string;
  badgeClass?: string;
}

interface KeyInspectorLayoutProps {
  filter: string;
  filterPlaceholder?: string;
  onFilterChange: (val: string) => void;
  onFilterSubmit: () => void;
  countLabel: string;
  items: KeyItem[];
  selectedId: string | null;
  emptyText: string;
  onSelect: (id: string) => void;
  detailHeader: ReactNode;
  detailBody: ReactNode;
  detailFooter?: ReactNode;
}

export function KeyInspectorLayout({
  filter,
  filterPlaceholder = "Filter (*)",
  onFilterChange,
  onFilterSubmit,
  countLabel,
  items,
  selectedId,
  emptyText,
  onSelect,
  detailHeader,
  detailBody,
  detailFooter,
}: KeyInspectorLayoutProps) {
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const virtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 37,
    overscan: 12,
  });

  return (
    <div className="grid grid-cols-1 md:grid-cols-[288px_1fr] gap-3.5 flex-1 min-h-0">
      {/* Left virtualized key list */}
      <div className="bg-surface border border-line rounded-[12px] shadow-sm flex flex-col overflow-hidden min-h-[240px] md:min-h-0">
        <div className="flex items-center gap-2 px-3 py-2.5 border-b border-line bg-subtle">
          <div className="relative flex-1 min-w-0 flex items-center">
            <Search className="w-[13px] h-[13px] absolute left-2.5 text-faint pointer-events-none" />
            <input
              type="text"
              value={filter}
              onChange={(e) => onFilterChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") onFilterSubmit();
              }}
              placeholder={filterPlaceholder}
              className="field-input font-mono w-full h-7 !py-0 !pl-7 !pr-2 text-[12px]"
            />
          </div>
          <Button size="sm" onClick={onFilterSubmit}>
            Filter
          </Button>
        </div>

        <div className="px-3 py-1.5 text-[11px] text-faint font-mono border-b border-line bg-surface">
          {countLabel}
        </div>

        <div ref={scrollRef} className="flex-1 overflow-y-auto min-h-0">
          {items.length === 0 ? (
            <div className="text-faint text-[12.5px] px-3.5 py-4">{emptyText}</div>
          ) : (
            <div
              className="relative w-full"
              style={{ height: `${virtualizer.getTotalSize()}px` }}
            >
              {virtualizer.getVirtualItems().map((vRow) => {
                const item = items[vRow.index];
                const selected = item.id === selectedId;
                return (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() => onSelect(item.id)}
                    style={{
                      position: "absolute",
                      top: 0,
                      left: 0,
                      width: "100%",
                      height: `${vRow.size}px`,
                      transform: `translateY(${vRow.start}px)`,
                    }}
                    className={`flex items-center justify-between gap-2 px-3 border-b border-line text-left cursor-pointer transition-colors ${
                      selected
                        ? "bg-subtle shadow-[inset_3px_0_0_var(--accent)]"
                        : "bg-transparent hover:bg-hover"
                    }`}
                  >
                    <span className="font-mono text-[12px] truncate" title={item.label}>
                      {item.label}
                    </span>
                    {item.badge && (
                      <span
                        className={`text-[10px] font-mono uppercase px-1.5 py-0.5 rounded-[5px] font-semibold tracking-[0.03em] shrink-0 ${
                          item.badgeClass ?? "bg-subtle text-muted"
                        }`}
                      >
                        {item.badge}
                      </span>
                    )}
                  </button>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {/* Right inspector + optional command bar */}
      <div className="bg-surface border border-line rounded-[12px] shadow-sm flex flex-col overflow-hidden min-h-[320px] md:min-h-0">
        <div className="flex items-center justify-between gap-2 px-3 py-2.5 border-b border-line bg-subtle">
          {detailHeader}
        </div>
        <div className="flex-1 px-4 py-3.5 overflow-y-auto min-h-[160px]">{detailBody}</div>
        {detailFooter}
      </div>
    </div>
  );
}
