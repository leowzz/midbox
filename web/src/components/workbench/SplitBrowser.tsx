import { useEffect, useRef, useState, type ReactNode } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { Search, X } from "lucide-react";
import { Button, Kbd } from "@/components/ui";
import { useI18n } from "@/i18n";

export interface BrowserItem {
  id: string;
  label: string;
  sublabel?: string;
  sublabelRight?: string;
  badge?: string;
  badgeClass?: string;
}

interface SplitBrowserProps {
  filter: string;
  filterPlaceholder?: string;
  filterResetValue?: string;
  liveFilter?: boolean;
  onFilterChange: (val: string) => void;
  onFilterSubmit: (override?: string) => void;
  countLabel: string;
  countExtra?: ReactNode;
  toolbarExtra?: ReactNode;
  items: BrowserItem[];
  selectedId: string | null;
  emptyText: string;
  onSelect: (id: string) => void;
  detailHeader: ReactNode;
  detailBody: ReactNode;
  detailFooter?: ReactNode;
  defaultLeftWidth?: number;
}

export function SplitBrowser({
  filter,
  filterPlaceholder,
  filterResetValue = "*",
  liveFilter = false,
  onFilterChange,
  onFilterSubmit,
  countLabel,
  countExtra,
  toolbarExtra,
  items,
  selectedId,
  emptyText,
  onSelect,
  detailHeader,
  detailBody,
  detailFooter,
  defaultLeftWidth = 288,
}: SplitBrowserProps) {
  const { t } = useI18n();
  const resolvedPlaceholder = filterPlaceholder ?? t("wb.filterPlaceholder");
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const filterInputRef = useRef<HTMLInputElement | null>(null);
  const [leftWidth, setLeftWidth] = useState(defaultLeftWidth);

  const virtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 37,
    overscan: 14,
  });

  // Press `/` outside form fields to focus filter box quickly
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key !== "/" || e.metaKey || e.ctrlKey || e.altKey) return;
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
      e.preventDefault();
      filterInputRef.current?.focus();
      filterInputRef.current?.select();
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const startResize = (e: React.MouseEvent) => {
    e.preventDefault();
    const startX = e.clientX;
    const startW = leftWidth;
    const prevSelect = document.body.style.userSelect;
    document.body.style.userSelect = "none";
    const onMove = (ev: MouseEvent) => {
      const next = Math.min(440, Math.max(220, startW + (ev.clientX - startX)));
      setLeftWidth(next);
    };
    const onUp = () => {
      document.body.style.userSelect = prevSelect;
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  };

  return (
    <div className="flex flex-col md:flex-row flex-1 min-w-0 min-h-0 gap-3 md:gap-0">
      {/* Left virtualized explorer */}
      <div
        style={{ ["--left-pane-w" as string]: `${leftWidth}px` }}
        className="w-full md:w-[var(--left-pane-w)] md:shrink-0 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-h-[220px] md:min-h-0"
      >
        <div className="flex items-center gap-1.5 px-2.5 py-2 border-b border-line bg-subtle">
          <div className="relative flex-1 min-w-0 flex items-center">
            <Search className="w-[13px] h-[13px] absolute left-2.5 text-faint pointer-events-none" />
            <input
              ref={filterInputRef}
              type="text"
              value={filter}
              onChange={(e) => onFilterChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") onFilterSubmit();
              }}
              placeholder={resolvedPlaceholder}
              className="field-input font-mono w-full h-7 !py-0 !pl-7 !pr-7 text-[12px]"
            />
            {filter && filter !== filterResetValue ? (
              <button
                type="button"
                aria-label={t("common.clearFilter")}
                onClick={() => {
                  onFilterChange(filterResetValue);
                  onFilterSubmit(filterResetValue);
                }}
                className="absolute right-1.5 p-0.5 text-faint hover:text-ink cursor-pointer bg-transparent border-0"
              >
                <X className="w-3 h-3" />
              </button>
            ) : (
              <Kbd className="absolute right-1.5 pointer-events-none hidden sm:inline-flex">/</Kbd>
            )}
          </div>
          {!liveFilter && (
            <Button size="sm" onClick={() => onFilterSubmit()}>
              {t("common.filter")}
            </Button>
          )}
          {toolbarExtra}
        </div>

        <div className="px-3 py-1.5 text-[11px] text-faint font-mono tnum border-b border-line bg-surface flex items-center justify-between gap-2">
          <span className="truncate">{countLabel}</span>
          {countExtra && <div className="shrink-0 flex items-center">{countExtra}</div>}
        </div>

        <div ref={scrollRef} className="flex-1 overflow-y-auto min-h-0">
          {items.length === 0 ? (
            <div className="text-faint text-[12.5px] px-3.5 py-5">{emptyText}</div>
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
                    className={`flex items-center justify-between gap-2 px-3 border-b border-line/70 text-left cursor-pointer transition-colors ${
                      selected
                        ? "bg-subtle shadow-[inset_3px_0_0_var(--accent)] text-ink"
                        : "bg-transparent text-ink hover:bg-hover"
                    }`}
                  >
                    <span className="min-w-0 flex-1 flex flex-col">
                      <span className="font-mono text-[12px] truncate" title={item.label}>
                        {item.label}
                      </span>
                      {(item.sublabel || item.sublabelRight) && (
                        <span className="flex items-center justify-between gap-2 text-[10.5px] text-faint tnum">
                          <span className="truncate">{item.sublabel}</span>
                          {item.sublabelRight && (
                            <span className="font-mono shrink-0">{item.sublabelRight}</span>
                          )}
                        </span>
                      )}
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

      {/* Desktop draggable splitter */}
      <div
        role="separator"
        aria-orientation="vertical"
        onMouseDown={startResize}
        title={t("wb.dragResizeExplorer")}
        className="hidden md:flex w-3 shrink-0 cursor-col-resize items-center justify-center group select-none"
      >
        <div className="w-[2px] h-8 rounded-full bg-transparent group-hover:bg-line-strong transition-colors" />
      </div>

      {/* Right structured inspector */}
      <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-w-0 min-h-[280px] md:min-h-0">
        <div className="flex items-center justify-between gap-2 px-3.5 py-2.5 border-b border-line bg-subtle shrink-0">
          {detailHeader}
        </div>
        <div className="flex-1 px-4 py-3.5 overflow-y-auto min-h-0">{detailBody}</div>
        {detailFooter}
      </div>
    </div>
  );
}
