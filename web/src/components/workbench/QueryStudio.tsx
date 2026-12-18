import { useState, type ReactNode } from "react";
import { Play } from "lucide-react";
import { Button, Kbd, SegmentedTabs, type SegmentedTabItem } from "@/components/ui";
import { useI18n } from "@/i18n";

interface QueryStudioProps {
  title: string;
  query: string;
  placeholder?: string;
  onQueryChange: (val: string) => void;
  onRun: () => void;
  running?: boolean;
  editorToolbarExtra?: ReactNode;
  resultMeta?: string;
  resultTabs?: SegmentedTabItem[];
  activeResultTab?: string;
  onResultTabChange?: (id: string) => void;
  resultActions?: ReactNode;
  resultBody: ReactNode;
  defaultEditorHeight?: number;
}

export function QueryStudio({
  title,
  query,
  placeholder,
  onQueryChange,
  onRun,
  running = false,
  editorToolbarExtra,
  resultMeta,
  resultTabs,
  activeResultTab,
  onResultTabChange,
  resultActions,
  resultBody,
  defaultEditorHeight = 190,
}: QueryStudioProps) {
  const { t } = useI18n();
  const resolvedPlaceholder = placeholder ?? t("wb.queryPlaceholder");
  const [editorHeight, setEditorHeight] = useState(defaultEditorHeight);

  const startResize = (e: React.MouseEvent) => {
    e.preventDefault();
    const startY = e.clientY;
    const startH = editorHeight;
    const prevSelect = document.body.style.userSelect;
    document.body.style.userSelect = "none";
    const onMove = (ev: MouseEvent) => {
      setEditorHeight(Math.min(440, Math.max(100, startH + (ev.clientY - startY))));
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
    <div className="flex flex-col flex-1 min-w-0 min-h-0">
      {/* Top query editor */}
      <div
        style={{ height: `${editorHeight}px` }}
        className="bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden shrink-0"
      >
        <div className="flex items-center justify-between gap-2 px-3 py-2 border-b border-line bg-subtle shrink-0">
          <div className="flex items-center gap-2 min-w-0">
            <span className="text-[12px] font-semibold text-ink truncate">{title}</span>
            {editorToolbarExtra}
          </div>
          <Button size="sm" variant="primary" disabled={running} onClick={onRun}>
            <Play className="w-3 h-3 fill-current" />
            <span>{running ? t("common.running") : t("common.run")}</span>
            <Kbd className="!bg-transparent !border-accent-fg/30 !text-accent-fg ml-0.5">⌘↵</Kbd>
          </Button>
        </div>
        <textarea
          value={query}
          onChange={(e) => onQueryChange(e.target.value)}
          onKeyDown={(e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
              e.preventDefault();
              onRun();
            }
          }}
          spellCheck={false}
          placeholder={resolvedPlaceholder}
          className="flex-1 w-full resize-none border-0 outline-none bg-code text-ink font-mono text-[12.5px] leading-[1.6] px-3.5 py-3 placeholder:text-faint"
        />
      </div>

      {/* Draggable horizontal divider */}
      <div
        role="separator"
        aria-orientation="horizontal"
        onMouseDown={startResize}
        title={t("wb.dragResizeEditor")}
        className="h-3 shrink-0 cursor-row-resize flex items-center justify-center group select-none"
      >
        <div className="h-[2px] w-10 rounded-full bg-transparent group-hover:bg-line-strong transition-colors" />
      </div>

      {/* Bottom result grid / JSON viewer */}
      <div className="flex-1 bg-surface border border-line rounded-[10px] shadow-xs flex flex-col overflow-hidden min-h-[180px]">
        <div className="flex items-center justify-between gap-2 px-3 py-2 border-b border-line bg-subtle shrink-0 flex-wrap">
          <div className="flex items-center gap-2.5 min-w-0">
            {resultTabs && activeResultTab && onResultTabChange ? (
              <SegmentedTabs
                items={resultTabs}
                value={activeResultTab}
                onChange={onResultTabChange}
              />
            ) : (
              <span className="text-[12px] font-semibold text-ink">{t("common.results")}</span>
            )}
            {resultMeta && (
              <span className="text-[11.5px] font-mono text-muted tnum truncate">{resultMeta}</span>
            )}
          </div>
          {resultActions && <div className="flex items-center gap-1.5">{resultActions}</div>}
        </div>
        <div className="flex-1 overflow-auto p-3.5 min-h-0">{resultBody}</div>
      </div>
    </div>
  );
}
