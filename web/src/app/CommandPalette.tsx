import { useEffect, useId, useMemo, useRef, useState } from "react";
import { Search } from "lucide-react";
import { Modal } from "@/components/ui";
import { useI18n } from "@/i18n";

export interface PaletteItem {
  id: string;
  label: string;
  hint: string;
  keywords?: string;
  searchOnly?: boolean;
  disabled?: boolean;
  run: () => void;
}

export function filterCommands(items: PaletteItem[], query: string) {
  const q = query.trim().toLowerCase();
  if (!q) return items.filter((it) => !it.searchOnly);
  const tokens = q.split(/\s+/);
  return items.filter((it) => {
    const haystack = `${it.label} ${it.hint} ${it.keywords ?? ""}`.toLowerCase();
    return tokens.every((tok) => haystack.includes(tok));
  });
}

export function CommandPalette({
  open,
  items,
  onClose,
}: {
  open: boolean;
  items: PaletteItem[];
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [query, setQuery] = useState("");
  const [idx, setIdx] = useState(0);

  useEffect(() => {
    if (open) {
      setQuery("");
      setIdx(0);
    }
  }, [open]);

  const filtered = useMemo(() => filterCommands(items, query), [items, query]);
  const listId = useId();
  const list = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (open) list.current?.children[idx]?.scrollIntoView({ block: "nearest" });
  }, [open, idx, query]);

  useEffect(() => {
    if (idx >= filtered.length) setIdx(0);
  }, [filtered.length, idx]);

  const execute = (item?: PaletteItem) => {
    if (!item || item.disabled) return;
    onClose();
    item.run();
  };

  return (
    <Modal label={t("nav.quickJump")} open={open} onClose={onClose} maxWidth="max-w-[480px]">
      <div className="flex items-center gap-2.5 px-3.5 py-3 border-b border-line text-muted">
        <Search className="w-[15px] h-[15px] shrink-0" />
        <input
          autoFocus
          role="combobox"
          aria-label={t("nav.quickJump")}
          aria-controls={listId}
          aria-expanded={open}
          aria-activedescendant={filtered[idx] ? `${listId}-${idx}` : undefined}
          type="text"
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setIdx(0);
          }}
          onKeyDown={(e) => {
            if (e.nativeEvent.isComposing) return;
            if (e.key === "ArrowDown" && filtered.length) {
              e.preventDefault();
              setIdx((i) => (i + 1) % filtered.length);
            } else if (e.key === "ArrowUp" && filtered.length) {
              e.preventDefault();
              setIdx((i) => (i - 1 + filtered.length) % filtered.length);
            } else if (e.key === "Enter" && filtered.length) {
              e.preventDefault();
              execute(filtered[idx]);
            }
          }}
          placeholder={t("palette.placeholder")}
          className="min-w-0 flex-1 bg-transparent border-0 outline-none text-[13.5px] text-ink placeholder:text-faint"
        />
        <button
          type="button"
          onClick={onClose}
          title={t("common.closeEsc")}
          className="font-mono text-[10px] px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-faint hover:text-ink hover:border-line-strong cursor-pointer transition-colors"
        >
          ESC
        </button>
      </div>

      <div ref={list} id={listId} role="listbox" aria-label={t("nav.quickJump")} className="max-h-[min(340px,55dvh)] overflow-y-auto p-1.5 flex flex-col gap-0.5">
        {filtered.length === 0 ? (
          <div className="text-faint text-[13px] px-2.5 py-3.5">{t("palette.empty")}</div>
        ) : (
          filtered.map((it, i) => (
            <button
              key={it.id}
              role="option"
              id={`${listId}-${i}`}
              aria-selected={i === idx}
              disabled={it.disabled}
              tabIndex={-1}
              type="button"
              onMouseEnter={() => setIdx(i)}
              onClick={() => execute(it)}
              className={`w-full flex items-center justify-between gap-3 disabled:opacity-45 disabled:cursor-not-allowed text-left px-2.5 py-2 rounded-[7px] text-[13px] cursor-pointer transition-colors ${
                i === idx ? "bg-hover text-ink" : "bg-transparent text-ink"
              }`}
            >
              <span className="min-w-0 truncate">{it.label}</span>
              <small className="shrink-0 text-muted text-[11px] font-mono">{it.hint}</small>
            </button>
          ))
        )}
      </div>
    </Modal>
  );
}
