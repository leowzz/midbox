import { useEffect, useMemo, useState } from "react";
import { Search } from "lucide-react";
import { Modal } from "@/components/ui";
import { useI18n } from "@/i18n";

export interface PaletteItem {
  id: string;
  label: string;
  hint: string;
  keywords?: string;
  run: () => void;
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

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items;
    const tokens = q.split(/\s+/).filter(Boolean);
    return items.filter((it) => {
      const haystack = `${it.label} ${it.hint} ${it.keywords ?? ""}`.toLowerCase();
      return tokens.every((tok) => haystack.includes(tok));
    });
  }, [items, query]);

  useEffect(() => {
    if (idx >= filtered.length) setIdx(0);
  }, [filtered.length, idx]);

  const execute = (item?: PaletteItem) => {
    onClose();
    item?.run();
  };

  return (
    <Modal open={open} onClose={onClose} maxWidth="max-w-[480px]">
      <div className="flex items-center gap-2.5 px-3.5 py-3 border-b border-line text-muted">
        <Search className="w-[15px] h-[15px] shrink-0" />
        <input
          autoFocus
          type="text"
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setIdx(0);
          }}
          onKeyDown={(e) => {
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
          className="flex-1 bg-transparent border-0 outline-none text-[13.5px] text-ink placeholder:text-faint"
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

      <div className="max-h-[290px] overflow-y-auto p-1.5 flex flex-col gap-0.5">
        {filtered.length === 0 ? (
          <div className="text-faint text-[13px] px-2.5 py-3.5">{t("palette.empty")}</div>
        ) : (
          filtered.map((it, i) => (
            <button
              key={it.id}
              type="button"
              onMouseEnter={() => setIdx(i)}
              onClick={() => execute(it)}
              className={`w-full flex items-center justify-between text-left px-2.5 py-2 rounded-[7px] text-[13px] cursor-pointer transition-colors ${
                i === idx ? "bg-hover text-ink" : "bg-transparent text-ink"
              }`}
            >
              <span>{it.label}</span>
              <small className="text-faint text-[11px] font-mono">{it.hint}</small>
            </button>
          ))
        )}
      </div>
    </Modal>
  );
}
