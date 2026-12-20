import { useRef } from "react";
import { Loader2, RefreshCw, Search, SearchX, X } from "lucide-react";
import { Button } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { overviewMessages } from "@/i18n/messages/overview";

interface FilterProps<T extends string> {
  query: string;
  onQuery: (query: string) => void;
  label: string;
  statusLabel: string;
  options: { id: T; label: string; count: number }[];
  selected: T;
  onSelect: (id: T) => void;
}

export function ServiceFilter<T extends string>({
  query, onQuery, label, statusLabel, options, selected, onSelect,
}: FilterProps<T>) {
  const ot = useScopedT(overviewMessages);
  const input = useRef<HTMLInputElement>(null);
  return (
    <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
      <div className="flex min-w-0 flex-[1_1_16rem] items-center gap-2 rounded-lg border border-line bg-surface px-2.5 text-muted shadow-xs focus-within:border-line-strong focus-within:ring-2 focus-within:ring-line @min-[920px]:max-w-[380px]">
        <Search aria-hidden="true" className="size-3.5 shrink-0" />
        <input
          type="text" role="searchbox" ref={input} value={query}
          className="h-8 min-w-0 flex-1 bg-transparent text-[12.5px] text-ink outline-none placeholder:text-muted"
          aria-label={label} placeholder={label}
          onChange={(event) => onQuery(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Escape" && !event.nativeEvent.isComposing && query) {
              event.stopPropagation();
              onQuery("");
            }
          }}
        />
        {query && (
          <button
            className="-mr-2 grid size-8 shrink-0 cursor-pointer place-items-center rounded-md text-muted hover:text-ink"
            type="button" aria-label={ot("clearSearch")}
            onClick={() => { onQuery(""); input.current?.focus(); }}
          >
            <X aria-hidden="true" className="size-3.5" />
          </button>
        )}
      </div>
      <div role="group" aria-label={statusLabel} className="flex max-w-full flex-wrap gap-0.5 rounded-lg border border-line bg-sidebar p-0.5">
        {options.map(({ id, label, count }) => (
          <button
            type="button" key={id} aria-pressed={selected === id} onClick={() => onSelect(id)}
            className="inline-flex min-h-7 cursor-pointer items-center gap-1.5 rounded-md px-1.5 text-xs font-medium whitespace-nowrap text-muted transition-colors hover:text-ink aria-pressed:bg-surface aria-pressed:text-ink aria-pressed:shadow-xs @min-[550px]:px-2.5"
          >
            {label}
            <span className="hidden font-mono text-[11px] tnum @min-[550px]:inline">{count}</span>
          </button>
        ))}
      </div>
    </div>
  );
}

export function ListNotice({
  text, loading, retry, clear,
}: {
  text: string;
  loading?: boolean;
  retry?: () => void;
  clear?: () => void;
}) {
  const ot = useScopedT(overviewMessages);
  const { t } = useI18n();
  return (
    <div role={retry ? "alert" : "status"} className="flex flex-col items-center gap-3 rounded-xl border border-line bg-surface px-4 py-10 text-center text-[13px] text-muted">
      {loading ? <Loader2 aria-hidden="true" className="size-5 motion-safe:animate-spin" /> : clear && <SearchX aria-hidden="true" className="size-5" />}
      {text}
      {retry && <Button onClick={retry}><RefreshCw className="size-3.5" />{ot("retry")}</Button>}
      {clear && <Button size="sm" onClick={clear} title={t("common.clearFilter")}>{ot("reset")}</Button>}
    </div>
  );
}
