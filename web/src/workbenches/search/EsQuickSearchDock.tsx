import type { FormEvent } from "react";
import { Button } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { EsSearchResponse } from "./types";
import { stripHighlightTags } from "./utils";

interface EsQuickSearchFormProps {
  compact: boolean;
  selectedIndexScope: string;
  quickQuery: string;
  onQuickQueryChange: (query: string) => void;
  quickSearching: boolean;
  onSubmit: (e: FormEvent) => void;
}

export function EsQuickSearchForm({
  compact,
  selectedIndexScope,
  quickQuery,
  onQuickQueryChange,
  quickSearching,
  onSubmit,
}: EsQuickSearchFormProps) {
  const wt = useScopedT(esMessages);

  return (
    <form
      onSubmit={onSubmit}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-muted text-[11.5px] font-semibold shrink-0">
        search:{selectedIndexScope || "*"}&gt;
      </span>
      <input
        type="text"
        value={quickQuery}
        onChange={(e) => onQuickQueryChange(e.target.value)}
        placeholder={wt("dock.placeholder")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={quickSearching}
      >
        {quickSearching ? "..." : wt("btn.search")}
      </Button>
    </form>
  );
}

interface EsQuickSearchDockBodyProps {
  selectedIndexScope: string;
  quickQuery: string;
  onQuickQueryChange: (query: string) => void;
  quickSearching: boolean;
  quickResult: EsSearchResponse | null;
  quickLastQuery: string;
  onSubmit: (e: FormEvent) => void;
}

export function EsQuickSearchDockBody({
  selectedIndexScope,
  quickQuery,
  onQuickQueryChange,
  quickSearching,
  quickResult,
  quickLastQuery,
  onSubmit,
}: EsQuickSearchDockBodyProps) {
  const wt = useScopedT(esMessages);
  const quickHits = quickResult?.hits?.hits ?? [];

  return (
    <>
      <div className="flex-1 overflow-y-auto px-3.5 py-2.5 flex flex-col gap-2 min-h-0">
        {!quickResult ? (
          <div className="text-faint font-mono text-[12px]">{wt("dock.hint")}</div>
        ) : quickHits.length === 0 ? (
          <div className="text-muted font-mono text-[12px]">
            {wt("dock.noMatch", { query: quickLastQuery, ms: quickResult.took })}
          </div>
        ) : (
          quickHits.map((hit) => {
            const hlSnippets = hit.highlight
              ? Object.entries(hit.highlight).flatMap(([field, vals]) =>
                  vals.map((v) => ({ field, snippet: v })),
                )
              : [];
            return (
              <div
                key={`${hit._index}-${hit._id}`}
                className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col gap-1"
              >
                <div className="flex items-center justify-between gap-2 font-mono text-[11.5px]">
                  <div className="flex items-center gap-2 min-w-0">
                    <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted">
                      {hit._index}
                    </span>
                    <span className="font-semibold text-ink truncate">{hit._id}</span>
                  </div>
                  <span className="text-faint tnum shrink-0">
                    {wt("dock.score", {
                      score: hit._score !== null ? hit._score.toFixed(3) : "-",
                    })}
                  </span>
                </div>
                {hlSnippets.length > 0 ? (
                  <div className="text-[12px] text-muted leading-snug flex flex-col gap-0.5">
                    {hlSnippets.slice(0, 2).map((item, idx) => (
                      <div key={`${item.field}-${idx}`}>
                        <span className="font-mono text-[11px] text-faint mr-1.5">
                          {item.field}:
                        </span>
                        {stripHighlightTags(item.snippet).map((seg, si) =>
                          seg.mark ? (
                            <mark
                              key={si}
                              className="bg-warn-soft text-ink font-semibold px-0.5 rounded-[3px]"
                            >
                              {seg.text}
                            </mark>
                          ) : (
                            <span key={si}>{seg.text}</span>
                          ),
                        )}
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="font-mono text-[11.5px] text-muted truncate">
                    {JSON.stringify(hit._source ?? {})}
                  </div>
                )}
              </div>
            );
          })
        )}
      </div>
      <EsQuickSearchForm
        compact={false}
        selectedIndexScope={selectedIndexScope}
        quickQuery={quickQuery}
        onQuickQueryChange={onQuickQueryChange}
        quickSearching={quickSearching}
        onSubmit={onSubmit}
      />
    </>
  );
}
