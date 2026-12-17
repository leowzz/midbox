import { useEffect, useState } from "react";
import { api } from "@/api/client";
import type { CatalogResponse } from "@/api/types";
import { EngineDot, StatusPill } from "@/components/ui";
import { getEngineVisual } from "@/workbenches/theme";

export function CatalogPage({ onError }: { onError: (msg: string) => void }) {
  const [catalog, setCatalog] = useState<CatalogResponse | null>(null);

  useEffect(() => {
    let alive = true;
    api
      .catalog()
      .then((res) => {
        if (alive) setCatalog(res);
      })
      .catch((err: unknown) => {
        if (alive) onError(err instanceof Error ? err.message : String(err));
      });
    return () => {
      alive = false;
    };
  }, [onError]);

  const registered = catalog?.registered ?? [];
  const planned = catalog?.planned ?? [];

  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-[26px]">
      <div className="w-full max-w-[1120px] mx-auto flex flex-col gap-5">
        <div className="flex items-center gap-2.5 flex-wrap">
          <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">Engine Catalog</h1>
          <span className="text-[11.5px] font-mono px-2.5 py-0.5 rounded-full bg-surface border border-line text-muted shadow-xs">
            {registered.length} built-in · {planned.length} planned
          </span>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-[repeat(auto-fill,minmax(340px,1fr))] gap-3.5">
          {registered.map((m) => {
            const visual = getEngineVisual(m.type);
            const Icon = visual.icon;
            return (
              <div
                key={m.type}
                className="bg-surface border border-line rounded-[12px] p-[18px] flex flex-col gap-3 shadow-sm"
              >
                <div className="flex items-start justify-between gap-2.5">
                  <div className="flex items-center gap-3 min-w-0">
                    <div className="w-9 h-9 rounded-[9px] bg-subtle border border-line grid place-items-center shrink-0 text-ink">
                      <Icon className="w-4 h-4" />
                    </div>
                    <div className="min-w-0">
                      <div className="text-[15px] font-semibold flex items-center gap-2 flex-wrap">
                        <EngineDot colorVar={visual.colorVar} size={7} />
                        <span>{m.display_name}</span>
                        <StatusPill state="running" label="built-in" />
                      </div>
                      <div className="text-[12px] text-muted font-mono mt-0.5">
                        {m.protocol} · :{m.default_port}
                      </div>
                    </div>
                  </div>
                </div>
                {m.description && <div className="text-[12.5px] text-muted">{m.description}</div>}
                <div className="flex items-center justify-between gap-2 pt-2 border-t border-line/70 text-[11px] font-mono text-faint">
                  <span className="truncate">{m.engine}</span>
                  <span className="shrink-0 text-muted">{visual.primitiveLabel}</span>
                </div>
              </div>
            );
          })}

          {planned.map((m) => {
            const visual = getEngineVisual(m.type);
            const Icon = visual.icon;
            return (
              <div
                key={m.type}
                className="bg-surface border border-line rounded-[12px] p-[18px] flex flex-col gap-3 shadow-sm"
              >
                <div className="flex items-start justify-between gap-2.5">
                  <div className="flex items-center gap-3 min-w-0">
                    <div className="w-9 h-9 rounded-[9px] bg-subtle border border-line grid place-items-center shrink-0 text-muted">
                      <Icon className="w-4 h-4" />
                    </div>
                    <div className="min-w-0">
                      <div className="text-[15px] font-semibold flex items-center gap-2 flex-wrap">
                        <EngineDot colorVar={visual.colorVar} size={7} />
                        <span>{m.display_name}</span>
                        <StatusPill state="neutral" label="roadmap" />
                      </div>
                      <div className="text-[12px] text-muted font-mono mt-0.5">
                        {m.protocol} · :{m.default_port}
                      </div>
                    </div>
                  </div>
                </div>
                <div className="flex items-center justify-between gap-2 pt-2 border-t border-line/70 text-[11px] font-mono text-faint">
                  <span className="truncate">{m.engine}</span>
                  <span className="shrink-0 text-muted">{visual.primitiveLabel}</span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
