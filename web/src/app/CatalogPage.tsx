import { useEffect, useState } from "react";
import { ArrowUpRight } from "lucide-react";
import { api } from "@/api/client";
import type { CatalogResponse } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { StatusPill } from "@/components/ui";
import { useI18n } from "@/i18n";

export function CatalogPage({
  onError,
  onOpenService,
}: {
  onError: (msg: string) => void;
  onOpenService: (type: string) => void;
}) {
  const { t, serviceDescription } = useI18n();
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
          <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">
            {t("catalog.title")}
          </h1>
          <span className="text-[11.5px] font-mono px-2.5 py-0.5 rounded-full bg-surface border border-line text-muted shadow-xs">
            {t("catalog.summary", { registered: registered.length, planned: planned.length })}
          </span>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-[repeat(auto-fill,minmax(340px,1fr))] gap-3.5">
          {registered.map((m) => {
            const desc = serviceDescription(m.type, m.description);
            return (
              <button
                key={m.type}
                type="button"
                onClick={() => onOpenService(m.type)}
                className="bg-surface border border-line rounded-[12px] p-[18px] flex flex-col gap-3 shadow-sm text-left cursor-pointer transition-all hover:border-line-strong hover:shadow-md group"
              >
                <div className="flex items-start justify-between gap-2.5 w-full">
                  <div className="flex items-center gap-3 min-w-0">
                    <div className="w-9 h-9 rounded-[9px] bg-subtle border border-line grid place-items-center shrink-0 text-ink group-hover:border-line-strong transition-colors">
                      <EngineLogo type={m.type} size={22} />
                    </div>
                    <div className="min-w-0">
                      <div className="text-[15px] font-semibold text-ink flex items-center gap-2 flex-wrap">
                        <span>{m.display_name}</span>
                        <StatusPill state="running" label={t("catalog.builtIn")} />
                      </div>
                      <div className="text-[12px] text-muted font-mono mt-0.5">
                        {m.protocol} · :{m.default_port}
                      </div>
                    </div>
                  </div>
                </div>
                {desc && <div className="text-[12.5px] text-muted">{desc}</div>}
                <div className="flex items-center justify-between gap-2 pt-2 mt-auto w-full border-t border-line/70 text-[11px] font-mono text-faint">
                  <span className="truncate">{m.engine}</span>
                  <span className="shrink-0 inline-flex items-center gap-1 text-muted group-hover:text-ink transition-colors">
                    <span>{t("common.open")}</span>
                    <ArrowUpRight className="w-3 h-3" />
                  </span>
                </div>
              </button>
            );
          })}

          {planned.map((m) => {
            const desc = serviceDescription(m.type, m.description);
            return (
              <div
                key={m.type}
                className="bg-surface border border-line rounded-[12px] p-[18px] flex flex-col gap-3 shadow-sm opacity-90"
              >
                <div className="flex items-start justify-between gap-2.5">
                  <div className="flex items-center gap-3 min-w-0">
                    <div className="w-9 h-9 rounded-[9px] bg-subtle border border-line grid place-items-center shrink-0 text-muted">
                      <EngineLogo type={m.type} size={22} />
                    </div>
                    <div className="min-w-0">
                      <div className="text-[15px] font-semibold flex items-center gap-2 flex-wrap">
                        <span>{m.display_name}</span>
                        <StatusPill state="neutral" label={t("catalog.roadmap")} />
                      </div>
                      <div className="text-[12px] text-muted font-mono mt-0.5">
                        {m.protocol} · :{m.default_port}
                      </div>
                    </div>
                  </div>
                </div>
                {desc && <div className="text-[12.5px] text-muted">{desc}</div>}
                <div className="flex items-center justify-between gap-2 pt-2 mt-auto border-t border-line/70 text-[11px] font-mono text-faint">
                  <span className="truncate">{m.engine}</span>
                  <span className="shrink-0 text-faint">{t("catalog.comingSoon")}</span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
