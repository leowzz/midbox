import { useEffect, useState } from "react";
import { ArrowUpRight } from "lucide-react";
import { api } from "@/api/client";
import type { CatalogResponse } from "@/api/types";
import { EngineLogo } from "@/components/EngineLogo";
import { useI18n, useScopedT } from "@/i18n";
import { overviewMessages } from "@/i18n/messages/overview";
import { ListNotice, ServiceFilter } from "./overview/ServiceFilter";
import { catalogGroups, type Availability } from "./overview/filters";

interface CatalogProps {
  onOpenService: (type: string) => void;
}

export function CatalogPage({ onOpenService }: CatalogProps) {
  const { t } = useI18n();
  const ot = useScopedT(overviewMessages);
  const [catalog, setCatalog] = useState<CatalogResponse | null>(null);
  const [failed, setFailed] = useState(false);
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    let alive = true;
    api.catalog().then((data) => {
      if (!alive) return;
      if (!Array.isArray(data.registered) || !Array.isArray(data.planned)) setFailed(true);
      else setCatalog(data);
    }).catch(() => {
      if (alive) setFailed(true);
    });
    return () => { alive = false; };
  }, [attempt]);

  return (
    <div className="min-h-0 flex-1 overflow-y-auto px-3 py-4 md:px-7 md:py-6">
      <div className="@container mx-auto flex max-w-[1200px] flex-col gap-4 text-ink">
        <header className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h1 className="m-0 text-xl font-semibold tracking-tight">{t("catalog.title")}</h1>
          {catalog && (
            <span className="text-xs text-muted tnum">
              {t("catalog.summary", { registered: catalog.registered.length, planned: catalog.planned.length })}
            </span>
          )}
        </header>
        {failed ? (
          <ListNotice text={ot("failedCatalog")} retry={() => { setFailed(false); setAttempt((n) => n + 1); }} />
        ) : catalog ? (
          <EngineDirectory catalog={catalog} onOpenService={onOpenService} />
        ) : (
          <ListNotice text={ot("loadCatalog")} loading />
        )}
      </div>
    </div>
  );
}

export function EngineDirectory({ catalog, onOpenService }: CatalogProps & { catalog: CatalogResponse }) {
  const i18n = useI18n();
  const { t } = i18n;
  const ot = useScopedT(overviewMessages);
  const [query, setQuery] = useState("");
  const [availability, setAvailability] = useState<Availability>("all");
  const groups = catalogGroups(catalog, availability, query, i18n);
  const total = catalog.registered.length + catalog.planned.length;
  if (!total) return <ListNotice text={ot("emptyCatalog")} />;

  return (
    <>
      <ServiceFilter<Availability>
        query={query} onQuery={setQuery} label={ot("searchCatalog")} statusLabel={ot("availability")}
        options={[
          { id: "all", label: t("common.all"), count: total },
          { id: "registered", label: t("catalog.builtIn"), count: catalog.registered.length },
          { id: "planned", label: t("catalog.roadmap"), count: catalog.planned.length },
        ]}
        selected={availability} onSelect={setAvailability}
      />
      {!groups.length && (
        <ListNotice text={ot("noEngines")} clear={() => { setQuery(""); setAvailability("all"); }} />
      )}
      {groups.map(({ id, labelKey, services }) => (
        <section key={id} aria-labelledby={"catalog-" + id} className="space-y-2">
          <h2 id={"catalog-" + id} className="text-[13px] font-semibold text-heading">{t(labelKey)}</h2>
          <div className="grid gap-2.5 @min-[660px]:grid-cols-2 @min-[1020px]:grid-cols-3">
            {services.map(({ meta, available, description }) => {
              const item = (
                <>
                  <span className="flex items-center gap-2">
                    <EngineLogo type={meta.type} size={21} />
                    <span className="min-w-0 flex-1 truncate text-sm font-semibold" title={meta.display_name}>
                      {meta.display_name}
                    </span>
                    {available ? (
                      <span className="inline-flex shrink-0 items-center gap-1 text-xs text-muted group-hover:text-ink">
                        {t("common.open")}<ArrowUpRight className="size-3.5" />
                      </span>
                    ) : (
                      <span className="shrink-0 rounded border border-line px-1.5 py-0.5 text-[11.5px] text-muted">
                        {t("catalog.roadmap")}
                      </span>
                    )}
                  </span>
                  {description && <span className="text-[12.5px] leading-5 text-muted">{description}</span>}
                  <span className="mt-auto flex items-baseline justify-between gap-2 pt-1 font-mono text-[11.5px] text-muted">
                    <span className="min-w-0 truncate" title={meta.protocol + " · " + meta.engine}>
                      {meta.protocol} · {meta.engine}
                    </span>
                    <span className="shrink-0 tnum" title={ot("defaultPort")}>
                      <span className="sr-only">{ot("defaultPort")}</span>:{meta.default_port}
                    </span>
                  </span>
                </>
              );
              const box = "flex min-w-0 flex-col gap-2 rounded-xl border border-line px-4 py-3.5";
              return available ? (
                <button
                  type="button" key={meta.type} onClick={() => onOpenService(meta.type)}
                  aria-label={t("palette.openWorkbench", { name: meta.display_name })}
                  className={box + " group cursor-pointer bg-surface text-left shadow-xs transition-colors hover:border-line-strong"}
                >
                  {item}
                </button>
              ) : (
                <div key={meta.type} className={box + " bg-subtle text-heading"}>{item}</div>
              );
            })}
          </div>
        </section>
      ))}
    </>
  );
}
