import { useCallback, useState } from "react";
import {
  AlertCircle, ArrowRight, ClipboardList, FileJson, Inbox, LoaderCircle, MailCheck,
  Pin, Play, RefreshCw, Repeat2, Terminal, Unplug,
} from "lucide-react";
import { consoleUrl } from "@/api/base";
import { Button, IconButton } from "@/components/ui";
import { useScopedT } from "@/i18n";
import { scenarioMessages } from "@/i18n/messages/scenarios";
import { ExportSpec, GateList, ScenarioDrawer, type Drawer } from "./ScenarioDrawers";
import { RunEvidence, RunHistory } from "./RunEvidence";
import { useScenarios } from "./useScenarios";

function DeliveryFlow() {
  const t = useScopedT(scenarioMessages);
  const steps = [
    { Icon: Inbox, label: t("received") },
    { Icon: MailCheck, label: t("delivered") },
    { Icon: Unplug, label: t("lost") },
    { Icon: Repeat2, label: t("redelivered") },
  ];
  return (
    <ol className="my-5 flex list-none p-0">
      {steps.map(({ Icon, label }, index) => (
        <li key={label} className="relative flex flex-1 flex-col items-center gap-2 text-center">
          <span className={`grid size-9 place-items-center rounded-[10px] ${
            index === 2 ? "bg-warn-soft text-warn" : "bg-subtle border border-line text-muted"
          }`}>
            <Icon className="size-[17px]" />
          </span>
          {index < steps.length - 1 && (
            <span className="absolute top-[17px] left-[calc(50%+24px)] w-[calc(100%-48px)] h-px bg-line-strong">
              <ArrowRight className="absolute right-[-3px] -top-[6px] size-[13px] text-faint" />
            </span>
          )}
          <span className="text-[11.5px] font-medium leading-4">{label}</span>
        </li>
      ))}
    </ol>
  );
}

function WebhookHypothesis({ onConfirm }: { onConfirm: () => void }) {
  const t = useScopedT(scenarioMessages);
  return (
    <section className="max-w-[660px] mx-auto rounded-[12px] border border-line bg-surface shadow-xs p-5">
      <p className="m-0 mb-2 text-[12px] text-muted">{t("fromWebhook")}</p>
      <h2 className="m-0 text-[16px] font-semibold">{t("choose")}</h2>
      <DeliveryFlow />
      <p className="text-[13px] leading-6">{t("hypothesis")}</p>
      <p className="text-[12.5px] leading-5 text-muted">{t("privacy")}</p>
      <div className="mt-5 flex flex-wrap items-center justify-end gap-3">
        <a className="text-muted text-[12.5px] hover:text-ink" href={consoleUrl("/services/webhook")}>
          {t("cancel")}
        </a>
        <Button variant="primary" onClick={onConfirm}>
          {t("confirm")} <ArrowRight className="size-3.5" />
        </Button>
      </div>
    </section>
  );
}

interface Props {
  project: string | null;
  pinned: boolean;
  fromWebhook: boolean;
  onFollow: () => void;
}

export default function ScenariosPage({ project, pinned, fromWebhook, onFollow }: Props) {
  const t = useScopedT(scenarioMessages);
  const [confirmed, setConfirmed] = useState(!fromWebhook);
  const [drawer, setDrawer] = useState<Drawer | null>(null);
  const [selectedId, setSelectedId] = useState<string>();
  const clearDetails = useCallback(() => {
    setSelectedId(undefined);
    setDrawer(null);
  }, []);
  const { data, running, failure, refresh, run } = useScenarios(project ?? "", confirmed, clearDetails);
  const selected = data?.runs.find((report) => report.id === selectedId) ?? data?.runs[0];
  const showDraft = !confirmed && !!project;

  function reload() {
    clearDetails();
    refresh();
  }

  return (
    <div className="flex-1 overflow-y-auto px-4 py-4 md:px-8 md:py-6">
      <div className="@container mx-auto flex w-full max-w-[1240px] flex-col gap-5 text-ink">
        <header className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-2 min-w-0">
            <h1 className="m-0 text-[20px] font-semibold tracking-[-0.025em]">{t("title")}</h1>
            {project && (
              <span className="inline-flex items-center gap-1.5 min-w-0 text-[12px] text-muted">
                {pinned && <Pin className="size-3 shrink-0" />}
                <span className="shrink-0">{t(pinned ? "pinned" : "following")}</span>
                <code className="truncate text-ink" title={project}>{project}</code>
              </span>
            )}
            {pinned && <Button size="xs" variant="subtle" onClick={onFollow}>{t("follow")}</Button>}
          </div>
          {data && (
            <div className="flex items-center gap-2">
              <Button size="sm" onClick={() => setDrawer("cli")}>
                <Terminal className="size-3.5" /> CLI
              </Button>
              <IconButton subtle title={t("refresh")} aria-label={t("refresh")} onClick={reload}>
                <RefreshCw className="size-3.5" />
              </IconButton>
            </div>
          )}
        </header>
        {showDraft && <WebhookHypothesis onConfirm={() => setConfirmed(true)} />}
        {(project === "" || failure) && (
          <div role="alert" className="flex flex-wrap items-center gap-3 rounded-[10px] border border-line bg-surface p-4">
            <AlertCircle className="size-4 text-err" />
            <div className="min-w-0 flex-1 text-[13px]">
              {failure ? t(failure.code) : t("noProject")}
              {failure?.message && <p className="m-0 mt-1 break-words text-[12px] text-muted">{failure.message}</p>}
            </div>
            {project && <Button size="sm" onClick={reload}>{t("retryRead")}</Button>}
          </div>
        )}
        {!showDraft && !data && !failure && project !== "" && (
          <div role="status" className="flex items-center gap-2 py-6 text-[13px] text-muted">
            <LoaderCircle className="size-4 motion-safe:animate-spin" /> {t("loading")}
          </div>
        )}
        {data && (
          <div className="grid items-start gap-5 @min-[850px]:grid-cols-[minmax(0,1fr)_280px]">
            <div className="min-w-0 flex flex-col gap-5">
              <section className="rounded-[12px] border border-line bg-surface shadow-xs">
                <div className="p-4 @min-[580px]:p-5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <h2 className="m-0 text-[16px] tracking-[-0.015em] font-semibold">{t("scenario")}</h2>
                      <span className="rounded-[5px] bg-subtle px-1.5 py-0.5 text-[11px] text-muted border border-line">
                        {t("synthetic")}
                      </span>
                    </div>
                    <div className="flex items-center gap-1">
                      <Button size="sm" variant="subtle" onClick={() => setDrawer("input")}>
                        <FileJson className="size-3.5" /> {t("viewSpec")}
                      </Button>
                      <ExportSpec spec={data.spec} />
                    </div>
                  </div>
                  <p className="mb-0 mt-3 text-[13px] leading-6 text-muted">{t("hypothesis")}</p>
                  <DeliveryFlow />
                  <p className="m-0 text-[12px] leading-5 text-muted">{t("controlHint")}</p>
                </div>
                <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 border-t border-line bg-subtle rounded-b-[12px]">
                  <span className="text-[11.5px] text-muted">{t("isolation", { ttl: data.spec.limits.ttl })}</span>
                  <div className="flex flex-wrap gap-2">
                    {(["always", "dedupe"] as const).map((strategy) => (
                      <Button
                        key={strategy}
                        variant={(selected?.strategy === "always" ? "dedupe" : "always") === strategy ? "primary" : "default"}
                        disabled={!!running || !data.plan.supported}
                        onClick={() => {
                          setSelectedId(undefined);
                          run(strategy);
                        }}
                      >
                        {running === strategy
                          ? <LoaderCircle className="size-3.5 motion-safe:animate-spin" />
                          : <Play className="size-3.5" />}
                        {t(strategy === "always" ? "runAlways" : "runDedupe")}
                      </Button>
                    ))}
                  </div>
                  {!data.plan.supported && <div role="alert" className="text-err text-xs">{data.plan.gaps.join(" · ")}</div>}
                </div>
              </section>
              <div aria-live="polite">
                {running || !selected ? (
                  <p className="m-0 text-[12.5px] leading-5 text-muted">
                    {running ? t("running", { strategy: t(running) }) : t("start")}
                  </p>
                ) : (
                  <RunEvidence report={selected} runs={data.runs} onTimeline={() => setDrawer("timeline")} />
                )}
              </div>
            </div>
            <aside className="grid gap-5 @min-[580px]:grid-cols-2 @min-[850px]:grid-cols-1">
              <RunHistory runs={data.runs} selected={selected} onSelect={setSelectedId} />
              <section className="rounded-[12px] border border-line bg-surface shadow-xs p-4">
                <h2 className="m-0 flex items-center gap-2 text-[13px] font-semibold">
                  <ClipboardList className="size-3.5 text-muted" /> {t("home")}
                </h2>
                <p className="my-2 text-[12px] leading-5 text-muted">{t("homeNote")}</p>
                <GateList plan={data.plan} />
                <Button className="mt-2 w-full" size="sm" onClick={() => setDrawer("gates")}>
                  {t("gates")} <ArrowRight className="size-3.5" />
                </Button>
              </section>
            </aside>
          </div>
        )}
        {data && drawer && (
          <ScenarioDrawer
            drawer={drawer}
            plan={data.plan}
            spec={data.spec}
            report={selected}
            onClose={() => setDrawer(null)}
          />
        )}
      </div>
    </div>
  );
}
