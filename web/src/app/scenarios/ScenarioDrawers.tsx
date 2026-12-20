import { useState } from "react";
import { Check, Copy, Download } from "lucide-react";
import { Button, IconButton, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { scenarioMessages, type ScenarioKey } from "@/i18n/messages/scenarios";
import { downloadJson, ownsOneOfEach, reportName, type Plan, type Report, type Spec } from "./model";

export type Drawer = "input" | "cli" | "gates" | "timeline";

export function GateList({ plan, expanded = false }: { plan: Plan; expanded?: boolean }) {
  const t = useScopedT(scenarioMessages);
  return (
    <div className="divide-y divide-line">
      {plan.gates.map((gate) => (
        <div key={gate.service} className="py-2.5">
          <div className="flex items-center justify-between gap-2 text-[12.5px]">
            <span className="font-medium text-ink">{t(gate.service)}</span>
            <span className={gate.status === "blocked" ? "text-err" : "text-muted"}>
              {t(gate.status)}
            </span>
          </div>
          {expanded && (
            <ul className="m-0 mt-2 list-disc pl-4 text-[12px] leading-6 text-muted">
              {gate.required.map((need) => <li key={need}>{t(need as ScenarioKey)}</li>)}
            </ul>
          )}
          {expanded && gate.service === "telemetry" && (
            <div className="pb-2">
              <p className="mt-2 mb-0 text-[12px] leading-5 text-muted">{t("homeTelemetryHint")}</p>
              <Command title={t("homePlan")} command="midbox home plan --config home.json --json" />
              <Command title={t("homeStatus")} command="midbox home status --observer home-observer.json --json" />
            </div>
          )}
        </div>
      ))}
    </div>
  );
}

export function ExportSpec({ spec }: { spec: Spec }) {
  const t = useScopedT(scenarioMessages);
  return (
    <Button size="sm" onClick={() => downloadJson(spec.name + ".json", spec)}>
      <Download className="size-3.5" />
      {t("exportSpec")}
    </Button>
  );
}

export function ExportReport({ report }: { report: Report }) {
  const t = useScopedT(scenarioMessages);
  return (
    <Button size="sm" onClick={() => downloadJson(reportName(report), report)}>
      <Download className="size-3.5" />
      {t("report")}
    </Button>
  );
}

function Command({ title, command }: { title: string; command: string }) {
  const t = useScopedT(scenarioMessages);
  const [status, setStatus] = useState<"copy" | "copied" | "cliCopyFailed">("copy");
  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      setStatus("copied");
    } catch {
      setStatus("cliCopyFailed");
    }
  }
  return (
    <div className="mt-5">
      <h3 className="m-0 mb-2 text-[12.5px] font-semibold text-ink">{title}</h3>
      <div className="flex items-start gap-2 rounded-[7px] border border-line bg-subtle p-2.5">
        <code className="flex-1 min-w-0 text-ink text-[12px] leading-5 [overflow-wrap:anywhere] select-all">
          {command}
        </code>
        <IconButton subtle title={t(status)} aria-label={t(status)} onClick={() => void copy()}>
          {status === "copied" ? <Check className="size-3.5 text-ok" /> : <Copy className="size-3.5" />}
        </IconButton>
      </div>
      <div role="status" className={status === "cliCopyFailed" ? "text-err mt-1 text-xs" : "sr-only"}>
        {status !== "copy" && t(status)}
      </div>
    </div>
  );
}

function Timeline({ report }: { report: Report }) {
  const t = useScopedT(scenarioMessages);
  return (
    <div className="text-[12.5px]">
      <dl className="m-0 grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-2 text-muted">
        <dt>{t("runID")}</dt><dd className="m-0 font-mono break-all">{report.id}</dd>
        <dt>{t("fingerprint")}</dt><dd className="m-0 font-mono break-all">{report.fingerprint}</dd>
        <dt>{t("source")}</dt><dd className="m-0">{t(report.source)}</dd>
        <dt>{t("engine")}</dt>
        <dd className="m-0 break-all">{t(report.engine)} · {report.engineVersion}</dd>
      </dl>
      {report.checks.map((check) => (
        <section key={check.name} className="mt-6">
          <h3 className="m-0 mb-2 flex items-center justify-between text-[13px] font-semibold">
            {t(check.name)}
            <span className={check.passed ? "text-ok" : "text-err"}>
              {t(check.passed ? "passed" : "failed")}
            </span>
          </h3>
          <ol className="m-0 list-none p-0 divide-y divide-line">
            {check.events.map((event, index) => (
              <li key={index} className="flex items-center gap-3 py-2">
                <span className="font-mono text-faint tnum">{String(index + 1).padStart(2, "0")}</span>
                <code className="text-muted">{event.id}</code>
                <span className="flex-1">{t(event.step === "callback" ? "stepCallback" : event.step)}</span>
                <span className="font-mono tnum">{event.count}</span>
              </li>
            ))}
          </ol>
          <div className="mt-2 rounded-[7px] border border-line bg-subtle p-3">
            <h4 className="m-0 text-[12px] font-semibold">{t("ownership")}</h4>
            <p className="mt-1 mb-2 text-[11.5px] leading-5 text-muted">{t("ownershipHint")}</p>
            {check.ownership.map((observation) => (
              <div
                key={observation.afterAttempt + "/" + observation.id}
                className="flex flex-wrap items-center gap-x-2 py-1 text-[12px] tnum"
              >
                <span className="text-muted">{t("afterAttempt", { n: observation.afterAttempt })}</span>
                <code>{observation.id}</code>
                <span className={`ml-auto ${ownsOneOfEach(observation) ? "text-ink" : "font-medium text-err"}`}>
                  {t("eventTotals", { jobs: Number(observation.completed), emails: observation.emails })}
                </span>
              </div>
            ))}
          </div>
        </section>
      ))}
    </div>
  );
}

export function ScenarioDrawer({ drawer, plan, spec, report, onClose }: {
  drawer: Drawer;
  plan: Plan;
  spec: Spec;
  report?: Report;
  onClose: () => void;
}) {
  const t = useScopedT(scenarioMessages);
  return (
    <SlideDrawer
      open
      title={t(drawer === "cli" ? "replay" : drawer)}
      subtitle={spec.name}
      size="lg"
      onClose={onClose}
      footer={
        drawer === "input" ? <ExportSpec spec={spec} /> :
        drawer === "timeline" && report ? <ExportReport report={report} /> : undefined
      }
    >
      {drawer === "input" && (
        <>
          <p className="m-0 mb-4 text-[12.5px] leading-5 text-muted">{t("inputNote")}</p>
          <JsonCodeBlock value={spec} language="json" />
        </>
      )}
      {drawer === "cli" && (
        <>
          <p className="m-0 text-[12.5px] leading-5 text-muted">{t("cliGuide")}</p>
          {report && (
            <Command title={t("cliReplay")} command={`midbox replay ${reportName(report)} --json`} />
          )}
          <Command
            title={t("cliRun")}
            command="midbox run export-notify-retry --strategy always --out baseline.json --json"
          />
          <p className="mt-2 text-[12px] text-muted">{t("cliFailedExpected")}</p>
          <Command
            title={t("cliFix")}
            command="midbox replay baseline.json --strategy dedupe --compare baseline.json --json"
          />
          <Command title={t("cliPlan")} command="midbox plan export-notify-retry --target home --json" />
        </>
      )}
      {drawer === "gates" && (
        <>
          <p className="m-0 mb-3 text-[12.5px] leading-5 text-muted">{t("homeNote")}</p>
          <GateList plan={plan} expanded />
        </>
      )}
      {drawer === "timeline" && report && <Timeline report={report} />}
    </SlideDrawer>
  );
}
