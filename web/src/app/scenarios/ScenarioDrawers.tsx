import { CopyCommand as Command } from "@/components/CopyCommand";
import { Download } from "lucide-react";
import { Button, SlideDrawer } from "@/components/ui";
import { JsonCodeBlock } from "@/components/workbench";
import { useScopedT } from "@/i18n";
import { scenarioMessages } from "@/i18n/messages/scenarios";
import { downloadJson, ownsOneOfEach, reportName, type Report, type Spec } from "./model";

export type Drawer = "input" | "cli" | "timeline";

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

export function ScenarioDrawer({ drawer, spec, report, onClose }: {
  drawer: Drawer;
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
        </>
      )}
      {drawer === "timeline" && report && <Timeline report={report} />}
    </SlideDrawer>
  );
}
