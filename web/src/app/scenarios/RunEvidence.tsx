import { CheckCircle2, CircleX, History, ListTree } from "lucide-react";
import { Button } from "@/components/ui";
import { useI18n, useScopedT } from "@/i18n";
import { scenarioMessages, type ScenarioKey } from "@/i18n/messages/scenarios";
import { comparisonFor, ownsOneOfEach, type Report } from "./model";
import { ExportReport } from "./ScenarioDrawers";

function Outcome({ passed }: { passed: boolean }) {
  const t = useScopedT(scenarioMessages);
  const Icon = passed ? CheckCircle2 : CircleX;
  return (
    <span className={`inline-flex items-center gap-1 text-[12px] font-medium ${passed ? "text-ok" : "text-err"}`}>
      <Icon className="size-3.5" />
      {t(passed ? "passed" : "failed")}
    </span>
  );
}

export function RunHistory({ runs, selected, disabled, onSelect }: {
  runs: Report[];
  selected?: Report;
  disabled: boolean;
  onSelect: (id: string) => void;
}) {
  const { locale } = useI18n();
  const t = useScopedT(scenarioMessages);
  return (
    <section className="rounded-[12px] border border-line bg-surface shadow-xs overflow-hidden">
      <h2 className="m-0 flex items-center gap-2 px-4 pt-4 pb-3 text-[13px] font-semibold">
        <History className="size-3.5 text-muted" /> {t("history")}
      </h2>
      {runs.length === 0 && <p className="m-0 px-4 pb-3 text-[12px] text-muted">{t("empty")}</p>}
      <div>
        {runs.map((run) => {
          const date = new Date(run.startedAt);
          const active = run.id === selected?.id;
          return (
            <button
              key={run.id}
              type="button"
              aria-pressed={active}
              disabled={disabled}
              onClick={() => onSelect(run.id)}
              className={`flex w-full flex-col gap-1 px-4 py-2.5 text-left cursor-pointer disabled:cursor-wait disabled:opacity-60 border-0 border-l-2 transition-colors enabled:hover:bg-hover ${
                active ? "border-accent bg-hover" : "border-transparent bg-transparent"
              }`}
            >
              <span className="flex w-full items-center justify-between gap-2 text-[12.5px] font-medium text-ink">
                {t(run.strategy)}
                <Outcome passed={run.passed} />
              </span>
              <span className="flex w-full justify-between text-muted font-mono text-[11px] tnum">
                <span title={run.id}>{run.id.slice(0, 8)}</span>
                <time dateTime={run.startedAt} title={date.toLocaleString(locale)}>
                  {date.toLocaleTimeString(locale, { hour12: false })}
                </time>
              </span>
            </button>
          );
        })}
      </div>
      <p className="m-0 px-4 py-3 border-t border-line text-[11.5px] text-muted leading-5">
        {t("ephemeral")}
      </p>
    </section>
  );
}

const metrics = ["callbackAttempts", "completedJobs", "capturedEmails"] as const;

function Assertions({ report, other }: { report: Report; other?: Report }) {
  const t = useScopedT(scenarioMessages);
  const columns = other
    ? report.strategy === "always" ? [report, other] : [other, report]
    : [report];

  return (
    <table className="w-full border-collapse text-[12px] text-right tnum">
      <thead>
        <tr className="text-muted">
          <th className="py-2 text-left font-medium">{t("check")}</th>
          <th className="py-2 pl-2 font-medium">{t("expected")}</th>
          {columns.map((run) => (
            <th
              key={run.id}
              title={run.id}
              className={`py-2 pl-2 ${run === report ? "text-ink font-semibold" : "font-medium"}`}
            >
              {t(run.strategy)}
            </th>
          ))}
        </tr>
      </thead>
      {report.checks.map((check) => (
        <tbody key={check.name}>
          <tr className="bg-subtle border-y border-line">
            <th colSpan={columns.length + 2} scope="rowgroup" className="px-2 py-1.5 text-left font-medium">
              {t(check.name)}
              <span className="ml-2 font-mono text-[11px] text-muted">
                {check.name === "retry" ? "E17 → E17" : "E17 + E18"}
              </span>
            </th>
          </tr>
          {metrics.map((key) => (
            <tr key={key} className="border-b border-line last:border-b-0">
              <th scope="row" className="py-2 pl-2 text-left font-normal text-muted">{t(key)}</th>
              <td className="py-2 pl-2 font-mono text-muted">{check.expected[key]}</td>
              {columns.map((run) => {
                const result = run.checks.find((c) => c.name === check.name);
                const actual = result?.actual[key];
                const mismatch = actual !== check.expected[key];
                return (
                  <td key={run.id} className="py-2 pl-2">
                    <span className={`inline-flex items-center gap-1.5 font-mono font-medium ${
                      mismatch ? "text-err" : "text-ink"
                    }`}>
                      {mismatch && <CircleX aria-label={t("failed")} className="size-3" />}
                      {actual ?? "—"}
                    </span>
                  </td>
                );
              })}
            </tr>
          ))}
          <tr>
            <th scope="row" className="py-2 pl-2 text-left font-normal text-muted">{t("ownership")}</th>
            <td className="py-2 pl-2 text-muted">{t("oneEach")}</td>
            {columns.map((run) => {
              const observations = run.checks.find((c) => c.name === check.name)?.ownership;
              const correct = observations?.length && observations.every(ownsOneOfEach);
              return (
                <td key={run.id} className="py-2 pl-2">
                  {observations?.length
                    ? <span className={correct ? "text-ink" : "font-medium text-err"}>
                        {t(correct ? "matched" : "mismatch")}
                      </span>
                    : "—"}
                </td>
              );
            })}
          </tr>
        </tbody>
      ))}
    </table>
  );
}

export function RunEvidence({ report, runs, onTimeline }: {
  report: Report;
  runs: Report[];
  onTimeline: () => void;
}) {
  const t = useScopedT(scenarioMessages);
  const other = comparisonFor(report, runs);
  return (
    <section className="rounded-[12px] border border-line bg-surface shadow-xs">
      <div className="flex flex-wrap items-center justify-between gap-2 px-4 pt-4">
        <div className="flex items-center gap-2">
          <h2 className="m-0 text-[14px] font-semibold">{t("evidence")}</h2>
          <Outcome passed={report.passed} />
        </div>
        <div className="flex items-center gap-1">
          <Button size="sm" variant="subtle" onClick={onTimeline}>
            <ListTree className="size-3.5" /> {t("more")}
          </Button>
          <ExportReport report={report} />
        </div>
      </div>
      <div className="px-4 pb-3">
        <p className="mt-2 mb-3 text-[12px] text-muted leading-5 break-words">
          <span className="text-ink font-medium">{t(report.strategy)}</span>
          {" · "}<code title={report.id}>{report.id.slice(0, 8)}</code>
          {" · "}{t(report.source)}{" · "}{t(report.engine)} {report.engineVersion}
          {" · "}<span className="tnum">{report.durationMs} ms</span>
        </p>
        <div className="overflow-x-auto">
          <Assertions report={report} other={other} />
        </div>
        <p className="mt-2 mb-0 text-[11.5px] leading-5 text-muted">
          {other
            ? <>{t("compared")} <code title={other.id}>{other.id.slice(0, 8)}</code> · {t("compareNote")}</>
            : t("noComparison")}
        </p>
      </div>
      <div className="border-t border-line px-4 py-3 text-[12px] text-muted leading-5">
        {report.source === "reference" && <p className="m-0 text-ink">{t("notApp")}</p>}
        {t("notCovered")} · {report.unverified.map((key) => t(key as ScenarioKey)).join(" / ")}
      </div>
    </section>
  );
}
