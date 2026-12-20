import { useEffect, useState } from "react";
import { ChevronRight, Loader2 } from "lucide-react";
import { request } from "@/api/client";
import { Button, SlideDrawer } from "@/components/ui";
import { CopyCommand } from "@/components/CopyCommand";
import { useScopedT } from "@/i18n";
import { deploymentMessages, type DeploymentKey } from "@/i18n/messages/deployment";

interface Gate {
  service: "telemetry" | "cache" | "callback" | "data";
  status: "blocked" | "unverified";
  required: DeploymentKey[];
}

// An older console, a proxy login page or a partial response cannot establish
// readiness. Never infer permission to deploy from a missing requirement.
export function readRequirements(data: { gates?: Gate[] }): Gate[] {
  const gates = data?.gates;
  const workloads = new Set(["telemetry", "cache", "callback", "data"]);
  if (!Array.isArray(gates) || !gates.every((gate) =>
    gate && workloads.delete(gate.service) && ["blocked", "unverified"].includes(gate.status)
    && Array.isArray(gate.required) && gate.required.length > 0
    && gate.required.every((key) => typeof key === "string" && Object.hasOwn(deploymentMessages.en, key))
  ) || workloads.size) {
    throw new Error("Incomplete deployment requirements");
  }
  return gates;
}

export function WorkloadChecks({ gate }: { gate: Gate }) {
  const t = useScopedT(deploymentMessages);
  return (
    <details className="group" open={gate.service === "telemetry"}>
      <summary className="flex cursor-pointer list-none items-center gap-2 py-3.5 text-[13px] font-medium hover:text-ink">
        <ChevronRight className="size-3.5 text-muted group-open:rotate-90" />
        <span className="flex-1">{t(gate.service)}</span>
        <span className={gate.status === "blocked" ? "text-err" : "text-muted"}>{t(gate.status)}</span>
      </summary>
      <div className="pb-4 pl-5">
        <ul className="m-0 grid grid-cols-1 gap-x-4 gap-y-1 list-disc pl-4 text-[12.5px] text-muted leading-5 sm:grid-cols-2">
          {gate.required.map((need) => <li key={need}>{t(need)}</li>)}
        </ul>
        {gate.service === "telemetry" && (
          <>
            <p className="m-0 mt-3 text-[12.5px] leading-5 text-muted">{t("homeTelemetryHint")}</p>
            <CopyCommand title={t("homePlan")} command="midbox home plan --config home.json --json" />
            <CopyCommand title={t("homeStatus")} command="midbox home status --observer home-observer.json --json" />
          </>
        )}
      </div>
    </details>
  );
}

export default function DeploymentChecks({ onClose }: { onClose: () => void }) {
  const t = useScopedT(deploymentMessages);
  const [attempt, setAttempt] = useState(0);
  const [gates, setGates] = useState<Gate[] | null>(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    const deadline = window.setTimeout(() => {
      controller.abort();
      setFailed(true);
    }, 8000);
    request<{ gates: Gate[] }>("/api/home/readiness", { signal: controller.signal })
      .then(readRequirements)
      .then((next) => { if (!controller.signal.aborted) setGates(next); })
      .catch(() => { if (!controller.signal.aborted) setFailed(true); })
      .finally(() => window.clearTimeout(deadline));
    return () => {
      window.clearTimeout(deadline);
      controller.abort();
    };
  }, [attempt]);

  return (
    <SlideDrawer open size="lg" title={t("title")} onClose={onClose}>
      <p className="m-0 pb-4 text-[13px] text-muted leading-5">{t("intro")}</p>
      {failed ? (
        <div role="alert" className="flex items-center gap-3 text-[13px] text-err">
          {t("failed")}
          <Button size="sm" onClick={() => { setFailed(false); setAttempt((n) => n + 1); }}>{t("retry")}</Button>
        </div>
      ) : gates ? (
        <div className="divide-y divide-line border-y border-line text-ink">
          {gates.map((gate) => <WorkloadChecks gate={gate} key={gate.service} />)}
        </div>
      ) : (
        <div role="status" className="flex gap-2 items-center text-[13px] text-muted">
          <Loader2 className="size-4 motion-safe:animate-spin" />{t("loading")}
        </div>
      )}
    </SlideDrawer>
  );
}
