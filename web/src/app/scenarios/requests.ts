import { consoleUrl } from "@/api/base";
import { request } from "@/api/client";
import { acceptRun, type RunResponse, type ScenarioState, type Strategy } from "./model";

export interface ScenarioView {
  data: ScenarioState | null;
  running: Strategy | null;
  failure: { code: "invalid" | "timeout" | "requestFailed"; message?: string } | null;
}

export const initialView: ScenarioView = { data: null, running: null, failure: null };

const pathFor = (project: string) => "/api/scenarios?project=" + encodeURIComponent(project);

// Poll only the identity. Reloading reports on every tick would interrupt runs
// and discard the user's selection when the namespace has not changed.
export function watchGeneration(project: string, generation: string, invalidate: () => void) {
  let probe: AbortController | null = null;
  let stopped = false;

  function stop() {
    stopped = true;
    probe?.abort();
    window.clearInterval(timer);
    document.removeEventListener("visibilitychange", onVisibility);
  }

  async function check() {
    if (stopped || document.hidden || probe) return;
    const controller = new AbortController();
    probe = controller;
    const deadline = setTimeout(() => controller.abort(), 3_000);
    let same = false;
    try {
      const response = await fetch(consoleUrl(pathFor(project)), {
        method: "HEAD",
        cache: "no-store",
        signal: controller.signal,
      });
      same = response.ok && response.headers.get("Midbox-Generation") === generation;
    } catch {
      // A failed identity check must not leave old reports on screen.
    } finally {
      clearTimeout(deadline);
    }
    if (stopped || probe !== controller) return;
    probe = null;
    if (!same || controller.signal.aborted) {
      invalidate();
    }
  }

  function onVisibility() {
    probe?.abort();
    probe = null;
    if (!document.hidden) void check();
  }

  const timer = window.setInterval(check, 3_000);
  document.addEventListener("visibilitychange", onVisibility);
  return stop;
}

// One request owner per mounted namespace. Some transports can still deliver
// a response after abort, so check ownership again before publishing results.
export function scenarioRequests(project: string) {
  let current: AbortController | null = null;

  function cancel() {
    current?.abort();
    current = null;
  }

  async function load(
    publish: (view: ScenarioView) => void,
    run?: { state: ScenarioState; strategy: Strategy },
  ) {
    if (!project || (run && (current || run.state.project !== project))) return;
    cancel();
    const controller = new AbortController();
    current = controller;
    const { signal } = controller;
    const timeout = setTimeout(() => controller.abort(), 30_000);
    const path = pathFor(project);
    publish({ ...initialView, data: run?.state ?? null, running: run?.strategy ?? null });

    try {
      let next: ScenarioState | null;
      if (run) {
        const { generation, spec } = run.state;
        const result = await request<RunResponse>(path, {
          method: "POST",
          signal,
          body: JSON.stringify({ generation, spec, strategy: run.strategy }),
        });
        next = acceptRun(run.state, run.strategy, result);
      } else {
        const result = await request<ScenarioState>(path, { signal, cache: "no-store" });
        next = result?.project === project && result.generation && result.plan?.fingerprint && result.spec
          ? { ...result, runs: result.runs ?? [] }
          : null;
      }
      if (current !== controller) return;
      signal.throwIfAborted();
      publish({ ...initialView, data: next, failure: next ? null : { code: "invalid" } });
    } catch (err) {
      if (current !== controller) return;
      publish({
        ...initialView,
        failure: signal.aborted
          ? { code: "timeout" }
          : { code: "requestFailed", message: err instanceof Error ? err.message : String(err) },
      });
    } finally {
      clearTimeout(timeout);
      if (current === controller) current = null;
    }
  }

  return { load, cancel };
}
