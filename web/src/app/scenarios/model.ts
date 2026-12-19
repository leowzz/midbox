export type Strategy = "always" | "dedupe";

export interface Counts {
  callbackAttempts: number;
  completedJobs: number;
  capturedEmails: number;
}

export interface Spec {
  version: number;
  name: string;
  requires: Record<string, string[]>;
  fixture: string;
  test: string;
  expect: Counts;
  limits: { ttl: string; externalNetwork: "deny" };
}

export interface Check {
  name: "retry" | "control";
  expected: Counts;
  actual: Counts;
  passed: boolean;
  ownership: {
    afterAttempt: number;
    id: string;
    completed: boolean;
    emails: number;
  }[];
  events: {
    id: string;
    step: "callback" | "response_lost" | "completed" | "email";
    count: number;
  }[];
}

export function ownsOneOfEach(observation: Check["ownership"][number]) {
  return observation.completed && observation.emails === 1;
}

export interface Report {
  id: string;
  spec: Spec;
  fingerprint: string;
  source: "reference" | "application";
  strategy: Strategy;
  engine: "embedded" | "redis";
  engineVersion: string;
  startedAt: string;
  durationMs: number;
  passed: boolean;
  checks: Check[];
  unverified: string[];
}

export interface Plan {
  spec: Spec;
  fingerprint: string;
  target: "home";
  supported: boolean;
  gaps: string[];
  gates: {
    service: "telemetry" | "cache" | "callback" | "data";
    status: "unverified" | "blocked";
    required: string[];
  }[];
}

interface Scope {
  project: string;
  generation: string;
}

export interface ScenarioState extends Scope {
  spec: Spec;
  plan: Plan;
  runs: Report[];
}

export interface RunResponse extends Scope {
  report: Report;
}

// The server also verifies the namespace generation before saving each result.
export function acceptRun(state: ScenarioState, strategy: Strategy, result: RunResponse) {
  if (
    result.project !== state.project ||
    result.generation !== state.generation ||
    result.report?.fingerprint !== state.plan.fingerprint ||
    result.report?.strategy !== strategy
  ) {
    return null;
  }
  return { ...state, runs: [result.report, ...state.runs].slice(0, 8) };
}

// Only the delivery strategy may differ. Runs already belong to one namespace generation.
export function comparisonFor(selected: Report, runs: Report[]) {
  return runs.find(
    (run) =>
      run.strategy !== selected.strategy &&
      run.fingerprint === selected.fingerprint &&
      run.source === selected.source &&
      run.engine === selected.engine &&
      run.engineVersion === selected.engineVersion,
  );
}

export function reportName(report: Report) {
  return `report-${report.id}.json`;
}

export function downloadJson(filename: string, value: Spec | Report) {
  const url = URL.createObjectURL(
    new Blob([JSON.stringify(value, null, 2) + "\n"], { type: "application/json" }),
  );
  const anchor = document.createElement("a");
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}
