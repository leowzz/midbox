import assert from "node:assert/strict";
import { after, test } from "node:test";
import { fileURLToPath } from "node:url";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { createServer } from "vite";

// Use the existing compiler for TSX, without a listening socket or a browser.
const root = fileURLToPath(new URL("../", import.meta.url));
const server = await createServer({
  root,
  configFile: false,
  resolve: { alias: { "@": root + "src" } },
  server: { middlewareMode: true, hmr: false, watch: null },
  optimizeDeps: { noDiscovery: true },
  esbuild: { jsx: "automatic" },
});
after(() => server.close());

const prefix = "/tools/midbox";
globalThis.document = { querySelector: () => ({ content: prefix + "/" }) };
globalThis.window = { location: { pathname: prefix + "/scenarios", search: "?project=alpha" } };
const { parseRouteFromLocation, formatRouteUrl, webhookScenarioUrl } =
  await server.ssrLoadModule("/src/app/useConsoleRoute.ts");
const { scenarioRequests, watchGeneration } = await server.ssrLoadModule("/src/app/scenarios/requests.ts");
const { comparisonFor } = await server.ssrLoadModule("/src/app/scenarios/model.ts");
const { I18nProvider } = await server.ssrLoadModule("/src/i18n/index.tsx");
const { RunEvidence } = await server.ssrLoadModule("/src/app/scenarios/RunEvidence.tsx");
const { ScenarioDrawer } = await server.ssrLoadModule("/src/app/scenarios/ScenarioDrawers.tsx");
const { default: ScenariosPage } = await server.ssrLoadModule("/src/app/scenarios/ScenariosPage.tsx");

const report = {
  id: "a".repeat(32),
  strategy: "always",
  fingerprint: "input",
  engine: "embedded",
  engineVersion: "v1",
  source: "reference",
  durationMs: 1,
  unverified: ["crash_recovery"],
  passed: false,
  checks: [{
    name: "retry",
    expected: { callbackAttempts: 2, completedJobs: 1, capturedEmails: 1 },
    actual: { callbackAttempts: 2, completedJobs: 1, capturedEmails: 2 },
    ownership: [
      { afterAttempt: 1, id: "E17", completed: true, emails: 1 },
      { afterAttempt: 2, id: "E17", completed: true, emails: 2 },
    ],
  }],
};
const state = {
  project: "alpha",
  generation: "a1",
  spec: { name: "export-notify-retry" },
  plan: { fingerprint: report.fingerprint },
  runs: [report],
};

test("the proxy prefix survives direct links, back/forward and service tabs", () => {
  const current = parseRouteFromLocation();
  assert.equal(current.project, "alpha");
  assert.equal(formatRouteUrl(current), prefix + "/scenarios?project=alpha");
  assert.equal(webhookScenarioUrl("team A"), prefix + "/scenarios?project=team+A&from=webhook");
  window.location.search = "?project=";
  assert.equal(parseRouteFromLocation().project, "");
  window.location.search = "?project=alpha&project=beta";
  assert.equal(parseRouteFromLocation().project, "");
  window.location.search = "";
  assert.equal(parseRouteFromLocation().project, undefined);
  window.location = { pathname: prefix + "/services/redis/", search: "?tab=runtime" };
  assert.equal(formatRouteUrl(parseRouteFromLocation()), prefix + "/services/redis?tab=runtime");
  assert.equal(formatRouteUrl({ view: "overview" }), prefix + "/");
});

test("a late response cannot replace a refresh or survive leaving the namespace", async (t) => {
  const pending = [];
  const views = [];
  t.mock.method(globalThis, "fetch", (path, init) => new Promise((resolve) => {
    pending.push({ path, init, reply: (body) => resolve(Response.json(body)) });
  }));
  const client = scenarioRequests("alpha");
  const publish = (view) => views.push(view);
  const old = client.load(publish);
  const fresh = client.load(publish);
  assert.equal(pending[0].init.signal.aborted, true);
  assert.equal(pending[1].path, prefix + "/api/scenarios?project=alpha");
  pending[1].reply({ ...state, generation: "a2", runs: null });
  await fresh;
  pending[0].reply(state);
  await old;
  assert.equal(views.at(-1).data.generation, "a2");
  assert.deepEqual(views.at(-1).data.runs, []);
  const late = client.load(publish, { state, strategy: "always" });
  assert.deepEqual(JSON.parse(pending[2].init.body), {
    spec: state.spec, generation: "a1", strategy: "always",
  });
  client.cancel();
  const count = views.length;
  pending[2].reply({ project: "alpha", generation: "a1", report });
  await late;
  assert.equal(pending[2].init.signal.aborted, true);
  assert.equal(views.length, count);
});

test("reject other namespaces, stale generations and mismatched new reports", async (t) => {
  const client = scenarioRequests("alpha");
  let response = { ...state, project: "beta" };
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(response));
  let view;
  const publish = (next) => { view = next; };
  await scenarioRequests("").load(publish);
  assert.equal(fetch.mock.callCount(), 0);
  await client.load(publish);
  assert.equal(view.failure.code, "invalid");
  const valid = { project: "alpha", generation: "a1", report };
  for (const patch of [
    { project: "beta" },
    { generation: "a2" },
    { report: { ...report, fingerprint: "other" } },
    { report: { ...report, strategy: "dedupe" } },
  ]) {
    response = { ...valid, ...patch };
    await client.load(publish, { state, strategy: "always" });
    assert.equal(view.failure.code, "invalid");
    assert.equal(view.data, null);
  }
  response = valid;
  await client.load(publish, { state, strategy: "always" });
  assert.equal(view.failure, null);
  assert.equal(view.data.runs[0].id, report.id);
});

test("only compare an opposite strategy with identical input, source and engine", () => {
  const fixed = { ...report, id: "b".repeat(32), strategy: "dedupe" };
  const incompatible = [report, ...["fingerprint", "engine", "engineVersion", "source"]
    .map((field) => ({ ...fixed, [field]: "other" }))];
  assert.equal(comparisonFor(report, incompatible), undefined);
  assert.equal(comparisonFor(report, [...incompatible, fixed]), fixed);
});

test("the visible page checks identity, drops stale runs and cancels work on recreation", async (t) => {
  let tick;
  let visibility;
  window.setInterval = (callback, ms) => {
    assert.equal(ms, 3000);
    tick = callback;
    return 1;
  };
  window.clearInterval = () => { tick = undefined; };
  document.addEventListener = (_, callback) => { visibility = callback; };
  document.removeEventListener = () => { visibility = undefined; };

  let oldRun;
  let calls = 0;
  let head = () => new Response(null, { headers: { "Midbox-Generation": "a1" } });
  t.mock.method(globalThis, "fetch", async (path, init) => {
    assert.equal(path, prefix + "/api/scenarios?project=alpha");
    if (init.method === "POST") {
      return new Promise((reply) => { oldRun = { signal: init.signal, reply }; });
    }
    assert.equal(init.method, "HEAD");
    calls += 1;
    return head();
  });
  const client = scenarioRequests("alpha");
  let view;
  const pending = client.load((next) => { view = next; }, { state, strategy: "always" });
  let resets = 0;
  const stop = watchGeneration("alpha", "a1", () => {
    client.cancel();
    view = null;
    resets += 1;
  });
  await tick();
  assert.equal(view.running, "always");
  assert.equal(oldRun.signal.aborted, false);
  document.hidden = true;
  visibility();
  await tick();
  assert.equal(calls, 1);
  document.hidden = false;
  head = () => new Response(null, { headers: { "Midbox-Generation": "a2" } });
  visibility();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls, 2);
  assert.equal(oldRun.signal.aborted, true);
  oldRun.reply(Response.json({ project: "alpha", generation: "a1", report }));
  await pending;
  assert.equal(view, null);
  head = () => new Response(null, { status: 404 });
  await tick();
  head = () => { throw new Error("offline"); };
  await tick();
  assert.equal(resets, 3);
  stop();
  assert.equal(tick, undefined);
  assert.equal(visibility, undefined);
});

test("Webhook entry asks for the hypothesis before revealing any run actions", () => {
  const html = renderToStaticMarkup(h(I18nProvider, null, h(ScenariosPage, {
    project: "alpha", pinned: true, fromWebhook: true,
  })));
  assert.match(html, /用此假设创建测试|Use this hypothesis/);
  assert.match(html, /合成事件|synthetic events/);
  assert.doesNotMatch(html, /运行原始策略|Run without deduplication/);
});

test("a failed reference run includes observed counts, scope and unverified behavior", () => {
  const html = renderToStaticMarkup(h(I18nProvider, null, h(RunEvidence, { report, runs: [report] })));
  assert.match(html, /未通过|Failed/);
  assert.match(html, /捕获邮件|Emails captured/);
  assert.match(html, /未运行你的应用|Your application was not tested/);
  assert.match(html, /崩溃恢复|Crash recovery/);
  assert.match(html, /导出报告|Export report/);
});

test("correct totals cannot conceal emails assigned to the wrong event", () => {
  const counts = { callbackAttempts: 2, completedJobs: 2, capturedEmails: 2 };
  const misdirected = {
    ...report,
    checks: [{
      name: "control", expected: counts, actual: counts, passed: false, events: [],
      ownership: [
        ...report.checks[0].ownership,
        { afterAttempt: 2, id: "E18", completed: true, emails: 0 },
      ],
    }],
  };
  const summary = renderToStaticMarkup(h(I18nProvider, null, h(RunEvidence, {
    report: misdirected, runs: [misdirected],
  })));
  assert.match(summary, /异常|Mismatch/);
  const timeline = renderToStaticMarkup(h(I18nProvider, null, h(ScenarioDrawer, {
    drawer: "timeline", spec: state.spec, report: misdirected,
  })));
  assert.match(timeline, /E17.*(邮件|Emails) 2/);
  assert.match(timeline, /E18.*(邮件|Emails) 0/);
});
