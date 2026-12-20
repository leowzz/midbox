import assert from "node:assert/strict";
import { after, test } from "node:test";
import { fileURLToPath } from "node:url";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { createServer } from "vite";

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
globalThis.document = { querySelector: () => null };

const { I18nProvider } = await server.ssrLoadModule("/src/i18n/index.tsx");
const { OverviewPage } = await server.ssrLoadModule("/src/app/OverviewPage.tsx");
const { bulkAvailability } = await server.ssrLoadModule("/src/app/useBulkActions.tsx");
const { allServices } = await server.ssrLoadModule("/src/app/overview/useOverviewControls.ts");
const { EngineDirectory } = await server.ssrLoadModule("/src/app/CatalogPage.tsx");
const { endpoint, serviceGroups, catalogGroups } = await server.ssrLoadModule("/src/app/overview/filters.ts");

const postgres = {
  type: "postgres", display_name: "PostgreSQL", category: "database",
  protocol: "Postgres wire", engine: "Native", default_port: 5432,
};
const redis = {
  type: "redis", display_name: "Redis", category: "cache", engine: "Embedded",
  protocol: "RESP", default_port: 6379, description: "KV storage",
};
const queue = { type: "broker", category: "queue", display_name: "Broker", default_port: 9092 };
const sample = (meta, state, port) => ({
  meta, state, port, project: "alpha", host: "127.0.0.1",
  metrics: { item_count: 42, ops_per_sec: 234, storage_bytes: 512 },
});
const services = [
  sample(queue, "stopped", 9093), sample(redis, "running", 6380), sample(postgres, "starting", 5433),
];
const catalog = { registered: [queue, redis], planned: [postgres] };
const t = (key) => key === "nav.groupDbCache" ? "数据库与缓存" : "消息与事件";
const directory = { t, serviceDescription: (_, fallback) => fallback ?? "" };
const types = (groups) => groups.flatMap((g) => g.services.map((s) => s.meta.type));
const props = {
  activeProject: "alpha", projects: [], services, serviceLoad: "ready",
  filter: allServices, pending: new Map(),
  overview: { active_project: "alpha", memory_mb: 18, ops_per_sec: 42, connections: 7 },
};

function renderOverview(changes = {}, revision = "v1") {
  const page = { ...props, ...changes };
  const availability = bulkAvailability(page.services, page.serviceLoad === "ready", revision, page.filter, page.pending.size);
  return renderToStaticMarkup(h(I18nProvider, null, h(OverviewPage, { ...page, ...availability })));
}

test("namespace actions lock while a subset is visible or a row action is pending and stop needs a revision", () => {
  const locks = (html) => ["启动", "停止"].map((action) => {
    const button = html.match(new RegExp('<button[^>]+title="' + action + ' alpha [^"]+"[^>]*>'))?.[0];
    assert.ok(button, action);
    return /\sdisabled(?:=|\s|>)/.test(button);
  });
  assert.deepEqual(locks(renderOverview({ filter: { query: "redis", status: "all" } })), [true, true]);
  assert.deepEqual(locks(renderOverview({ filter: { query: "", status: "running" } })), [true, true]);
  assert.deepEqual(locks(renderOverview({ pending: new Map([["redis", "stop"]]) })), [true, true]);
  assert.deepEqual(locks(renderOverview({ serviceLoad: "failed" })), [true, true]);
  assert.deepEqual(locks(renderOverview({}, "")), [false, true]);
  assert.deepEqual(locks(renderOverview()), [false, false]);
});

test("service search combines namespace endpoints, translated groups and state without mutating source order", () => {
  assert.deepEqual(types(serviceGroups(services, "all", "", t)), ["postgres", "redis", "broker"]);
  assert.deepEqual(types(serviceGroups(services, "running", " 缓存  RED  127.0.0.1:6380 ", t)), ["redis"]);
  assert.deepEqual(types(serviceGroups(services, "starting", ":5433", t)), ["postgres"]);
  assert.deepEqual(types(serviceGroups(services, "all", "消息", t)), ["broker"]);
  assert.deepEqual(types(serviceGroups(services, "stopped", "6380", t)), []);
  assert.deepEqual(types(serviceGroups(services, "all", "6379", t)), []);
  assert.equal(services[0].meta.type, "broker");
  assert.equal(endpoint({ host: "::1", port: 9000 }), "[::1]:9000");
  assert.equal(endpoint({ host: "[::1]", port: 9000 }), "[::1]:9000");
});

test("overview exposes endpoints, startup control, scoped status, and recovery in both languages", () => {
  const err = { ...sample(queue, "error", 9093), last_error: "port already in use" };
  const markup = renderOverview({ services: [...services.slice(1), err], onStartupControl() {} });
  assert.match(markup, /常驻部署检查/);
  assert.match(markup, /127\.0\.0\.1:6380/);
  assert.match(markup, /512 B/);
  assert.match(markup, /role="progressbar"/);
  assert.match(markup, /终止/);
  assert.match(markup, /port already in use/);
  assert.match(markup, /修改端口/);
  assert.doesNotMatch(markup, /回归场景/);
  globalThis.localStorage = { getItem: () => "en" };
  try {
    const english = renderOverview();
    assert.match(english, /Deployment checks/);
    assert.match(english, /Configure Redis/);
    assert.match(english, /Stop Redis/);
    assert.match(english, /Start Broker/);
    assert.doesNotMatch(english, /[\u4e00-\u9fff]/);
  } finally {
    delete globalThis.localStorage;
  }
});

test("no fabricated live numbers during loading, error, or an overview race between namespaces", () => {
  const waiting = renderOverview({ serviceLoad: "loading", services: [], overview: null });
  assert.match(waiting, /正在读取服务/);
  assert.doesNotMatch(waiting, /0 MB|0 ops\/s|暂无服务/);
  const empty = renderOverview({ services: [] });
  assert.match(empty, /当前命名空间暂无服务/);
  const raced = renderOverview({ overview: { ...props.overview, active_project: "different" } });
  assert.doesNotMatch(raced, /18\.0 MB|42 ops\/s/);
  const stale = renderOverview({ serviceLoad: "failed" });
  assert.match(stale, /上次读取的状态/);
  assert.match(stale, /重试/);
  assert.doesNotMatch(stale, /18\.0 MB|42 ops\/s/);
  for (const label of ["停止 Redis", "启动 Broker", "配置 Redis", "重启 Redis"]) {
    const button = stale.match(new RegExp('<button[^>]+aria-label="' + label + '"[^>]*>'))?.[0];
    assert.match(button, /\sdisabled(?:=|\s|>)/, label);
  }
});

test("catalog searches descriptions and default ports, with no workbench action on planned engines", () => {
  assert.deepEqual(types(catalogGroups(catalog, "all", "KV RESP", directory)), ["redis"]);
  assert.deepEqual(types(catalogGroups(catalog, "registered", "5432", directory)), []);
  assert.deepEqual(types(catalogGroups(catalog, "planned", "数据库 5432", directory)), ["postgres"]);
  const html = renderToStaticMarkup(h(I18nProvider, null, h(EngineDirectory, { catalog })));
  assert.match(html, /打开 Redis 工作台/);
  assert.match(html, /PostgreSQL/);
  assert.match(html, /规划中/);
  assert.doesNotMatch(html, /打开 PostgreSQL 工作台/);
});
