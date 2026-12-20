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
const { Sidebar } = await server.ssrLoadModule("/src/app/Sidebar.tsx");
const { MobileNav } = await server.ssrLoadModule("/src/app/MobileNav.tsx");
const { filterCommands } = await server.ssrLoadModule("/src/app/CommandPalette.tsx");
const { bulkCommands, bulkAvailability } = await server.ssrLoadModule("/src/app/useBulkActions.tsx");
const { api } = await server.ssrLoadModule("/src/api/client.ts");
const { parseRouteFromLocation, formatRouteUrl } = await server.ssrLoadModule("/src/app/useConsoleRoute.ts");
const render = (Component, props) => renderToStaticMarkup(h(I18nProvider, null, h(Component, props)));

test("expanded, rail and mobile navigation select the active service", () => {
  const props = {
    activeProject: "alpha", projects: [{ name: "alpha", running_count: 0 }], activeView: "webhook",
    services: [{ meta: { type: "webhook", category: "other", display_name: "Webhook Catcher" }, state: "stopped", port: 9789 }],
  };
  for (const html of [render(Sidebar, props), render(Sidebar, { ...props, collapsed: true }), render(MobileNav, props)]) {
    assert.match(html, /Webhook/);
    assert.equal((html.match(/aria-current="page"/g) ?? []).length, 1);
  }
});

test("Ctrl+K accepts Chinese bulk phrases and reflects the same locks as the toolbar", () => {
  const services = [{ state: "running" }, { state: "error" }];
  const all = { query: "", status: "all" };
  function locks(filter, pending = 0, revision = "v1", ready = true) {
    const { canStartAll, canStopAll } = bulkAvailability(services, ready, revision, filter, pending);
    const items = bulkCommands((key) => key, "alpha", canStartAll, canStopAll, () => {});
    const start = filterCommands(items, "全部启动");
    const stop = filterCommands(items, "全部停止");
    assert.deepEqual(start.map((it) => it.id), ["a-start-all"]);
    assert.deepEqual(stop.map((it) => it.id), ["a-stop-all"]);
    return [start[0].disabled, stop[0].disabled];
  }
  assert.deepEqual(locks({ ...all, status: "running" }), [true, true]);
  assert.deepEqual(locks({ ...all, query: "redis" }), [true, true]);
  assert.deepEqual(locks(all, 1), [true, true]);
  assert.deepEqual(locks(all, 0, "v1", false), [true, true]);
  assert.deepEqual(locks(all, 0, ""), [false, true]);
  assert.deepEqual(locks(all), [false, false]);
});

test("examples are contextual search results and service lookup can use a port", () => {
  const engine = { label: "Redis", hint: "Running · :6380" };
  const example = { label: "Webhook · Notification retry", hint: "Example", searchOnly: true, keywords: "合成 重试" };
  const items = [engine, example];
  assert.deepEqual(filterCommands(items, "  "), [engine]);
  assert.deepEqual(filterCommands(items, "rED :6380"), [engine]);
  assert.deepEqual(filterCommands(items, "重试 webhook"), [example]);
  assert.deepEqual(filterCommands(items, "retry kafka"), []);
});

test("service and dashboard routes round-trip with query tabs", () => {
  for (const [pathname, search, expected] of [
    ["/", "", "/"],
    ["/overview", "", "/"],
    ["/catalog", "", "/catalog"],
    ["/dashboard", "?tab=metrics", "/dashboard?tab=metrics"],
    ["/services/redis", "?tab=keys", "/services/redis?tab=keys"],
  ]) {
    globalThis.window = { location: { pathname, search } };
    assert.equal(formatRouteUrl(parseRouteFromLocation()), expected);
  }
});

test("the stop request carries the exact reviewed snapshot for the chosen namespace", async (t) => {
  const mock = t.mock.method(globalThis, "fetch", async () => new Response("{}"));
  await api.bulkServiceAction("space two", "stop-all", false, "revision-a");
  const [url, init] = mock.mock.calls[0].arguments;
  assert.equal(url, "/api/services/stop-all?project=space%20two");
  assert.equal(init.headers["Midbox-Stop-Revision"], "revision-a");
  assert.equal(init.method, "POST");
});
