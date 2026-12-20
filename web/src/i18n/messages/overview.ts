import type { LocaleMessages } from "../index";

const zh = {
  checks: "常驻部署检查",
  loading: "正在读取服务…",
  failed: "服务状态读取失败",
  stale: "以下为上次读取的状态，刷新成功后可操作。",
  empty: "当前命名空间暂无服务",
  search: "搜索服务、分组、地址或端口",
  states: "筛选服务状态",
  noResults: "没有匹配的服务",
  reset: "清除筛选",
  filterNote: "清除筛选后才能批量启停。",
  address: "连接地址",
  loadCatalog: "正在读取引擎目录…",
  failedCatalog: "引擎目录读取失败",
  emptyCatalog: "目录中暂无引擎",
  searchCatalog: "搜索引擎、用途、协议或默认端口",
  availability: "筛选可用性",
  noEngines: "没有匹配的引擎",
  retry: "重试",
  defaultPort: "默认端口",
  clearSearch: "清空搜索",
};

const en: Record<keyof typeof zh, string> = {
  checks: "Deployment checks",
  loading: "Loading services…",
  failed: "Could not load service status",
  stale: "Showing the last known state. Actions will resume after a successful refresh.",
  empty: "No services in this namespace",
  search: "Search services, groups, addresses or ports",
  states: "Filter by service status",
  noResults: "No matching services",
  reset: "Clear filters",
  filterNote: "Clear filters to use bulk actions.",
  address: "Endpoint",
  loadCatalog: "Loading engine catalog…",
  failedCatalog: "Could not load the engine catalog",
  emptyCatalog: "No engines in the catalog",
  searchCatalog: "Search engines, features, protocols or default ports",
  availability: "Filter by availability",
  noEngines: "No matching engines",
  retry: "Retry",
  defaultPort: "Default port",
  clearSearch: "Clear search",
};

export const overviewMessages = { zh, en } satisfies LocaleMessages<keyof typeof zh>;
