import type { LocaleMessages } from "@/i18n";

const zh = {
  // Tabs
  "tab.console": "开发控制台",
  "tab.indices": "索引",

  // Presets
  "preset.matchAll": "全量匹配",
  "preset.boolRange": "条件 + 范围",
  "preset.termsAgg": "分桶聚合",
  "preset.bulkIndex": "批量写入",
  "preset.clusterHealth": "集群健康",

  // Toasts
  "toast.indexDeleted": "已删除索引 {name}",
  "toast.docDeleted": "已删除文档 {target}",
  "toast.indexCreated": "已创建索引 {name}",
  "toast.docIndexed": "已写入文档 {target}（{result}）",
  "toast.demoSeeded": "已向 {indices} 填充 {count} 篇示例文档",
  "toast.snapshotCompacted": "快照已压缩（{size}）",

  // Scope & Aria
  "aria.indexScope": "目标索引范围",
  "aria.httpMethod": "HTTP 方法",
  "aria.reqPath": "请求路径",
  "scope.allIndices": "全部索引 (*)",
  "scope.allIndicesShort": "全部索引",

  // Buttons
  "btn.indexDoc": "写入文档",
  "btn.newIndex": "新建索引",
  "btn.query": "查询",
  "btn.seedDemoIndex": "填充示例索引",
  "btn.runQuery": "执行查询",
  "btn.search": "搜索",
  "btn.deleteIndex": "删除索引",
  "btn.addDoc": "新增文档",
  "btn.creating": "创建中...",
  "btn.indexing": "写入中...",

  // Dev Console
  "console.pathPlaceholder": "/_search 或 /products/_search",
  "console.emptyTitle": "准备执行 Elasticsearch Query DSL",
  "console.emptyDesc": "可点击上方预设模板、编辑 JSON 请求体，或按 ⌘↵ 执行任意 REST 请求。",
  "console.noHits": "未命中任何文档。",
  "console.hitsBadge": "{count} 条命中 · {ms} ms",
  "meta.took": "耗时 {ms} ms",
  "meta.hits": "{count} 条命中",
  "view.table": "表格",
  "view.raw": "原始响应",
  "label.rawResponse": "原始响应",
  "label.jsonNoHits": "JSON（响应中无表格命中记录）",
  "label.mappingJson": "Mapping JSON",
  "label.indexSettings": "索引设置",

  // Quick Search Dock
  "dock.title": "快速全文搜索 · {scope}",
  "dock.summary": "「{query}」→ {count} 条命中（{ms} ms）",
  "dock.placeholder": "全文检索（支持中英文，如 wireless、搜索引擎、NVMe）...",
  "dock.hint": "在下方输入任意中英文关键词，立即体验带高亮的 BM25 全文检索。",
  "dock.noMatch": "未找到与「{query}」匹配的文档（{ms} ms）。",
  "dock.score": "评分 {score}",

  // Indices Table
  "col.index": "索引",
  "col.health": "健康状态",
  "col.docs": "文档数",
  "col.size": "大小",
  "col.fields": "字段数",
  "col.fieldPath": "字段路径",
  "col.type": "类型",
  "badge.alias": "别名:{name}",
  "idx.deleteAria": "删除索引 {name}",
  "idx.filterPlaceholder": "过滤索引或别名...",
  "idx.summary": "{indices} 个索引 · {docs} 篇文档",
  "idx.refresh": "刷新索引列表",
  "idx.empty": "暂无索引。点击「新建索引」或「填充示例数据」以创建示例商品与日志索引。",

  // Runtime & Quick Start
  "metric.documents": "文档数",
  "metric.indices": "索引数",
  "metric.walSnapshot": "WAL / 快照",
  "maint.title": "快速上手与维护",
  "maint.desc": "填充中英双语电商商品与应用日志示例数据，或将 WAL 原子压缩为快照。",
  "maint.compactSnapshot": "压缩快照",
  "quickstart.title": "客户端快速上手",
  "runtime.property": "运行时属性",

  // Drawers & Modals
  "drawer.detailTitle": "索引检查器",
  "drawer.detailSubtitle": "{docs} 篇文档 · {size} · UUID {uuid}",
  "drawer.loadingDetail": "正在加载索引详情...",
  "drawer.tabDocs": "示例文档",
  "drawer.tabMapping": "Mapping",
  "drawer.tabSettings": "索引设置",
  "drawer.noDocsTitle": "该索引暂无文档",
  "drawer.noDocsDesc": "可点击新增写入 JSON 文档，或在开发控制台中执行 _bulk 批量导入。",
  "drawer.createIndexTitle": "创建索引",
  "drawer.indexNameLabel": "索引名称（小写）",
  "drawer.mappingLabel": "Mapping JSON（可选）",
  "drawer.indexDocTitle": "写入文档",
  "drawer.targetIndexLabel": "目标索引",
  "drawer.docIdLabel": "文档 ID（留空则自动生成）",
  "drawer.docBodyLabel": "JSON 文档内容",
  "modal.deleteIndexPrefix": "确定永久删除索引 ",
  "modal.deleteIndexSuffix": " 及其中的所有文档吗？此操作无法撤销。",
} as const;

type Key = keyof typeof zh;

const en: Record<Key, string> = {
  // Tabs
  "tab.console": "Dev Console",
  "tab.indices": "Indices",

  // Presets
  "preset.matchAll": "Match All",
  "preset.boolRange": "Bool + Range",
  "preset.termsAgg": "Terms Agg",
  "preset.bulkIndex": "Bulk Index",
  "preset.clusterHealth": "Cluster Health",

  // Toasts
  "toast.indexDeleted": "Deleted index {name}",
  "toast.docDeleted": "Deleted {target}",
  "toast.indexCreated": "Created index {name}",
  "toast.docIndexed": "Indexed {target} ({result})",
  "toast.demoSeeded": "Seeded {count} docs across {indices}",
  "toast.snapshotCompacted": "Snapshot compacted ({size})",

  // Scope & Aria
  "aria.indexScope": "Target Index Scope",
  "aria.httpMethod": "HTTP Method",
  "aria.reqPath": "Request Path",
  "scope.allIndices": "All Indices (*)",
  "scope.allIndicesShort": "All Indices",

  // Buttons
  "btn.indexDoc": "Index Doc",
  "btn.newIndex": "New Index",
  "btn.query": "Query",
  "btn.seedDemoIndex": "Seed Demo Index",
  "btn.runQuery": "Run Query",
  "btn.search": "Search",
  "btn.deleteIndex": "Delete Index",
  "btn.addDoc": "Add Doc",
  "btn.creating": "Creating...",
  "btn.indexing": "Indexing...",

  // Dev Console
  "console.pathPlaceholder": "/_search or /products/_search",
  "console.emptyTitle": "Ready for Elasticsearch Query DSL",
  "console.emptyDesc":
    "Pick a preset chip above, edit the JSON body, or press ⌘↵ to run any REST request.",
  "console.noHits": "No hits returned.",
  "console.hitsBadge": "{count} hits · {ms}ms",
  "meta.took": "took {ms} ms",
  "meta.hits": "{count} hits",
  "view.table": "Table",
  "view.raw": "Raw",
  "label.rawResponse": "RAW RESPONSE",
  "label.jsonNoHits": "JSON (No tabular hits in response)",
  "label.mappingJson": "MAPPING JSON",
  "label.indexSettings": "INDEX SETTINGS",

  // Quick Search Dock
  "dock.title": "Quick Search · {scope}",
  "dock.summary": '"{query}" → {count} hits ({ms} ms)',
  "dock.placeholder": "Full-text search (English or 中文, e.g. wireless, 搜索引擎, NVMe)...",
  "dock.hint":
    "Enter any English or Chinese full-text query below for instant BM25 search with highlights.",
  "dock.noMatch": 'No documents matched "{query}" ({ms} ms).',
  "dock.score": "score {score}",

  // Indices Table
  "col.index": "Index",
  "col.health": "Health",
  "col.docs": "Docs",
  "col.size": "Size",
  "col.fields": "Fields",
  "col.fieldPath": "Field Path",
  "col.type": "Type",
  "badge.alias": "alias:{name}",
  "idx.deleteAria": "Delete {name}",
  "idx.filterPlaceholder": "Filter indices or aliases...",
  "idx.summary": "{indices} indices · {docs} docs",
  "idx.refresh": "Refresh indices",
  "idx.empty": "No indices yet. Click New Index or Seed Demo to create sample products and logs.",

  // Runtime & Quick Start
  "metric.documents": "Documents",
  "metric.indices": "Indices",
  "metric.walSnapshot": "WAL / Snapshot",
  "maint.title": "Quick Start & Maintenance",
  "maint.desc":
    "Seed realistic bilingual e-commerce products & application logs, or compact the WAL into an atomic snapshot.",
  "maint.compactSnapshot": "Compact Snapshot",
  "quickstart.title": "Client Quick Start",
  "runtime.property": "Runtime Property",

  // Drawers & Modals
  "drawer.detailTitle": "Index Inspector",
  "drawer.detailSubtitle": "{docs} docs · {size} · uuid {uuid}",
  "drawer.loadingDetail": "Loading index details...",
  "drawer.tabDocs": "Sample Docs",
  "drawer.tabMapping": "Mapping",
  "drawer.tabSettings": "Settings",
  "drawer.noDocsTitle": "Index has no documents",
  "drawer.noDocsDesc": "Index a JSON document or run a _bulk request in Dev Console.",
  "drawer.createIndexTitle": "Create Index",
  "drawer.indexNameLabel": "Index Name (lowercase)",
  "drawer.mappingLabel": "Mapping JSON (optional)",
  "drawer.indexDocTitle": "Index Document",
  "drawer.targetIndexLabel": "Target Index",
  "drawer.docIdLabel": "Document ID (leave empty to auto-generate)",
  "drawer.docBodyLabel": "JSON Document Body",
  "modal.deleteIndexPrefix": "Permanently delete index ",
  "modal.deleteIndexSuffix": " and all of its documents? This action cannot be undone.",
};

export const esMessages: LocaleMessages<Key> = { zh, en };
