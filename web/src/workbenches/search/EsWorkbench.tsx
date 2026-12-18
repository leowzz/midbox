import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Database,
  FilePlus2,
  FolderPlus,
  RefreshCw,
  Search,
  Sparkles,
  Trash2,
} from "lucide-react";
import { api, formatBytes } from "@/api/client";
import {
  Button,
  EmptyState,
  IconButton,
  Modal,
  SegmentedTabs,
  SlideDrawer,
} from "@/components/ui";
import {
  JsonCodeBlock,
  KeyValueTable,
  QueryStudio,
  ResourceTable,
  StructuredTable,
  WorkbenchShell,
  type TableColumn,
} from "@/components/workbench";
import { useI18n, useScopedT } from "@/i18n";
import { esMessages } from "@/i18n/workbenches/es";
import type { WorkbenchProps } from "@/workbenches/registry";

// Local ES Workbench types (kept strictly within web/src/workbenches/search/)

interface EsIndexSummary {
  name: string;
  uuid: string;
  health: string;
  status: string;
  docs_count: number;
  size_bytes: number;
  fields_count: number;
  aliases?: string[];
  created_at: string;
}

interface EsIndicesResult {
  total: number;
  indices: EsIndexSummary[];
}

interface EsSampleDoc {
  _index: string;
  _id: string;
  _version: number;
  _source: Record<string, unknown>;
}

interface EsIndexDetail {
  name: string;
  uuid: string;
  health: string;
  docs_count: number;
  size_bytes: number;
  aliases?: string[];
  mappings: Record<string, unknown>;
  fields: Record<string, string>;
  settings: Record<string, unknown>;
  sample_docs: EsSampleDoc[];
}

interface EsSearchHit {
  _index: string;
  _id: string;
  _score: number | null;
  _source?: Record<string, unknown>;
  highlight?: Record<string, string[]>;
}

interface EsSearchResponse {
  took: number;
  timed_out: boolean;
  hits?: {
    total?: { value: number; relation: string } | number;
    max_score?: number | null;
    hits: EsSearchHit[];
  };
  aggregations?: Record<string, unknown>;
}

interface EsRequestResult {
  status: number;
  headers: Record<string, string>;
  body: string;
  body_json?: unknown;
  elapsed_ms: number;
}

interface EsSeedResult {
  status: string;
  indices: string[];
  docs_seeded: number;
  total_docs: number;
}

interface EsCompactResult {
  status: string;
  storage_bytes: number;
}

type HttpMethod = "GET" | "POST" | "PUT" | "DELETE";
type ConsoleResultTab = "table" | "json" | "raw";
type DrawerDetailTab = "docs" | "mapping" | "settings";
type SnippetLang = "curl" | "go" | "python" | "js";

type PresetLabelKey =
  | "preset.matchAll"
  | "preset.boolRange"
  | "preset.termsAgg"
  | "preset.bulkIndex"
  | "preset.clusterHealth";

interface QueryPreset {
  id: string;
  labelKey: PresetLabelKey;
  method: HttpMethod;
  path: string;
  body: string;
}

const QUERY_PRESETS: QueryPreset[] = [
  {
    id: "match_all",
    labelKey: "preset.matchAll",
    method: "POST",
    path: "/_search",
    body: JSON.stringify(
      {
        query: { match_all: {} },
        size: 20,
      },
      null,
      2,
    ),
  },
  {
    id: "bool_range",
    labelKey: "preset.boolRange",
    method: "POST",
    path: "/products/_search",
    body: JSON.stringify(
      {
        query: {
          bool: {
            filter: [
              { range: { price: { gte: 100, lte: 400 } } },
              { term: { in_stock: true } },
            ],
          },
        },
        sort: [{ price: "asc" }],
      },
      null,
      2,
    ),
  },
  {
    id: "terms_agg",
    labelKey: "preset.termsAgg",
    method: "POST",
    path: "/products/_search",
    body: JSON.stringify(
      {
        size: 0,
        aggs: {
          by_category: {
            terms: { field: "category", size: 10 },
            aggs: {
              avg_price: { avg: { field: "price" } },
            },
          },
          price_stats: { stats: { field: "price" } },
        },
      },
      null,
      2,
    ),
  },
  {
    id: "bulk_index",
    labelKey: "preset.bulkIndex",
    method: "POST",
    path: "/_bulk",
    body: [
      '{"index":{"_index":"demo","_id":"1"}}',
      '{"title":"Embedded Search Engine","category":"infra","price":0,"tags":["go","bm25"]}',
      '{"index":{"_index":"demo","_id":"2"}}',
      '{"title":"高性能中文全文检索","category":"search","price":99,"tags":["cjk","inverted-index"]}',
      "",
    ].join("\n"),
  },
  {
    id: "cluster_health",
    labelKey: "preset.clusterHealth",
    method: "GET",
    path: "/_cluster/health",
    body: "",
  },
];

function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function flattenObject(
  obj: Record<string, unknown>,
  prefix = "",
  out: Record<string, string> = {},
): Record<string, string> {
  for (const [k, v] of Object.entries(obj)) {
    const key = prefix ? `${prefix}.${k}` : k;
    if (v === null || v === undefined) {
      out[key] = "-";
    } else if (Array.isArray(v)) {
      out[key] = v
        .map((item) => (typeof item === "object" && item !== null ? JSON.stringify(item) : String(item)))
        .join(", ");
    } else if (typeof v === "object") {
      flattenObject(v as Record<string, unknown>, key, out);
    } else {
      out[key] = String(v);
    }
  }
  return out;
}

function extractHitsMeta(bodyJson: unknown): { took?: number; total?: number; hits: EsSearchHit[] } {
  if (!bodyJson || typeof bodyJson !== "object" || Array.isArray(bodyJson)) {
    return { hits: [] };
  }
  const obj = bodyJson as Record<string, unknown>;
  const took = typeof obj.took === "number" ? obj.took : undefined;
  const hitsObj = obj.hits as Record<string, unknown> | undefined;
  if (!hitsObj || !Array.isArray(hitsObj.hits)) {
    return { took, hits: [] };
  }
  let total: number | undefined;
  if (typeof hitsObj.total === "number") {
    total = hitsObj.total;
  } else if (hitsObj.total && typeof hitsObj.total === "object") {
    const tv = (hitsObj.total as Record<string, unknown>).value;
    if (typeof tv === "number") total = tv;
  }
  return {
    took,
    total,
    hits: hitsObj.hits as EsSearchHit[],
  };
}

function stripHighlightTags(snippet: string): Array<{ text: string; mark: boolean }> {
  const parts: Array<{ text: string; mark: boolean }> = [];
  const regex = /<em>(.*?)<\/em>/g;
  let lastIdx = 0;
  let match = regex.exec(snippet);
  while (match !== null) {
    if (match.index > lastIdx) {
      parts.push({ text: snippet.slice(lastIdx, match.index), mark: false });
    }
    parts.push({ text: match[1], mark: true });
    lastIdx = match.index + match[0].length;
    match = regex.exec(snippet);
  }
  if (lastIdx < snippet.length) {
    parts.push({ text: snippet.slice(lastIdx), mark: false });
  }
  return parts;
}

export default function EsWorkbench({
  project,
  service,
  initialTab,
  onTabNavigate,
  onCopy,
  onToast,
  onRefresh,
  onConfigure,
  onServiceAction,
}: WorkbenchProps) {
  const { t } = useI18n();
  const wt = useScopedT(esMessages);
  const resolveTab = (t?: string): "console" | "indices" | "runtime" => {
    if (t === "indices") return "indices";
    if (t === "runtime" || t === "quickstart") return "runtime";
    return "console";
  };
  const [activeTab, setActiveTab] = useState<"console" | "indices" | "runtime">(() =>
    resolveTab(initialTab),
  );

  useEffect(() => {
    setActiveTab(resolveTab(initialTab));
  }, [initialTab]);
  const [indices, setIndices] = useState<EsIndexSummary[]>([]);
  const [selectedIndexScope, setSelectedIndexScope] = useState<string>("");
  const [indexFilter, setIndexFilter] = useState("");

  // Dev Console state
  const [method, setMethod] = useState<HttpMethod>("POST");
  const [reqPath, setReqPath] = useState("/_search");
  const [reqBody, setReqBody] = useState(QUERY_PRESETS[0].body);
  const [consoleRunning, setConsoleRunning] = useState(false);
  const [consoleResult, setConsoleResult] = useState<EsRequestResult | null>(null);
  const [resultTab, setResultTab] = useState<ConsoleResultTab>("table");

  // Index Detail SlideDrawer state
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [indexDetail, setIndexDetail] = useState<EsIndexDetail | null>(null);
  const [detailTab, setDetailTab] = useState<DrawerDetailTab>("docs");
  const detailReqIdRef = useRef(0);

  // Delete Index confirmation modal state
  const [deleteConfirmIndex, setDeleteConfirmIndex] = useState<string | null>(null);
  const [deletingIndex, setDeletingIndex] = useState(false);

  // New Index SlideDrawer state
  const [newIndexOpen, setNewIndexOpen] = useState(false);
  const [newIndexName, setNewIndexName] = useState("");
  const [newIndexMapping, setNewIndexMapping] = useState("");
  const [creatingIndex, setCreatingIndex] = useState(false);

  // Index Document SlideDrawer state
  const [indexDocOpen, setIndexDocOpen] = useState(false);
  const [docTargetIndex, setDocTargetIndex] = useState("");
  const [docIdInput, setDocIdInput] = useState("");
  const [docBodyInput, setDocBodyInput] = useState(
    JSON.stringify(
      {
        title: "Sample Document",
        category: "general",
        price: 49.9,
        created_at: new Date().toISOString(),
      },
      null,
      2,
    ),
  );
  const [indexingDoc, setIndexingDoc] = useState(false);

  // Quick Start snippet language
  const [snippetLang, setSnippetLang] = useState<SnippetLang>("curl");

  // Collapsible Bottom Dock (⌘J) Quick Full-Text Search
  const [dockOpen, setDockOpen] = useState(false);
  const [quickQuery, setQuickQuery] = useState("");
  const [quickSearching, setQuickSearching] = useState(false);
  const [quickResult, setQuickResult] = useState<EsSearchResponse | null>(null);
  const [quickLastQuery, setQuickLastQuery] = useState("");

  const running = service.state === "running";
  const endpoint = `http://${service.host}:${service.port}`;

  const inspect = useCallback(
    <T,>(action: string, params: Record<string, unknown> = {}) =>
      api.inspectService<T>(project, "es", action, params),
    [project],
  );

  const loadIndices = useCallback(async () => {
    if (!running) return;
    try {
      const res = await inspect<EsIndicesResult>("indices");
      setIndices(res.indices || []);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  }, [inspect, onToast, running]);

  useEffect(() => {
    if (running) {
      void loadIndices();
    } else {
      setIndices([]);
      setConsoleResult(null);
      setQuickResult(null);
    }
  }, [project, running, loadIndices]);

  const executeConsoleRequest = useCallback(
    async (override?: { method: HttpMethod; path: string; body: string }) => {
      if (!running) return;
      const m = override?.method ?? method;
      const p = (override?.path ?? reqPath).trim() || "/";
      const b = override?.body ?? reqBody;
      setConsoleRunning(true);
      try {
        const res = await inspect<EsRequestResult>("request", {
          method: m,
          path: p,
          body: b,
        });
        setConsoleResult(res);
        // Auto-select Table when hits or array results exist, otherwise JSON.
        const hitsInfo = extractHitsMeta(res.body_json);
        if (hitsInfo.hits.length > 0 || Array.isArray(res.body_json)) {
          setResultTab("table");
        } else if (res.body_json !== undefined) {
          setResultTab("json");
        } else {
          setResultTab("raw");
        }
        if (m !== "GET") {
          void loadIndices();
          void onRefresh();
        }
      } catch (err) {
        onToast(err instanceof Error ? err.message : String(err), true);
      } finally {
        setConsoleRunning(false);
      }
    },
    [running, method, reqPath, reqBody, inspect, loadIndices, onRefresh, onToast],
  );

  const applyPreset = (preset: QueryPreset) => {
    const resolvedPath =
      preset.id === "match_all" && selectedIndexScope
        ? `/${selectedIndexScope}/_search`
        : preset.path;
    setMethod(preset.method);
    setReqPath(resolvedPath);
    setReqBody(preset.body);
    void executeConsoleRequest({
      method: preset.method,
      path: resolvedPath,
      body: preset.body,
    });
  };

  const openIndexDetail = useCallback(
    async (indexName: string) => {
      const reqId = ++detailReqIdRef.current;
      setDetailOpen(true);
      setDetailLoading(true);
      setDetailTab("docs");
      try {
        const res = await inspect<EsIndexDetail>("index_detail", {
          index: indexName,
          limit: 30,
        });
        if (reqId !== detailReqIdRef.current) return;
        setIndexDetail(res);
      } catch (err) {
        if (reqId !== detailReqIdRef.current) return;
        onToast(err instanceof Error ? err.message : String(err), true);
        setDetailOpen(false);
      } finally {
        if (reqId === detailReqIdRef.current) {
          setDetailLoading(false);
        }
      }
    },
    [inspect, onToast],
  );

  const confirmDeleteIndex = useCallback(async () => {
    if (!deleteConfirmIndex) return;
    const name = deleteConfirmIndex;
    setDeletingIndex(true);
    try {
      await inspect("delete_index", { index: name });
      onToast(wt("toast.indexDeleted", { name }));
      setDeleteConfirmIndex(null);
      setIndexDetail((prev) => {
        if (prev?.name === name) {
          setDetailOpen(false);
          return null;
        }
        return prev;
      });
      setSelectedIndexScope((prev) => (prev === name ? "" : prev));
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setDeletingIndex(false);
    }
  }, [deleteConfirmIndex, inspect, loadIndices, onRefresh, onToast, wt]);

  const handleDeleteSampleDoc = async (indexName: string, docId: string) => {
    try {
      await inspect("delete_doc", { index: indexName, id: docId });
      onToast(wt("toast.docDeleted", { target: `${indexName}/${docId}` }));
      await openIndexDetail(indexName);
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCreateIndex = async (e: React.FormEvent) => {
    e.preventDefault();
    const name = newIndexName.trim().toLowerCase();
    if (!name) return;
    setCreatingIndex(true);
    try {
      let mappingsObj: Record<string, unknown> | undefined;
      if (newIndexMapping.trim()) {
        mappingsObj = JSON.parse(newIndexMapping) as Record<string, unknown>;
      }
      await inspect("create_index", {
        index: name,
        ...(mappingsObj ? { mappings: mappingsObj } : {}),
      });
      setNewIndexOpen(false);
      setNewIndexName("");
      setNewIndexMapping("");
      onToast(wt("toast.indexCreated", { name }));
      await loadIndices();
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setCreatingIndex(false);
    }
  };

  const handleIndexDoc = async (e: React.FormEvent) => {
    e.preventDefault();
    const idx = docTargetIndex.trim().toLowerCase();
    if (!idx) return;
    setIndexingDoc(true);
    try {
      // Validate JSON before sending
      JSON.parse(docBodyInput);
      const res = await inspect<{ _id: string; result: string }>("index_doc", {
        index: idx,
        id: docIdInput.trim(),
        doc: docBodyInput,
      });
      setIndexDocOpen(false);
      setDocIdInput("");
      onToast(wt("toast.docIndexed", { target: `${idx}/${res._id}`, result: res.result }));
      await loadIndices();
      await onRefresh();
      if (detailOpen && indexDetail?.name === idx) {
        await openIndexDetail(idx);
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setIndexingDoc(false);
    }
  };

  const handleSeedDemo = async () => {
    try {
      const res = await inspect<EsSeedResult>("seed_demo");
      onToast(wt("toast.demoSeeded", { count: res.docs_seeded, indices: res.indices.join(", ") }));
      await loadIndices();
      await onRefresh();
      if (activeTab === "console") {
        void executeConsoleRequest({
          method: "POST",
          path: "/products/_search",
          body: JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2),
        });
        setMethod("POST");
        setReqPath("/products/_search");
        setReqBody(JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2));
      }
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleCompactSnapshot = async () => {
    try {
      const res = await inspect<EsCompactResult>("compact");
      onToast(wt("toast.snapshotCompacted", { size: formatBytes(res.storage_bytes || 0) }));
      await onRefresh();
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    }
  };

  const handleQuickSearch = async (e: React.FormEvent) => {
    e.preventDefault();
    const q = quickQuery.trim();
    if (!q || !running) return;
    setDockOpen(true);
    setQuickSearching(true);
    setQuickLastQuery(q);
    try {
      const res = await inspect<EsSearchResponse>("search", {
        index: selectedIndexScope,
        query: {
          multi_match: {
            query: q,
            fuzziness: "AUTO",
          },
        },
        size: 12,
        highlight: {
          fields: { "*": {} },
        },
      });
      setQuickResult(res);
    } catch (err) {
      onToast(err instanceof Error ? err.message : String(err), true);
    } finally {
      setQuickSearching(false);
    }
  };

  // Filtered indices for ResourceTable
  const filteredIndices = useMemo(() => {
    const q = indexFilter.trim().toLowerCase();
    if (!q) return indices;
    return indices.filter(
      (idx) =>
        idx.name.toLowerCase().includes(q) ||
        (idx.aliases ?? []).some((a) => a.toLowerCase().includes(q)),
    );
  }, [indices, indexFilter]);

  // Console result flattened table data
  const hitsMeta = useMemo(
    () => extractHitsMeta(consoleResult?.body_json),
    [consoleResult?.body_json],
  );

  const flattenedHitRows = useMemo(() => {
    return hitsMeta.hits.map((hit) => {
      const flat = hit._source ? flattenObject(hit._source) : {};
      return {
        _index: hit._index,
        _id: hit._id,
        _score: hit._score,
        flat,
      };
    });
  }, [hitsMeta.hits]);

  const hitColumns = useMemo<TableColumn<(typeof flattenedHitRows)[number]>[]>(() => {
    if (flattenedHitRows.length === 0) return [];
    const fieldOrder: string[] = [];
    const seen = new Set<string>();
    for (const row of flattenedHitRows) {
      for (const k of Object.keys(row.flat)) {
        if (!seen.has(k)) {
          seen.add(k);
          fieldOrder.push(k);
        }
      }
    }
    const cols: TableColumn<(typeof flattenedHitRows)[number]>[] = [
      {
        key: "_index",
        header: "_index",
        render: (r) => <span className="text-muted">{r._index}</span>,
      },
      {
        key: "_id",
        header: "_id",
        render: (r) => <span className="font-semibold text-ink">{r._id}</span>,
      },
      {
        key: "_score",
        header: "_score",
        align: "right",
        width: "84px",
        render: (r) => (
          <span className="text-muted">{r._score !== null ? r._score.toFixed(3) : "-"}</span>
        ),
      },
    ];
    for (const f of fieldOrder.slice(0, 8)) {
      cols.push({
        key: f,
        header: f,
        render: (r) => (
          <span className="block max-w-[260px] truncate" title={r.flat[f] ?? ""}>
            {r.flat[f] ?? "-"}
          </span>
        ),
      });
    }
    return cols;
  }, [flattenedHitRows]);

  const arrayTableRows = useMemo(() => {
    if (!Array.isArray(consoleResult?.body_json)) return [];
    return consoleResult.body_json.filter(
      (item): item is Record<string, unknown> =>
        typeof item === "object" && item !== null && !Array.isArray(item),
    );
  }, [consoleResult?.body_json]);

  const arrayTableColumns = useMemo<TableColumn<Record<string, unknown>>[]>(() => {
    if (arrayTableRows.length === 0) return [];
    const keys = Object.keys(arrayTableRows[0]).slice(0, 10);
    return keys.map((k) => ({
      key: k,
      header: k,
      render: (row) => (
        <span className="block max-w-[220px] truncate">
          {row[k] === null || row[k] === undefined
            ? "-"
            : typeof row[k] === "object"
              ? JSON.stringify(row[k])
              : String(row[k])}
        </span>
      ),
    }));
  }, [arrayTableRows]);

  const indexColumns = useMemo<TableColumn<EsIndexSummary>[]>(
    () => [
      {
        key: "name",
        header: wt("col.index"),
        render: (row) => (
          <div className="flex items-center gap-2 min-w-0">
            <span className="font-semibold text-ink truncate">{row.name}</span>
            {(row.aliases ?? []).map((a) => (
              <span
                key={a}
                className="text-[10px] font-mono px-1.5 py-0.5 rounded-[5px] bg-subtle border border-line text-muted"
              >
                {wt("badge.alias", { name: a })}
              </span>
            ))}
          </div>
        ),
      },
      {
        key: "health",
        header: wt("col.health"),
        width: "96px",
        render: (row) => (
          <span className="inline-flex items-center gap-1.5 text-[11.5px] px-2 py-0.5 rounded-full bg-ok-soft text-ok capitalize">
            <span className="w-1.5 h-1.5 rounded-full bg-ok-dot" />
            {row.health}
          </span>
        ),
      },
      {
        key: "docs_count",
        header: wt("col.docs"),
        width: "110px",
        align: "right",
        render: (row) => row.docs_count.toLocaleString(),
      },
      {
        key: "size_bytes",
        header: wt("col.size"),
        width: "110px",
        align: "right",
        render: (row) => formatBytes(row.size_bytes),
      },
      {
        key: "fields_count",
        header: wt("col.fields"),
        width: "90px",
        align: "right",
        render: (row) => row.fields_count.toLocaleString(),
      },
      {
        key: "actions",
        header: "",
        width: "110px",
        align: "right",
        render: (row) => (
          <div
            className="inline-flex items-center gap-1"
            onClick={(e) => e.stopPropagation()}
          >
            <Button
              size="xs"
              variant="subtle"
              onClick={() => {
                setMethod("POST");
                setReqPath(`/${row.name}/_search`);
                const body = JSON.stringify({ query: { match_all: {} }, size: 20 }, null, 2);
                setReqBody(body);
                setActiveTab("console");
                void executeConsoleRequest({
                  method: "POST",
                  path: `/${row.name}/_search`,
                  body,
                });
              }}
            >
              {wt("btn.query")}
            </Button>
            <IconButton
              subtle
              title={wt("idx.deleteAria", { name: row.name })}
              aria-label={wt("idx.deleteAria", { name: row.name })}
              onClick={() => setDeleteConfirmIndex(row.name)}
            >
              <Trash2 className="w-3.5 h-3.5 text-err" />
            </IconButton>
          </div>
        ),
      },
    ],
    [executeConsoleRequest, wt],
  );

  const clientSnippets = useMemo<Record<SnippetLang, string>>(
    () => ({
      curl: `# Check cluster info
curl -s ${endpoint}/

# Index a document
curl -s -X PUT ${endpoint}/products/_doc/1 \\
  -H 'Content-Type: application/json' \\
  -d '{"title":"Mechanical Keyboard","price":169,"category":"peripherals"}'

# Full-text BM25 search with highlight & aggregation
curl -s -X POST ${endpoint}/products/_search \\
  -H 'Content-Type: application/json' \\
  -d '{
    "query": { "match": { "title": "keyboard" } },
    "highlight": { "fields": { "title": {} } },
    "aggs": { "avg_price": { "avg": { "field": "price" } } }
  }'`,
      go: `package main

import (
\t"bytes"
\t"fmt"
\t"io"
\t"net/http"
)

func main() {
\tquery := []byte(\`{"query":{"multi_match":{"query":"wireless","fields":["title^2","description"]}}}\`)
\tresp, err := http.Post("${endpoint}/products/_search", "application/json", bytes.NewReader(query))
\tif err != nil {
\t\tpanic(err)
\t}
\tdefer resp.Body.Close()
\tbody, _ := io.ReadAll(resp.Body)
\tfmt.Println(string(body))
}`,
      python: `from elasticsearch import Elasticsearch

es = Elasticsearch("${endpoint}")

# Index a document
es.index(index="products", id="demo-1", document={
    "title": "极简无线键盘 Pro",
    "category": "peripherals",
    "price": 199.0,
})

# Search with BM25 + terms aggregation
res = es.search(
    index="products",
    query={"match": {"title": "无线键盘"}},
    aggs={"by_cat": {"terms": {"field": "category"}}},
)
print(res["hits"]["total"], len(res["hits"]["hits"]))`,
      js: `import { Client } from "@elastic/elasticsearch";

const client = new Client({ node: "${endpoint}" });

await client.index({
  index: "products",
  id: "demo-1",
  document: { title: "Studio Monitor 4K", category: "displays", price: 549 },
});

const res = await client.search({
  index: "products",
  query: { bool: { filter: [{ range: { price: { gte: 100 } } }] } },
});
console.log(res.hits.hits);`,
    }),
    [endpoint],
  );

  const runtimeRows = useMemo(() => {
    const rows: Array<{ key: string; value: string }> = [
      { key: "protocol", value: service.meta.protocol },
      { key: "engine", value: service.meta.engine },
      { key: "endpoint", value: endpoint },
      { key: "data_dir", value: service.data_dir || "-" },
      { key: "uptime", value: formatDuration(service.metrics.uptime_seconds || 0) },
      { key: "error_count", value: String(service.metrics.error_count ?? 0) },
    ];
    for (const [k, v] of Object.entries(service.options ?? {})) {
      rows.push({ key: `option.${k}`, value: String(v) });
    }
    for (const [k, v] of Object.entries(service.metrics.extra ?? {})) {
      rows.push({
        key: `metric.${k}`,
        value: typeof v === "object" ? JSON.stringify(v) : String(v),
      });
    }
    return rows;
  }, [endpoint, service]);

  const consoleResultMeta = useMemo(() => {
    if (!consoleResult) return undefined;
    const parts: string[] = [`HTTP ${consoleResult.status}`];
    if (hitsMeta.took !== undefined) {
      parts.push(wt("meta.took", { ms: hitsMeta.took }));
    } else {
      parts.push(`${consoleResult.elapsed_ms.toFixed(1)} ms`);
    }
    if (hitsMeta.total !== undefined) {
      parts.push(wt("meta.hits", { count: hitsMeta.total.toLocaleString() }));
    }
    return parts.join(" · ");
  }, [consoleResult, hitsMeta, wt]);

  const renderConsoleResultBody = () => {
    if (!consoleResult) {
      return (
        <EmptyState
          icon={<Search className="w-4 h-4" />}
          title={wt("console.emptyTitle")}
          description={wt("console.emptyDesc")}
          action={
            indices.length === 0 ? (
              <Button onClick={() => void handleSeedDemo()}>
                <Sparkles className="w-3.5 h-3.5" />
                <span>{wt("btn.seedDemoIndex")}</span>
              </Button>
            ) : (
              <Button variant="primary" onClick={() => void executeConsoleRequest()}>
                <span>{wt("btn.runQuery")}</span>
              </Button>
            )
          }
        />
      );
    }

    if (resultTab === "raw") {
      return (
        <div className="flex flex-col gap-3">
          <div className="flex items-center gap-2 flex-wrap text-[11.5px] font-mono">
            <span
              className={`px-2 py-0.5 rounded-[5px] font-semibold ${
                consoleResult.status >= 400
                  ? "bg-err-soft text-err"
                  : "bg-ok-soft text-ok"
              }`}
            >
              HTTP {consoleResult.status}
            </span>
            {Object.entries(consoleResult.headers).map(([k, v]) => (
              <span
                key={k}
                className="px-2 py-0.5 rounded-[5px] bg-subtle border border-line text-muted"
              >
                {k}: {v}
              </span>
            ))}
          </div>
          <JsonCodeBlock value={consoleResult.body} label={wt("label.rawResponse")} onCopy={onCopy} />
        </div>
      );
    }

    if (resultTab === "json") {
      return (
        <JsonCodeBlock
          value={consoleResult.body_json ?? consoleResult.body}
          label={`HTTP ${consoleResult.status}`}
          onCopy={onCopy}
        />
      );
    }

    // Table view
    if (flattenedHitRows.length > 0) {
      return (
        <StructuredTable
          columns={hitColumns}
          rows={flattenedHitRows}
          rowKey={(r, i) => `${r._index}-${r._id}-${i}`}
          emptyText={wt("console.noHits")}
        />
      );
    }

    if (arrayTableRows.length > 0) {
      return (
        <StructuredTable
          columns={arrayTableColumns}
          rows={arrayTableRows}
          rowKey={(_, i) => String(i)}
        />
      );
    }

    return (
      <JsonCodeBlock
        value={consoleResult.body_json ?? consoleResult.body}
        label={wt("label.jsonNoHits")}
        onCopy={onCopy}
      />
    );
  };

  const quickHits = quickResult?.hits?.hits ?? [];
  const quickTotal =
    typeof quickResult?.hits?.total === "number"
      ? quickResult.hits.total
      : quickResult?.hits?.total?.value;

  const quickSearchForm = (compact: boolean) => (
    <form
      onSubmit={(e) => void handleQuickSearch(e)}
      className={`flex items-center gap-2 ${
        compact ? "w-full" : "px-3.5 py-2 border-t border-line bg-surface shrink-0"
      }`}
    >
      <span className="font-mono text-muted text-[11.5px] font-semibold shrink-0">
        search:{selectedIndexScope || "*"}&gt;
      </span>
      <input
        type="text"
        value={quickQuery}
        onChange={(e) => setQuickQuery(e.target.value)}
        placeholder={wt("dock.placeholder")}
        className="flex-1 min-w-0 border-0 bg-transparent outline-none font-mono text-[12px] text-ink placeholder:text-faint"
      />
      <Button
        type="submit"
        variant={compact ? "default" : "primary"}
        size="xs"
        disabled={quickSearching}
      >
        {quickSearching ? "..." : wt("btn.search")}
      </Button>
    </form>
  );

  return (
    <>
      <WorkbenchShell
        service={service}
        tabs={[
          { id: "console", label: wt("tab.console") },
          { id: "indices", label: wt("tab.indices"), badge: running ? indices.length : undefined },
          { id: "runtime", label: t("common.quickStartRuntime") },
        ]}
        activeTab={activeTab}
        onTabChange={(id) => {
          const next = id as "console" | "indices" | "runtime";
          setActiveTab(next);
          onTabNavigate?.(next);
        }}
        allowWhenStopped={activeTab === "runtime"}
        contextSlot={
          <select
            aria-label={wt("aria.indexScope")}
            value={selectedIndexScope}
            onChange={(e) => {
              const next = e.target.value;
              setSelectedIndexScope(next);
              setReqPath((prev) => {
                if (prev === "/_search" || /^\/[^/]+\/_search$/.test(prev)) {
                  return next ? `/${next}/_search` : "/_search";
                }
                return prev;
              });
            }}
            className="field-input font-mono h-7 !py-0 !px-2 text-[12px] shadow-xs max-w-[160px]"
          >
            <option value="">{wt("scope.allIndices")}</option>
            {indices.map((idx) => (
              <option key={idx.name} value={idx.name}>
                {idx.name} ({idx.docs_count})
              </option>
            ))}
          </select>
        }
        actions={
          <div className="flex items-center gap-1.5">
            <Button
              size="sm"
              disabled={!running}
              onClick={() => {
                setDocTargetIndex(selectedIndexScope || indices[0]?.name || "products");
                setIndexDocOpen(true);
              }}
            >
              <FilePlus2 className="w-3.5 h-3.5" />
              <span>{wt("btn.indexDoc")}</span>
            </Button>
            <Button
              size="sm"
              variant="primary"
              disabled={!running}
              onClick={() => setNewIndexOpen(true)}
            >
              <FolderPlus className="w-3.5 h-3.5" />
              <span>{wt("btn.newIndex")}</span>
            </Button>
          </div>
        }
        onCopy={onCopy}
        onConfigure={onConfigure}
        onServiceAction={onServiceAction}
        dock={{
          title: wt("dock.title", { scope: selectedIndexScope || wt("scope.allIndicesShort") }),
          summary:
            quickResult && quickLastQuery
              ? wt("dock.summary", {
                  query: quickLastQuery,
                  count: quickTotal ?? quickHits.length,
                  ms: quickResult.took,
                })
              : undefined,
          open: dockOpen,
          onToggle: () => setDockOpen((o) => !o),
          collapsedBar: quickSearchForm(true),
          children: (
            <>
              <div className="flex-1 overflow-y-auto px-3.5 py-2.5 flex flex-col gap-2 min-h-0">
                {!quickResult ? (
                  <div className="text-faint font-mono text-[12px]">{wt("dock.hint")}</div>
                ) : quickHits.length === 0 ? (
                  <div className="text-muted font-mono text-[12px]">
                    {wt("dock.noMatch", { query: quickLastQuery, ms: quickResult.took })}
                  </div>
                ) : (
                  quickHits.map((hit) => {
                    const hlSnippets = hit.highlight
                      ? Object.entries(hit.highlight).flatMap(([field, vals]) =>
                          vals.map((v) => ({ field, snippet: v })),
                        )
                      : [];
                    return (
                      <div
                        key={`${hit._index}-${hit._id}`}
                        className="bg-surface border border-line rounded-[8px] px-3 py-2 flex flex-col gap-1"
                      >
                        <div className="flex items-center justify-between gap-2 font-mono text-[11.5px]">
                          <div className="flex items-center gap-2 min-w-0">
                            <span className="px-1.5 py-0.5 rounded-[4px] bg-subtle border border-line text-muted">
                              {hit._index}
                            </span>
                            <span className="font-semibold text-ink truncate">{hit._id}</span>
                          </div>
                          <span className="text-faint tnum shrink-0">
                            {wt("dock.score", {
                              score: hit._score !== null ? hit._score.toFixed(3) : "-",
                            })}
                          </span>
                        </div>
                        {hlSnippets.length > 0 ? (
                          <div className="text-[12px] text-muted leading-snug flex flex-col gap-0.5">
                            {hlSnippets.slice(0, 2).map((item, idx) => (
                              <div key={`${item.field}-${idx}`}>
                                <span className="font-mono text-[11px] text-faint mr-1.5">
                                  {item.field}:
                                </span>
                                {stripHighlightTags(item.snippet).map((seg, si) =>
                                  seg.mark ? (
                                    <mark
                                      key={si}
                                      className="bg-warn-soft text-ink font-semibold px-0.5 rounded-[3px]"
                                    >
                                      {seg.text}
                                    </mark>
                                  ) : (
                                    <span key={si}>{seg.text}</span>
                                  ),
                                )}
                              </div>
                            ))}
                          </div>
                        ) : (
                          <div className="font-mono text-[11.5px] text-muted truncate">
                            {JSON.stringify(hit._source ?? {})}
                          </div>
                        )}
                      </div>
                    );
                  })
                )}
              </div>
              {quickSearchForm(false)}
            </>
          ),
        }}
      >
        {activeTab === "console" && (
          <div className="flex-1 flex flex-col min-w-0 min-h-0 gap-2.5">
            {/* Preset query chips */}
            <div className="flex items-center justify-between gap-2 flex-wrap shrink-0">
              <div className="flex items-center gap-1.5 flex-wrap">
                {QUERY_PRESETS.map((preset) => (
                  <Button
                    key={preset.id}
                    size="xs"
                    variant="default"
                    onClick={() => applyPreset(preset)}
                  >
                    {wt(preset.labelKey)}
                  </Button>
                ))}
              </div>
              {indices.length === 0 && (
                <Button size="xs" variant="subtle" onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3 h-3" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
              )}
            </div>

            <QueryStudio
              title="REST"
              query={reqBody}
              placeholder='{"query": {"match_all": {}}}'
              onQueryChange={setReqBody}
              onRun={() => void executeConsoleRequest()}
              running={consoleRunning}
              editorToolbarExtra={
                <div className="flex items-center gap-1.5 min-w-0">
                  <select
                    aria-label={wt("aria.httpMethod")}
                    value={method}
                    onChange={(e) => setMethod(e.target.value as HttpMethod)}
                    className="field-input font-mono h-7 !py-0 !px-2 text-[11.5px] font-semibold"
                  >
                    <option value="GET">GET</option>
                    <option value="POST">POST</option>
                    <option value="PUT">PUT</option>
                    <option value="DELETE">DELETE</option>
                  </select>
                  <input
                    aria-label={wt("aria.reqPath")}
                    type="text"
                    value={reqPath}
                    onChange={(e) => setReqPath(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") {
                        e.preventDefault();
                        void executeConsoleRequest();
                      }
                    }}
                    placeholder={wt("console.pathPlaceholder")}
                    className="field-input font-mono h-7 !py-0 !px-2.5 text-[12px] w-[200px] sm:w-[290px]"
                  />
                </div>
              }
              resultMeta={consoleResultMeta}
              resultTabs={[
                {
                  id: "table",
                  label: wt("view.table"),
                  badge:
                    flattenedHitRows.length > 0
                      ? flattenedHitRows.length
                      : arrayTableRows.length > 0
                        ? arrayTableRows.length
                        : undefined,
                },
                { id: "json", label: "JSON" },
                { id: "raw", label: wt("view.raw") },
              ]}
              activeResultTab={resultTab}
              onResultTabChange={(id) => setResultTab(id as ConsoleResultTab)}
              resultActions={
                consoleResult && (
                  <span
                    className={`text-[11px] font-mono font-semibold px-2 py-0.5 rounded-full tnum ${
                      consoleResult.status >= 400
                        ? "bg-err-soft text-err"
                        : "bg-ok-soft text-ok"
                    }`}
                  >
                    {hitsMeta.total !== undefined
                      ? wt("console.hitsBadge", {
                          count: hitsMeta.total.toLocaleString(),
                          ms: hitsMeta.took ?? 0,
                        })
                      : `HTTP ${consoleResult.status}`}
                  </span>
                )
              }
              resultBody={renderConsoleResultBody()}
            />
          </div>
        )}

        {activeTab === "indices" && (
          <ResourceTable
            title={wt("tab.indices")}
            filter={indexFilter}
            filterPlaceholder={wt("idx.filterPlaceholder")}
            onFilterChange={setIndexFilter}
            summary={wt("idx.summary", {
              indices: filteredIndices.length,
              docs: service.metrics.item_count.toLocaleString(),
            })}
            actions={
              <>
                <Button size="xs" onClick={() => void handleSeedDemo()}>
                  <Sparkles className="w-3 h-3" />
                  <span>{t("common.seedDemo")}</span>
                </Button>
                <IconButton
                  subtle
                  onClick={() => void loadIndices()}
                  title={wt("idx.refresh")}
                  aria-label={wt("idx.refresh")}
                >
                  <RefreshCw className="w-3.5 h-3.5" />
                </IconButton>
              </>
            }
            columns={indexColumns}
            rows={filteredIndices}
            rowKey={(r) => r.name}
            selectedKey={detailOpen ? indexDetail?.name : null}
            onRowClick={(row) => void openIndexDetail(row.name)}
            emptyText={wt("idx.empty")}
          />
        )}

        {activeTab === "runtime" && (
          <div className="flex-1 overflow-y-auto min-h-0">
            <div className="w-full max-w-[960px] mx-auto flex flex-col gap-4 pb-4">
              {/* Live Metrics Cards */}
              <div className="grid grid-cols-2 md:grid-cols-4 gap-3 tnum">
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.documents")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {service.metrics.item_count.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.indices")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {indices.length.toLocaleString()}
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{t("common.throughput")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {Math.round(service.metrics.ops_per_sec).toLocaleString()}{" "}
                    <span className="text-[11.5px] font-normal text-muted">ops/s</span>
                  </div>
                </div>
                <div className="bg-surface border border-line rounded-[10px] px-4 py-3.5 shadow-xs">
                  <div className="text-[11.5px] text-muted">{wt("metric.walSnapshot")}</div>
                  <div className="text-[19px] font-semibold font-mono mt-0.5">
                    {formatBytes(service.metrics.storage_bytes)}
                  </div>
                </div>
              </div>

              {/* Quick Actions */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex items-center justify-between gap-3 flex-wrap">
                <div>
                  <div className="text-[13.5px] font-semibold text-ink">{wt("maint.title")}</div>
                  <div className="text-[12px] text-muted mt-0.5">{wt("maint.desc")}</div>
                </div>
                <div className="flex items-center gap-2">
                  <Button size="sm" variant="primary" disabled={!running} onClick={() => void handleSeedDemo()}>
                    <Sparkles className="w-3.5 h-3.5" />
                    <span>{wt("btn.seedDemoIndex")}</span>
                  </Button>
                  <Button size="sm" disabled={!running} onClick={() => void handleCompactSnapshot()}>
                    {wt("maint.compactSnapshot")}
                  </Button>
                </div>
              </div>

              {/* Client SDK Snippets */}
              <div className="bg-surface border border-line rounded-[10px] p-4 shadow-xs flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2 flex-wrap">
                  <div className="flex items-center gap-2">
                    <Database className="w-4 h-4 text-muted" />
                    <span className="text-[13.5px] font-semibold text-ink">
                      {wt("quickstart.title")}
                    </span>
                  </div>
                  <SegmentedTabs
                    items={[
                      { id: "curl", label: "curl" },
                      { id: "go", label: "Go" },
                      { id: "python", label: "Python" },
                      { id: "js", label: "JS / Node" },
                    ]}
                    value={snippetLang}
                    onChange={(id) => setSnippetLang(id as SnippetLang)}
                  />
                </div>
                <JsonCodeBlock
                  value={clientSnippets[snippetLang]}
                  label={snippetLang.toUpperCase()}
                  onCopy={onCopy}
                />
              </div>

              {/* Runtime Properties */}
              <KeyValueTable
                keyHeader={wt("runtime.property")}
                valueHeader={t("common.value")}
                rows={runtimeRows}
              />
            </div>
          </div>
        )}
      </WorkbenchShell>

      {/* Index Detail SlideDrawer */}
      <SlideDrawer
        open={detailOpen}
        size="lg"
        title={indexDetail?.name ?? wt("drawer.detailTitle")}
        subtitle={
          indexDetail
            ? wt("drawer.detailSubtitle", {
                docs: indexDetail.docs_count.toLocaleString(),
                size: formatBytes(indexDetail.size_bytes),
                uuid: indexDetail.uuid,
              })
            : undefined
        }
        onClose={() => setDetailOpen(false)}
        headerActions={
          indexDetail && (
            <Button
              size="xs"
              variant="danger"
              onClick={() => setDeleteConfirmIndex(indexDetail.name)}
            >
              <Trash2 className="w-3 h-3" />
              <span>{wt("btn.deleteIndex")}</span>
            </Button>
          )
        }
      >
        {detailLoading || !indexDetail ? (
          <div className="text-[12.5px] text-muted font-mono py-8 text-center">
            {wt("drawer.loadingDetail")}
          </div>
        ) : (
          <div className="flex flex-col gap-4">
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <SegmentedTabs
                items={[
                  { id: "docs", label: wt("drawer.tabDocs"), badge: indexDetail.sample_docs.length },
                  {
                    id: "mapping",
                    label: wt("drawer.tabMapping"),
                    badge: Object.keys(indexDetail.fields ?? {}).length,
                  },
                  { id: "settings", label: wt("drawer.tabSettings") },
                ]}
                value={detailTab}
                onChange={(id) => setDetailTab(id as DrawerDetailTab)}
              />
              <Button
                size="xs"
                onClick={() => {
                  setDocTargetIndex(indexDetail.name);
                  setIndexDocOpen(true);
                }}
              >
                <FilePlus2 className="w-3 h-3" />
                <span>{wt("btn.addDoc")}</span>
              </Button>
            </div>

            {detailTab === "docs" && (
              <div className="flex flex-col gap-2.5">
                {indexDetail.sample_docs.length === 0 ? (
                  <EmptyState
                    title={wt("drawer.noDocsTitle")}
                    description={wt("drawer.noDocsDesc")}
                  />
                ) : (
                  indexDetail.sample_docs.map((doc) => (
                    <div
                      key={doc._id}
                      className="border border-line rounded-[8px] overflow-hidden bg-surface"
                    >
                      <div className="flex items-center justify-between gap-2 px-3 py-1.5 border-b border-line bg-subtle font-mono text-[11.5px]">
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="font-semibold text-ink truncate">_id: {doc._id}</span>
                          <span className="text-faint">v{doc._version}</span>
                        </div>
                        <Button
                          size="xs"
                          variant="danger"
                          onClick={() => void handleDeleteSampleDoc(indexDetail.name, doc._id)}
                        >
                          <Trash2 className="w-3 h-3" />
                          <span>{t("common.delete")}</span>
                        </Button>
                      </div>
                      <pre className="m-0 px-3 py-2.5 font-mono text-[11.5px] leading-relaxed bg-code text-ink overflow-x-auto whitespace-pre-wrap break-words">
                        {JSON.stringify(doc._source, null, 2)}
                      </pre>
                    </div>
                  ))
                )}
              </div>
            )}

            {detailTab === "mapping" && (
              <div className="flex flex-col gap-3.5">
                {Object.keys(indexDetail.fields ?? {}).length > 0 && (
                  <KeyValueTable
                    keyHeader={wt("col.fieldPath")}
                    valueHeader={wt("col.type")}
                    rows={Object.entries(indexDetail.fields)
                      .sort(([a], [b]) => a.localeCompare(b))
                      .map(([k, v]) => ({ key: k, value: v }))}
                  />
                )}
                <JsonCodeBlock
                  value={indexDetail.mappings}
                  label={wt("label.mappingJson")}
                  onCopy={onCopy}
                />
              </div>
            )}

            {detailTab === "settings" && (
              <JsonCodeBlock
                value={indexDetail.settings}
                label={wt("label.indexSettings")}
                onCopy={onCopy}
              />
            )}
          </div>
        )}
      </SlideDrawer>

      {/* New Index SlideDrawer */}
      <SlideDrawer
        open={newIndexOpen}
        title={wt("drawer.createIndexTitle")}
        subtitle={endpoint}
        onClose={() => setNewIndexOpen(false)}
        footer={
          <>
            <Button onClick={() => setNewIndexOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="es-new-index-form"
              variant="primary"
              disabled={creatingIndex}
            >
              {creatingIndex ? wt("btn.creating") : wt("drawer.createIndexTitle")}
            </Button>
          </>
        }
      >
        <form
          id="es-new-index-form"
          onSubmit={(e) => void handleCreateIndex(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.indexNameLabel")}</span>
            <input
              autoFocus
              type="text"
              required
              placeholder="orders-2026"
              value={newIndexName}
              onChange={(e) => setNewIndexName(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              {wt("drawer.mappingLabel")}
            </span>
            <textarea
              rows={9}
              placeholder={'{\n  "properties": {\n    "title": { "type": "text" },\n    "category": { "type": "keyword" },\n    "price": { "type": "double" }\n  }\n}'}
              value={newIndexMapping}
              onChange={(e) => setNewIndexMapping(e.target.value)}
              className="field-input font-mono text-[12px] leading-relaxed"
            />
          </label>
        </form>
      </SlideDrawer>

      {/* Index Document SlideDrawer */}
      <SlideDrawer
        open={indexDocOpen}
        title={wt("drawer.indexDocTitle")}
        subtitle={endpoint}
        onClose={() => setIndexDocOpen(false)}
        footer={
          <>
            <Button onClick={() => setIndexDocOpen(false)}>{t("common.cancel")}</Button>
            <Button
              type="submit"
              form="es-index-doc-form"
              variant="primary"
              disabled={indexingDoc}
            >
              {indexingDoc ? wt("btn.indexing") : wt("drawer.indexDocTitle")}
            </Button>
          </>
        }
      >
        <form
          id="es-index-doc-form"
          onSubmit={(e) => void handleIndexDoc(e)}
          className="flex flex-col gap-3.5"
        >
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.targetIndexLabel")}</span>
            <input
              autoFocus
              type="text"
              required
              list="es-known-indices"
              placeholder="products"
              value={docTargetIndex}
              onChange={(e) => setDocTargetIndex(e.target.value)}
              className="field-input font-mono"
            />
            <datalist id="es-known-indices">
              {indices.map((idx) => (
                <option key={idx.name} value={idx.name} />
              ))}
            </datalist>
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">
              {wt("drawer.docIdLabel")}
            </span>
            <input
              type="text"
              placeholder="doc-1001"
              value={docIdInput}
              onChange={(e) => setDocIdInput(e.target.value)}
              className="field-input font-mono"
            />
          </label>
          <label className="flex flex-col gap-1">
            <span className="text-[12px] font-medium text-muted">{wt("drawer.docBodyLabel")}</span>
            <textarea
              rows={10}
              required
              value={docBodyInput}
              onChange={(e) => setDocBodyInput(e.target.value)}
              className="field-input font-mono text-[12px] leading-relaxed"
            />
          </label>
        </form>
      </SlideDrawer>
      {/* Delete Index Confirmation Modal */}
      <Modal
        open={deleteConfirmIndex !== null}
        title={wt("btn.deleteIndex")}
        onClose={() => {
          if (!deletingIndex) setDeleteConfirmIndex(null);
        }}
      >
        <div className="p-5 flex flex-col gap-4">
          <p className="m-0 text-[13px] text-muted leading-relaxed">
            {wt("modal.deleteIndexPrefix")}
            <strong className="font-mono text-ink">{deleteConfirmIndex}</strong>
            {wt("modal.deleteIndexSuffix")}
          </p>
          <div className="flex items-center justify-end gap-2">
            <Button
              disabled={deletingIndex}
              onClick={() => setDeleteConfirmIndex(null)}
            >
              {t("common.cancel")}
            </Button>
            <Button
              variant="danger"
              disabled={deletingIndex}
              onClick={() => void confirmDeleteIndex()}
            >
              {deletingIndex ? t("common.deleting") : wt("btn.deleteIndex")}
            </Button>
          </div>
        </div>
      </Modal>
    </>
  );
}
