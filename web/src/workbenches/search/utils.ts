import type { EsSearchHit, EsWorkbenchTab, QueryPreset, SnippetLang } from "./types";

export const QUERY_PRESETS: QueryPreset[] = [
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

export function resolveEsTab(tab?: string): EsWorkbenchTab {
  if (tab === "indices") return "indices";
  if (tab === "runtime" || tab === "quickstart") return "runtime";
  return "console";
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  const m = Math.floor(seconds / 60);
  if (m < 60) return `${m}m ${Math.floor(seconds % 60)}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export function flattenObject(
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

export function extractHitsMeta(bodyJson: unknown): {
  took?: number;
  total?: number;
  hits: EsSearchHit[];
} {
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

export function stripHighlightTags(snippet: string): Array<{ text: string; mark: boolean }> {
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

export function buildClientSnippets(endpoint: string): Record<SnippetLang, string> {
  return {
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
  };
}
