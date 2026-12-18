package es

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func startTestService(t *testing.T, dataDir string, extraOpts map[string]any) (*Service, string) {
	t.Helper()
	svc := New().(*Service)
	opts := map[string]any{
		"cluster_name":      "test-es",
		"auto_create_index": true,
		"default_size":      10,
		"fsync":             "no",
	}
	for k, v := range extraOpts {
		opts[k] = v
	}
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	})
	if err != nil {
		t.Fatalf("start es service: %v", err)
	}
	return svc, "http://" + svc.ListenAddr()
}

func httpJSON(t *testing.T, method, url string, body string) (int, http.Header, map[string]any, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if got := resp.Header.Get("X-Elastic-Product"); got != "Elasticsearch" {
		t.Errorf("%s %s missing X-Elastic-Product header, got %q", method, url, got)
	}
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return resp.StatusCode, resp.Header, m, string(raw)
}

func TestServiceMetaAndClusterEndpoints(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	meta := svc.Meta()
	if meta.Type != "es" || meta.DefaultPort != 9200 || meta.Workbench != "search" || meta.Category != "search" {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	// GET /
	st, hdr, m, _ := httpJSON(t, http.MethodGet, base+"/", "")
	if st != http.StatusOK {
		t.Fatalf("GET / status=%d", st)
	}
	if !strings.Contains(hdr.Get("Content-Type"), "application/json") {
		t.Fatalf("unexpected Content-Type: %s", hdr.Get("Content-Type"))
	}
	if m["cluster_name"] != "test-es" || m["tagline"] != "You Know, for Search" {
		t.Fatalf("unexpected root payload: %+v", m)
	}

	// GET /_cluster/health
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/_cluster/health", "")
	if st != http.StatusOK || m["status"] != "green" {
		t.Fatalf("unexpected cluster health: status=%d body=%+v", st, m)
	}

	// GET /_cat/health (text & json)
	st, _, _, raw := httpJSON(t, http.MethodGet, base+"/_cat/health?v", "")
	if st != http.StatusOK || !strings.Contains(raw, "test-es") || !strings.Contains(raw, "green") {
		t.Fatalf("unexpected _cat/health text: status=%d body=%q", st, raw)
	}
	st, _, _, raw = httpJSON(t, http.MethodGet, base+"/_cat/health?format=json", "")
	if st != http.StatusOK || !strings.Contains(raw, `"cluster":"test-es"`) {
		t.Fatalf("unexpected _cat/health json: status=%d body=%q", st, raw)
	}
}

func TestIndexLifecycleAndAliases(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	// Create index with explicit mapping
	st, _, m, _ := httpJSON(t, http.MethodPut, base+"/books", `{
		"mappings": {
			"properties": {
				"title": {"type": "text"},
				"isbn": {"type": "keyword"},
				"pages": {"type": "long"}
			}
		}
	}`)
	if st != http.StatusOK || m["acknowledged"] != true {
		t.Fatalf("create index failed: status=%d body=%+v", st, m)
	}

	// Duplicate create -> 400
	st, _, _, _ = httpJSON(t, http.MethodPut, base+"/books", `{}`)
	if st != http.StatusBadRequest {
		t.Fatalf("expected 400 for duplicate index, got %d", st)
	}

	// HEAD /books
	st, _, _, _ = httpJSON(t, http.MethodHead, base+"/books", "")
	if st != http.StatusOK {
		t.Fatalf("HEAD /books got %d", st)
	}
	st, _, _, _ = httpJSON(t, http.MethodHead, base+"/nonexistent", "")
	if st != http.StatusNotFound {
		t.Fatalf("HEAD /nonexistent got %d", st)
	}

	// GET /books, _mapping, _settings
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/books", "")
	if st != http.StatusOK || m["books"] == nil {
		t.Fatalf("GET /books failed: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodPut, base+"/books/_mapping", `{"properties":{"author":{"type":"text"}}}`)
	if st != http.StatusOK || m["acknowledged"] != true {
		t.Fatalf("PUT _mapping failed: %d %+v", st, m)
	}
	st, _, _, raw := httpJSON(t, http.MethodGet, base+"/books/_mapping", "")
	if st != http.StatusOK || !strings.Contains(raw, `"author"`) || !strings.Contains(raw, `"isbn"`) {
		t.Fatalf("GET _mapping missing fields: %s", raw)
	}
	st, _, _, raw = httpJSON(t, http.MethodGet, base+"/books/_settings", "")
	if st != http.StatusOK || !strings.Contains(raw, `"number_of_shards":"1"`) {
		t.Fatalf("GET _settings unexpected: %s", raw)
	}

	// Aliases
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/_aliases", `{"actions":[{"add":{"index":"books","alias":"library"}}]}`)
	if st != http.StatusOK || m["acknowledged"] != true {
		t.Fatalf("POST _aliases failed: %d %+v", st, m)
	}
	st, _, _, raw = httpJSON(t, http.MethodGet, base+"/_aliases", "")
	if st != http.StatusOK || !strings.Contains(raw, `"library"`) {
		t.Fatalf("GET _aliases unexpected: %s", raw)
	}

	// Refresh & _cat/indices
	st, _, _, _ = httpJSON(t, http.MethodPost, base+"/books/_refresh", "")
	if st != http.StatusOK {
		t.Fatalf("POST _refresh got %d", st)
	}
	st, _, _, raw = httpJSON(t, http.MethodGet, base+"/_cat/indices?format=json", "")
	if st != http.StatusOK || !strings.Contains(raw, `"index":"books"`) {
		t.Fatalf("GET _cat/indices json unexpected: %s", raw)
	}
	st, _, _, raw = httpJSON(t, http.MethodGet, base+"/_cat/indices?v", "")
	if st != http.StatusOK || !strings.Contains(raw, "books") {
		t.Fatalf("GET _cat/indices text unexpected: %s", raw)
	}

	// DELETE /books
	st, _, m, _ = httpJSON(t, http.MethodDelete, base+"/books", "")
	if st != http.StatusOK || m["acknowledged"] != true {
		t.Fatalf("DELETE /books failed: %d %+v", st, m)
	}
}

func TestDocumentCRUD_Bulk_MGet(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	// PUT _doc/{id} (auto-creates index)
	st, _, m, _ := httpJSON(t, http.MethodPut, base+"/items/_doc/1", `{"name":"Alpha","price":10}`)
	if st != http.StatusCreated || m["result"] != "created" {
		t.Fatalf("PUT _doc/1 failed: %d %+v", st, m)
	}

	// PUT _create/{id} conflict -> 409
	st, _, _, _ = httpJSON(t, http.MethodPut, base+"/items/_create/1", `{"name":"Dup"}`)
	if st != http.StatusConflict {
		t.Fatalf("expected 409 on _create duplicate, got %d", st)
	}

	// POST _doc (auto-generated ID)
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/items/_doc", `{"name":"AutoID","price":25}`)
	if st != http.StatusCreated || m["_id"] == "" {
		t.Fatalf("POST _doc auto-id failed: %d %+v", st, m)
	}

	// GET _doc/{id}, _source/{id}, HEAD
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_doc/1", "")
	if st != http.StatusOK || m["found"] != true {
		t.Fatalf("GET _doc/1 failed: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_source/1", "")
	if st != http.StatusOK || m["name"] != "Alpha" {
		t.Fatalf("GET _source/1 failed: %d %+v", st, m)
	}
	st, _, _, _ = httpJSON(t, http.MethodHead, base+"/items/_doc/1", "")
	if st != http.StatusOK {
		t.Fatalf("HEAD _doc/1 got %d", st)
	}

	// POST _update/{id} partial merge + doc_as_upsert
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/items/_update/1", `{"doc":{"price":15,"tag":"sale"}}`)
	if st != http.StatusOK || m["result"] != "updated" {
		t.Fatalf("POST _update/1 failed: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_source/1", "")
	if m["name"] != "Alpha" || m["price"].(float64) != 15 || m["tag"] != "sale" {
		t.Fatalf("updated source unexpected: %+v", m)
	}

	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/items/_update/99", `{"doc":{"name":"Upserted"},"doc_as_upsert":true}`)
	if st != http.StatusCreated || m["result"] != "created" {
		t.Fatalf("doc_as_upsert failed: %d %+v", st, m)
	}

	// NDJSON _bulk
	ndjson := strings.Join([]string{
		`{"index":{"_index":"items","_id":"b1"}}`,
		`{"name":"Bulk One","price":100}`,
		`{"create":{"_index":"items","_id":"b2"}}`,
		`{"name":"Bulk Two","price":200}`,
		`{"update":{"_index":"items","_id":"b1"}}`,
		`{"doc":{"price":110}}`,
		`{"delete":{"_index":"items","_id":"99"}}`,
		"",
	}, "\n")
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/_bulk", ndjson)
	if st != http.StatusOK || m["errors"] != false {
		t.Fatalf("bulk failed: %d %+v", st, m)
	}
	if len(m["items"].([]any)) != 4 {
		t.Fatalf("expected 4 bulk items, got %d", len(m["items"].([]any)))
	}

	// _mget
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/items/_mget", `{"ids":["b1","b2","missing"]}`)
	if st != http.StatusOK {
		t.Fatalf("mget failed: %d %+v", st, m)
	}
	docs := m["docs"].([]any)
	if len(docs) != 3 {
		t.Fatalf("expected 3 mget docs, got %d", len(docs))
	}
	if docs[0].(map[string]any)["_source"].(map[string]any)["price"].(float64) != 110 {
		t.Fatalf("b1 price not updated: %+v", docs[0])
	}
	if docs[2].(map[string]any)["found"] != false {
		t.Fatalf("expected missing doc found=false: %+v", docs[2])
	}

	// _count & DELETE doc
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_count", "")
	if st != http.StatusOK || int(m["count"].(float64)) != 4 {
		t.Fatalf("expected count=4, got %+v", m)
	}
	st, _, m, _ = httpJSON(t, http.MethodDelete, base+"/items/_doc/b2", "")
	if st != http.StatusOK || m["result"] != "deleted" {
		t.Fatalf("delete b2 failed: %d %+v", st, m)
	}
}

func TestBM25RankingAndEnglishCJKSearch(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	bulk := strings.Join([]string{
		`{"index":{"_id":"d1"}}`,
		`{"title":"Go search engine","body":"Fast embedded search engine written in Go with BM25 search ranking."}`,
		`{"index":{"_id":"d2"}}`,
		`{"title":"General database notes","body":"This long document covers storage engines, networking, caching, replication, and briefly mentions search once among many other unrelated paragraphs about infrastructure."}`,
		`{"index":{"_id":"d3"}}`,
		`{"title":"分布式全文搜索引擎","body":"基于倒排索引和 BM25 相关性排序的高性能中文搜索引擎，支持分词与聚合分析。"}`,
		`{"index":{"_id":"d4"}}`,
		`{"title":"数据库与缓存系统","body":"高性能内存缓存与关系型数据库，支持搜集监控日志和线索排查。"}`,
		"",
	}, "\n")
	st, _, _, _ := httpJSON(t, http.MethodPost, base+"/articles/_bulk", bulk)
	if st != http.StatusOK {
		t.Fatalf("bulk index failed: %d", st)
	}

	// 1. BM25 ranking: d1 mentions "search" more densely in a shorter body than d2.
	st, _, m, _ := httpJSON(t, http.MethodPost, base+"/articles/_search", `{"query":{"match":{"body":"search"}}}`)
	if st != http.StatusOK {
		t.Fatalf("search failed: %d", st)
	}
	hits := m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 2 {
		t.Fatalf("expected 2 English hits, got %d", len(hits))
	}
	h0 := hits[0].(map[string]any)
	h1 := hits[1].(map[string]any)
	if h0["_id"] != "d1" || h1["_id"] != "d2" {
		t.Fatalf("expected BM25 order [d1, d2], got [%v, %v]", h0["_id"], h1["_id"])
	}
	if h0["_score"].(float64) <= h1["_score"].(float64) {
		t.Fatalf("expected d1 score (%v) > d2 score (%v)", h0["_score"], h1["_score"])
	}

	// 2. Chinese bigram search: "搜索引擎" should match d3 and NOT falsely match d4 ("搜集...线索")
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/articles/_search", `{
		"query": {"match": {"title": "搜索引擎"}},
		"highlight": {"fields": {"title": {}}}
	}`)
	hits = m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "d3" {
		t.Fatalf("expected only d3 for 搜索引擎, got %+v", hits)
	}
	hl := hits[0].(map[string]any)["highlight"].(map[string]any)["title"].([]any)[0].(string)
	if !strings.Contains(hl, "<em>搜索引擎</em>") {
		t.Fatalf("expected merged CJK highlight <em>搜索引擎</em>, got %q", hl)
	}

	// 3. Single CJK char search: "搜" matches both d3 (搜索) and d4 (搜集)
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/articles/_search", `{"query":{"match":{"body":"搜"}}}`)
	hits = m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 2 {
		t.Fatalf("expected 2 hits for single CJK char 搜, got %d", len(hits))
	}

	// 4. CJK match_phrase: "倒排索引" matches d3 accurately
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/articles/_search", `{"query":{"match_phrase":{"body":"倒排索引"}}}`)
	hits = m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "d3" {
		t.Fatalf("expected d3 for CJK match_phrase 倒排索引, got %+v", hits)
	}

	// 5. Fuzzy English match: "engnie" (edit distance 2) / "engne" (edit distance 1) matches "engine"
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/articles/_search", `{"query":{"match":{"title":{"query":"engne","fuzziness":"AUTO"}}}}`)
	hits = m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "d1" {
		t.Fatalf("expected d1 for fuzzy query 'engne', got %+v", hits)
	}
}

func TestSearchDSL_Bool_Range_Wildcard_Aggs_DeleteByQuery(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	// Seed demo data via Inspector
	if _, err := svc.Inspect(context.Background(), "seed_demo", nil); err != nil {
		t.Fatalf("seed_demo failed: %v", err)
	}

	// Bool + filter range + must_not + sort + _source excludes
	st, _, m, _ := httpJSON(t, http.MethodPost, base+"/products/_search", `{
		"query": {
			"bool": {
				"filter": [
					{"range": {"price": {"gte": 100, "lte": 350}}},
					{"term": {"in_stock": true}}
				],
				"must_not": [
					{"term": {"category": "audio"}}
				]
			}
		},
		"sort": [{"price": "asc"}],
		"_source": {"excludes": ["description"]}
	}`)
	if st != http.StatusOK {
		t.Fatalf("bool search failed: %d %+v", st, m)
	}
	hits := m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 4 {
		t.Fatalf("expected 4 hits in [100..350] excluding audio & out-of-stock, got %d", len(hits))
	}
	// Verify ascending price sort and excluded description
	prevPrice := 0.0
	for _, h := range hits {
		src := h.(map[string]any)["_source"].(map[string]any)
		if _, hasDesc := src["description"]; hasDesc {
			t.Fatalf("description should have been excluded")
		}
		p := src["price"].(float64)
		if p < prevPrice {
			t.Fatalf("sort order violated: %v < %v", p, prevPrice)
		}
		prevPrice = p
	}

	// Wildcard, prefix, regexp, exists, ids, multi_match, ?q=
	for _, tc := range []struct {
		name  string
		path  string
		body  string
		minOk int
	}{
		{"prefix", "/products/_search", `{"query":{"prefix":{"brand":"Key"}}}`, 2},
		{"wildcard", "/products/_search", `{"query":{"wildcard":{"brand":"*Lab"}}}`, 2},
		{"regexp", "/products/_search", `{"query":{"regexp":{"category":"periph.*"}}}`, 2},
		{"exists", "/products/_search", `{"query":{"exists":{"field":"tags"}}}`, 8},
		{"ids", "/products/_search", `{"query":{"ids":{"values":["prod-1","prod-3"]}}}`, 2},
		{"multi_match", "/products/_search", `{"query":{"multi_match":{"query":"wireless","fields":["title^2","description","tags"]}}}`, 2},
		{"query_string_url", "/products/_search?q=brand:VoltIO+AND+price:>200", ``, 1},
		{"date_range", "/products/_search", `{"query":{"range":{"created_at":{"gte":"2026-03-15T00:00:00Z"}}}}`, 3},
		{"multi_index_wildcard", "/prod*,app-*/_search", `{"size":20,"query":{"match_all":{}}}`, 14},
	} {
		st, _, m, raw := httpJSON(t, http.MethodPost, base+tc.path, tc.body)
		if st != http.StatusOK {
			t.Fatalf("%s failed: status=%d body=%s", tc.name, st, raw)
		}
		total := int(m["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64))
		if total < tc.minOk {
			t.Fatalf("%s expected >= %d hits, got %d (resp=%s)", tc.name, tc.minOk, total, raw)
		}
	}

	// Aggregations: terms + nested avg, stats, cardinality, histogram, range
	st, _, m, raw := httpJSON(t, http.MethodPost, base+"/products/_search", `{
		"size": 0,
		"aggs": {
			"by_category": {
				"terms": {"field": "category", "size": 10},
				"aggs": {
					"avg_price": {"avg": {"field": "price"}}
				}
			},
			"price_stats": {"stats": {"field": "price"}},
			"unique_brands": {"cardinality": {"field": "brand"}},
			"price_hist": {"histogram": {"field": "price", "interval": 100, "min_doc_count": 1}},
			"price_ranges": {
				"range": {
					"field": "price",
					"ranges": [
						{"key": "budget", "to": 150},
						{"key": "mid", "from": 150, "to": 300},
						{"key": "pro", "from": 300}
					]
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("aggs failed: %d %s", st, raw)
	}
	aggs := m["aggregations"].(map[string]any)
	catBuckets := aggs["by_category"].(map[string]any)["buckets"].([]any)
	if len(catBuckets) != 4 {
		t.Fatalf("expected 4 category buckets, got %d", len(catBuckets))
	}
	if catBuckets[0].(map[string]any)["avg_price"].(map[string]any)["value"] == nil {
		t.Fatalf("expected nested avg_price on terms bucket: %+v", catBuckets[0])
	}
	stats := aggs["price_stats"].(map[string]any)
	if int(stats["count"].(float64)) != 8 {
		t.Fatalf("expected stats count=8, got %+v", stats)
	}
	if int(aggs["unique_brands"].(map[string]any)["value"].(float64)) != 4 {
		t.Fatalf("expected 4 unique brands, got %+v", aggs["unique_brands"])
	}
	if len(aggs["price_hist"].(map[string]any)["buckets"].([]any)) == 0 {
		t.Fatalf("expected non-empty histogram buckets")
	}
	if len(aggs["price_ranges"].(map[string]any)["buckets"].([]any)) != 3 {
		t.Fatalf("expected 3 range buckets")
	}

	// _delete_by_query
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/app-logs/_delete_by_query", `{"query":{"term":{"level":"ERROR"}}}`)
	if st != http.StatusOK || int(m["deleted"].(float64)) != 2 {
		t.Fatalf("expected 2 deleted error logs, got %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/app-logs/_count", "")
	if int(m["count"].(float64)) != 4 {
		t.Fatalf("expected 4 remaining logs, got %+v", m)
	}

	// minimum_should_match, operator: and, pagination (from/size), _source: false, sum/min/max aggs
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/products/_search", `{
		"from": 1,
		"size": 2,
		"_source": false,
		"query": {
			"bool": {
				"should": [
					{"term": {"category": "peripherals"}},
					{"term": {"category": "audio"}},
					{"term": {"brand": "KeyForge"}}
				],
				"minimum_should_match": 2
			}
		},
		"aggs": {
			"total_price": {"sum": {"field": "price"}},
			"min_price": {"min": {"field": "price"}},
			"max_price": {"max": {"field": "price"}}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("min_should_match query failed: %d %s", st, raw)
	}
	hitsObj := m["hits"].(map[string]any)
	if int(hitsObj["total"].(map[string]any)["value"].(float64)) != 2 {
		t.Fatalf("expected 2 docs matching minimum_should_match=2 (KeyForge peripherals), got %+v", hitsObj)
	}
	pageHits := hitsObj["hits"].([]any)
	if len(pageHits) != 1 {
		t.Fatalf("expected 1 hit on page from=1 size=2, got %d", len(pageHits))
	}
	if _, hasSrc := pageHits[0].(map[string]any)["_source"]; hasSrc {
		t.Fatalf("expected _source omitted when _source=false")
	}
	aggs2 := m["aggregations"].(map[string]any)
	if aggs2["min_price"].(map[string]any)["value"].(float64) != 79.5 ||
		aggs2["max_price"].(map[string]any)["value"].(float64) != 169.0 ||
		aggs2["total_price"].(map[string]any)["value"].(float64) != 248.5 {
		t.Fatalf("unexpected sum/min/max aggs: %+v", aggs2)
	}
}

func TestAutoCreateDisabled(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), map[string]any{"auto_create_index": false})
	defer func() { _ = svc.Stop(context.Background()) }()

	st, _, _, _ := httpJSON(t, http.MethodPut, base+"/missing/_doc/1", `{"a":1}`)
	if st != http.StatusNotFound {
		t.Fatalf("expected 404 when auto_create_index=false, got %d", st)
	}
}

func TestPersistenceAcrossRestartAndCompact(t *testing.T) {
	dir := t.TempDir()
	svc, base := startTestService(t, dir, map[string]any{"fsync": "always"})

	// Create index, alias, index docs, update, delete
	httpJSON(t, http.MethodPut, base+"/notes", `{"mappings":{"properties":{"tag":{"type":"keyword"}}}}`)
	httpJSON(t, http.MethodPost, base+"/_aliases", `{"actions":[{"add":{"index":"notes","alias":"notes-live"}}]}`)
	httpJSON(t, http.MethodPut, base+"/notes/_doc/n1", `{"title":"Persist WAL","tag":"durability"}`)
	httpJSON(t, http.MethodPut, base+"/notes/_doc/n2", `{"title":"Will Delete","tag":"tmp"}`)
	httpJSON(t, http.MethodPost, base+"/notes/_update/n1", `{"doc":{"verified":true}}`)
	httpJSON(t, http.MethodDelete, base+"/notes/_doc/n2", "")

	// Restart #1 (WAL replay)
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop #1: %v", err)
	}
	svc2, base2 := startTestService(t, dir, map[string]any{"fsync": "always"})
	st, _, m, _ := httpJSON(t, http.MethodGet, base2+"/notes-live/_doc/n1", "")
	if st != http.StatusOK || m["found"] != true {
		t.Fatalf("expected n1 via alias after WAL replay: %d %+v", st, m)
	}
	if m["_source"].(map[string]any)["verified"] != true {
		t.Fatalf("expected updated field verified=true after WAL replay: %+v", m)
	}
	st, _, _, _ = httpJSON(t, http.MethodGet, base2+"/notes/_doc/n2", "")
	if st != http.StatusNotFound {
		t.Fatalf("expected deleted doc n2 to stay deleted, got %d", st)
	}

	// Trigger snapshot compaction + append one more doc + Restart #2
	if _, err := svc2.Inspect(context.Background(), "compact", nil); err != nil {
		t.Fatalf("compact failed: %v", err)
	}
	httpJSON(t, http.MethodPut, base2+"/notes/_doc/n3", `{"title":"Post Compact 搜索","tag":"snapshot"}`)
	if err := svc2.Stop(context.Background()); err != nil {
		t.Fatalf("stop #2: %v", err)
	}

	svc3, base3 := startTestService(t, dir, nil)
	defer func() { _ = svc3.Stop(context.Background()) }()

	st, _, m, _ = httpJSON(t, http.MethodPost, base3+"/notes/_search", `{"query":{"match":{"title":"搜索"}}}`)
	if st != http.StatusOK || int(m["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64)) != 1 {
		t.Fatalf("expected n3 searchable after snapshot+WAL restart: %+v", m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base3+"/notes/_count", "")
	if int(m["count"].(float64)) != 2 {
		t.Fatalf("expected 2 docs after restart, got %+v", m)
	}
}

func TestInspectorActions(t *testing.T) {
	svc, _ := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()
	ctx := context.Background()

	if _, err := svc.Inspect(ctx, "seed_demo", nil); err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	ov, err := svc.Inspect(ctx, "overview", nil)
	if err != nil || ov.(map[string]any)["index_count"].(int) < 2 {
		t.Fatalf("overview unexpected: %v %+v", err, ov)
	}
	if _, err := svc.Inspect(ctx, "create_index", map[string]any{"index": "custom"}); err != nil {
		t.Fatalf("create_index: %v", err)
	}
	if _, err := svc.Inspect(ctx, "index_doc", map[string]any{
		"index": "custom",
		"id":    "c1",
		"doc":   `{"msg":"hello inspector"}`,
	}); err != nil {
		t.Fatalf("index_doc: %v", err)
	}
	detail, err := svc.Inspect(ctx, "index_detail", map[string]any{"index": "custom"})
	if err != nil || detail.(map[string]any)["docs_count"].(int64) != 1 {
		t.Fatalf("index_detail unexpected: %v %+v", err, detail)
	}
	sr, err := svc.Inspect(ctx, "search", map[string]any{"index": "custom", "q": "inspector"})
	if err != nil || sr.(map[string]any)["hits"].(map[string]any)["total"].(map[string]any)["value"].(int) != 1 {
		t.Fatalf("inspect search unexpected: %v %+v", err, sr)
	}
	reqRes, err := svc.Inspect(ctx, "request", map[string]any{
		"method": "GET",
		"path":   "/_cat/indices?format=json",
	})
	if err != nil || reqRes.(map[string]any)["status"].(int) != 200 {
		t.Fatalf("inspect request unexpected: %v %+v", err, reqRes)
	}
	if _, err := svc.Inspect(ctx, "delete_doc", map[string]any{"index": "custom", "id": "c1"}); err != nil {
		t.Fatalf("delete_doc: %v", err)
	}
	if _, err := svc.Inspect(ctx, "delete_index", map[string]any{"index": "custom"}); err != nil {
		t.Fatalf("delete_index: %v", err)
	}
	if _, err := svc.Inspect(ctx, "indices", nil); err != nil {
		t.Fatalf("indices: %v", err)
	}
	metrics := svc.Metrics()
	if metrics.ItemCount <= 0 || metrics.TotalOps <= 0 {
		t.Fatalf("expected positive metrics: %+v", metrics)
	}
}

func TestConcurrentUpdateAndDeleteNoLostUpdatesOrResurrection(t *testing.T) {
	eng, err := OpenEngine("", "conc", true, 10, "no")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	if _, _, _, _, _, err := eng.IndexDoc("items", "shared", []byte(`{"base":1}`), false); err != nil {
		t.Fatal(err)
	}

	// 1. 20 concurrent partial updates to distinct keys must preserve every single key.
	const workers = 20
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(n int) {
			defer wg.Done()
			key := fmt.Sprintf("f_%d", n)
			if _, _, _, _, err := eng.UpdateDoc("items", "shared", map[string]any{key: n}, false); err != nil {
				t.Errorf("concurrent update %d failed: %v", n, err)
			}
		}(i)
	}
	wg.Wait()

	_, doc, found, err := eng.GetDoc("items", "shared")
	if err != nil || !found {
		t.Fatalf("shared doc missing: %v", err)
	}
	for i := 0; i < workers; i++ {
		key := fmt.Sprintf("f_%d", i)
		if _, ok := doc.Source[key]; !ok {
			t.Fatalf("lost concurrent partial update for key %s; source=%+v", key, doc.Source)
		}
	}

	// 2. Interleaved DeleteDoc + non-upsert UpdateDoc must never resurrect a deleted doc.
	for round := 0; round < 30; round++ {
		id := fmt.Sprintf("ephemeral-%d", round)
		if _, _, _, _, _, err := eng.IndexDoc("items", id, []byte(`{"v":0}`), false); err != nil {
			t.Fatal(err)
		}
		var rwg sync.WaitGroup
		rwg.Add(2)
		go func() {
			defer rwg.Done()
			_, _, _, _, _ = eng.DeleteDoc("items", id)
		}()
		go func() {
			defer rwg.Done()
			_, _, _, _, _ = eng.UpdateDoc("items", id, map[string]any{"v": 1}, false)
		}()
		rwg.Wait()

		// After DeleteDoc completed, any subsequent non-upsert update must fail and doc must not exist.
		_, _, _, _, uerr := eng.UpdateDoc("items", id, map[string]any{"v": 2}, false)
		if uerr == nil {
			t.Fatalf("round %d: expected deleted doc not to be resurrected", round)
		}
		_, _, stillFound, _ := eng.GetDoc("items", id)
		if stillFound {
			t.Fatalf("round %d: deleted doc resurrected!", round)
		}
	}
}

func TestCompactUnderConcurrentWritesNoDataLoss(t *testing.T) {
	dir := t.TempDir()
	eng, err := OpenEngine(dir, "compact-test", true, 10, "no")
	if err != nil {
		t.Fatal(err)
	}

	const writers = 4
	const perWriter = 60
	var wg sync.WaitGroup
	stopCompact := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCompact:
				return
			default:
				if err := eng.Compact(); err != nil {
					t.Errorf("compact failed: %v", err)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()

	var writeWG sync.WaitGroup
	writeWG.Add(writers)
	for w := 0; w < writers; w++ {
		go func(wid int) {
			defer writeWG.Done()
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("w%d-d%d", wid, i)
				body := fmt.Sprintf(`{"writer":%d,"seq":%d,"msg":"durable doc %d"}`, wid, i, i)
				if _, _, _, _, _, err := eng.IndexDoc("durable", id, []byte(body), false); err != nil {
					t.Errorf("index %s failed: %v", id, err)
				}
			}
		}(w)
	}
	writeWG.Wait()
	close(stopCompact)
	wg.Wait()

	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	// Reopen from disk and verify every single committed doc survived.
	eng2, err := OpenEngine(dir, "compact-test", true, 10, "no")
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	defer func() { _ = eng2.Close() }()

	expected := int64(writers * perWriter)
	if got := eng2.TotalDocs(); got != expected {
		t.Fatalf("WAL compaction lost writes: expected %d docs after restart, got %d", expected, got)
	}
}

func TestConcurrentStartStopInspectMetrics(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	ctx := context.Background()

	if err := svc.Start(ctx, core.StartOptions{
		Project: "race",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatal(err)
	}

	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopWorkers:
					return
				default:
					_, _ = svc.Inspect(ctx, "overview", nil)
					_, _ = svc.Inspect(ctx, "indices", nil)
					_ = svc.Metrics()
				}
			}
		}()
	}

	time.Sleep(15 * time.Millisecond)
	if err := svc.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := svc.Start(ctx, core.StartOptions{
		Project: "race",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatalf("restart: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	close(stopWorkers)
	wg.Wait()
	_ = svc.Stop(ctx)
}

func TestBulkEdgeCasesV8AcceptAndQueryStringOR(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	if _, err := svc.Inspect(context.Background(), "seed_demo", nil); err != nil {
		t.Fatal(err)
	}

	// 1. Bulk update missing "doc" object -> errors: true with 400 item error.
	st, _, m, raw := httpJSON(t, http.MethodPost, base+"/_bulk",
		"{\"update\":{\"_index\":\"products\",\"_id\":\"prod-1\"}}\n{\"script\":\"noop\"}\n")
	if st != http.StatusOK || m["errors"] != true {
		t.Fatalf("expected bulk errors=true for missing doc in update: status=%d body=%s", st, raw)
	}
	firstItem := m["items"].([]any)[0].(map[string]any)["update"].(map[string]any)
	if int(firstItem["status"].(float64)) != http.StatusBadRequest {
		t.Fatalf("expected 400 on missing-doc bulk update item, got %+v", firstItem)
	}

	// 2. Bulk unknown action -> 400 illegal_argument_exception.
	st, _, _, raw = httpJSON(t, http.MethodPost, base+"/_bulk",
		"{\"bogus_op\":{\"_index\":\"products\",\"_id\":\"1\"}}\n")
	if st != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown bulk op, got %d body=%s", st, raw)
	}

	// 3. Bulk scanner error (line > 16MB token limit) -> 413 error, not silent 200 OK.
	oversized := `{"index":{"_index":"products","_id":"huge"}}` + "\n" + `{"data":"` + strings.Repeat("a", 17*1024*1024) + `"}` + "\n"
	st, _, _, _ = httpJSON(t, http.MethodPost, base+"/_bulk", oversized)
	if st != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized bulk line, got %d", st)
	}

	// 4. Official ES v8 Accept header on /_cat/indices and /_cat/health returns JSON array.
	for _, path := range []string{"/_cat/indices", "/_cat/health"} {
		req, _ := http.NewRequest(http.MethodGet, base+path, nil)
		req.Header.Set("Accept", "application/vnd.elasticsearch+json; compatible-with=8")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET %s with v8 Accept: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", path, resp.StatusCode)
		}
		var arr []map[string]any
		if err := json.Unmarshal(body, &arr); err != nil || len(arr) == 0 {
			t.Fatalf("GET %s with v8 Accept did not return JSON array: %q (err=%v)", path, string(body), err)
		}
	}

	// 5. query_string with default_operator: "AND" and explicit "OR" must match either term.
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/products/_search", `{
		"query": {
			"query_string": {
				"query": "title:Keyboard OR title:Monitor",
				"default_operator": "AND"
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("query_string OR failed: %d %s", st, raw)
	}
	total := int(m["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64))
	if total != 2 {
		t.Fatalf("expected 2 hits for 'title:Keyboard OR title:Monitor' with default_operator=AND, got %d (resp=%s)", total, raw)
	}
}

// --- Benchmarks ---

func BenchmarkIndexDoc(b *testing.B) {
	eng, err := OpenEngine("", "bench", true, 10, "no")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	doc := []byte(`{"title":"High performance embedded search engine 搜索引擎","category":"search","price":199.5,"tags":["go","bm25","inverted-index"],"created_at":"2026-03-15T10:00:00Z"}`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("doc-%d", i)
		if _, _, _, _, _, err := eng.IndexDoc("bench", id, doc, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchBM25(b *testing.B) {
	eng, err := OpenEngine("", "bench", true, 10, "no")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	categories := []string{"peripherals", "displays", "audio", "storage", "networking"}
	for i := 0; i < 5000; i++ {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, `{"title":"Product %d wireless mechanical keyboard 无线键盘","description":"High precision device %d with low latency and durable aluminum body","category":"%s","price":%d,"created_at":"2026-03-15T10:00:00Z"}`,
			i, i, categories[i%len(categories)], 50+(i%500))
		if _, _, _, _, _, err := eng.IndexDoc("products", fmt.Sprintf("p-%d", i), buf.Bytes(), false); err != nil {
			b.Fatal(err)
		}
	}

	req := SearchRequest{
		Query: map[string]any{
			"bool": map[string]any{
				"must":   []any{map[string]any{"match": map[string]any{"title": "wireless keyboard"}}},
				"filter": []any{map[string]any{"range": map[string]any{"price": map[string]any{"gte": 100, "lte": 300}}}},
			},
		},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Search("products", req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSearchAggs(b *testing.B) {
	eng, err := OpenEngine("", "bench", true, 10, "no")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	categories := []string{"peripherals", "displays", "audio", "storage", "networking"}
	for i := 0; i < 5000; i++ {
		doc := []byte(fmt.Sprintf(`{"title":"Item %d","category":"%s","price":%d}`, i, categories[i%len(categories)], 50+(i%500)))
		_, _, _, _, _, _ = eng.IndexDoc("products", fmt.Sprintf("p-%d", i), doc, false)
	}

	zero := 0
	req := SearchRequest{
		Size: &zero,
		Aggs: map[string]any{
			"by_cat": map[string]any{
				"terms": map[string]any{"field": "category", "size": 10},
				"aggs":  map[string]any{"avg_price": map[string]any{"avg": map[string]any{"field": "price"}}},
			},
			"stats": map[string]any{"stats": map[string]any{"field": "price"}},
		},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Search("products", req); err != nil {
			b.Fatal(err)
		}
	}
}

func TestUpdateAndOverwriteNoGhostDocsInMatchAll(t *testing.T) {
	dir := t.TempDir()
	eng, err := OpenEngine(dir, "ghost-test", true, 10, "no")
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	for i := 1; i <= 3; i++ {
		if _, _, _, _, _, err := eng.IndexDoc("nodes", fmt.Sprintf("n-%d", i), []byte(fmt.Sprintf(`{"latency":%d}`, i*10)), false); err != nil {
			t.Fatal(err)
		}
	}
	// Overwrite n-1 and partial-update n-2 multiple times; idToDoc must not leak stale internal IDs.
	for step := 0; step < 3; step++ {
		if _, _, _, _, _, err := eng.IndexDoc("nodes", "n-1", []byte(fmt.Sprintf(`{"latency":%d}`, 100+step)), false); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, err := eng.UpdateDoc("nodes", "n-2", map[string]any{"latency": 200 + step}, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, _, err := eng.DeleteDoc("nodes", "n-3"); err != nil {
		t.Fatal(err)
	}

	res, err := eng.Search("nodes", SearchRequest{Query: map[string]any{"match_all": map[string]any{}}})
	if err != nil {
		t.Fatal(err)
	}
	hitsObj := res["hits"].(map[string]any)
	total := hitsObj["total"].(map[string]any)["value"].(int)
	if total != 2 {
		t.Fatalf("match_all total = %d, want 2 (stale internal IDs leaked into idToDoc)", total)
	}
}

// Keep unused time import check satisfied if needed.
var _ = time.Second

func TestPermissiveAuthAndSecurityEndpoint(t *testing.T) {
	eng, err := OpenEngine(t.TempDir(), "auth-test", true, 10, "no")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	h := newHTTPHandler(eng, nil, nil)

	for _, hdr := range []string{"", "Basic dXNlcjpwYXNz", "ApiKey arbitrary-key", "Bearer arbitrary-jwt"} {
		req := httptest.NewRequest(http.MethodGet, "/_security/_authenticate", nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"superuser"`) {
			t.Fatalf("GET /_security/_authenticate with %q failed: status=%d body=%s", hdr, rec.Code, rec.Body.String())
		}
	}
}
