package smoke

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func esHTTP(t *testing.T, client *http.Client, method, url, body string) (int, http.Header, map[string]any, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("es new request %s %s: %v", method, url, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("es do %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("es read %s %s: %v", method, url, err)
	}
	if prod := resp.Header.Get("X-Elastic-Product"); prod != "Elasticsearch" {
		t.Fatalf("%s %s missing X-Elastic-Product: Elasticsearch header, got %q", method, url, prod)
	}
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return resp.StatusCode, resp.Header, m, string(raw)
}

func TestSmokeES(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "es", map[string]any{
		"cluster_name":      "smoke-es",
		"auto_create_index": true,
		"default_size":      10,
		"fsync":             "always",
	})
	base := "http://" + addr
	client := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	t.Run("protocol/cluster_and_mappings", func(t *testing.T) {
		st, _, m, _ := esHTTP(t, client, http.MethodGet, base+"/", "")
		if st != http.StatusOK || m["cluster_name"] != "smoke-es" {
			t.Fatalf("GET / unexpected: status=%d body=%+v", st, m)
		}

		st, _, m, _ = esHTTP(t, client, http.MethodGet, base+"/_cluster/health", "")
		if st != http.StatusOK || m["status"] != "green" {
			t.Fatalf("GET /_cluster/health unexpected: status=%d body=%+v", st, m)
		}

		st, _, m, raw := esHTTP(t, client, http.MethodPut, base+"/catalog", `{
			"mappings": {
				"properties": {
					"title": {"type": "text"},
					"body": {"type": "text"},
					"category": {"type": "keyword"},
					"brand": {"type": "keyword"},
					"price": {"type": "double"}
				}
			}
		}`)
		if st != http.StatusOK || m["acknowledged"] != true {
			t.Fatalf("PUT /catalog failed: %d %s", st, raw)
		}

		st, _, m, raw = esHTTP(t, client, http.MethodPut, base+"/catalog/_mapping", `{"properties":{"in_stock":{"type":"boolean"}}}`)
		if st != http.StatusOK || m["acknowledged"] != true {
			t.Fatalf("PUT /catalog/_mapping failed: %d %s", st, raw)
		}

		st, _, _, raw = esHTTP(t, client, http.MethodGet, base+"/_cat/indices?format=json", "")
		if st != http.StatusOK || !strings.Contains(raw, `"index":"catalog"`) {
			t.Fatalf("GET /_cat/indices?format=json unexpected: %d %s", st, raw)
		}
	})

	t.Run("protocol/doc_crud_bulk_mget", func(t *testing.T) {
		st, _, m, raw := esHTTP(t, client, http.MethodPut, base+"/catalog/_doc/p1", `{"title":"Mechanical Keyboard","body":"Fast tactile keyboard for search engineers","category":"peripherals","brand":"KeyForge","price":150,"in_stock":true}`)
		if st != http.StatusCreated || m["result"] != "created" {
			t.Fatalf("PUT _doc/p1 failed: %d %s", st, raw)
		}

		st, _, m, _ = esHTTP(t, client, http.MethodGet, base+"/catalog/_doc/p1", "")
		if st != http.StatusOK || m["found"] != true {
			t.Fatalf("GET _doc/p1 failed: %d %+v", st, m)
		}

		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_update/p1", `{"doc":{"price":165}}`)
		if st != http.StatusOK || m["result"] != "updated" {
			t.Fatalf("POST _update/p1 failed: %d %s", st, raw)
		}

		ndjson := strings.Join([]string{
			`{"index":{"_index":"catalog","_id":"p2"}}`,
			`{"title":"Go search engine","body":"Embedded search engine with BM25 search ranking","category":"software","brand":"MidBox","price":99,"in_stock":true}`,
			`{"create":{"_index":"catalog","_id":"p3"}}`,
			`{"title":"General infra guide","body":"A long document about networking, storage, queues, caching, and briefly mentions search once.","category":"books","brand":"AcmePress","price":45,"in_stock":true}`,
			`{"index":{"_index":"catalog","_id":"p4"}}`,
			`{"title":"分布式全文搜索引擎","body":"支持中文分词、倒排索引和聚合统计的嵌入式搜索引擎。","category":"software","brand":"MidBox","price":299,"in_stock":true}`,
			`{"index":{"_index":"catalog","_id":"p5"}}`,
			`{"title":"Legacy item","body":"To be deleted via delete_by_query","category":"deprecated","brand":"OldLab","price":10,"in_stock":false}`,
			`{"index":{"_index":"catalog","_id":"temp-del"}}`,
			`{"title":"Temp","category":"tmp","price":1}`,
			`{"delete":{"_index":"catalog","_id":"temp-del"}}`,
			"",
		}, "\n")
		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/_bulk", ndjson)
		if st != http.StatusOK || m["errors"] != false {
			t.Fatalf("POST /_bulk failed: %d %s", st, raw)
		}

		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_mget", `{"ids":["p1","p4","missing"]}`)
		if st != http.StatusOK {
			t.Fatalf("POST _mget failed: %d %s", st, raw)
		}
		docs := m["docs"].([]any)
		if len(docs) != 3 {
			t.Fatalf("expected 3 mget docs, got %d", len(docs))
		}
		if docs[0].(map[string]any)["_source"].(map[string]any)["price"].(float64) != 165 {
			t.Fatalf("expected updated p1 price=165, got %+v", docs[0])
		}
		if docs[2].(map[string]any)["found"] != false {
			t.Fatalf("expected missing found=false, got %+v", docs[2])
		}
	})

	t.Run("protocol/search_bm25_cjk_dsl_aggs_delete_by_query", func(t *testing.T) {
		// BM25 English ranking: p2 denser than p3
		st, _, m, raw := esHTTP(t, client, http.MethodPost, base+"/catalog/_search", `{"query":{"match":{"body":"search"}}}`)
		if st != http.StatusOK {
			t.Fatalf("BM25 search failed: %d %s", st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) < 2 || hits[0].(map[string]any)["_id"] != "p2" {
			t.Fatalf("expected p2 ranked first by BM25, got %+v", hits)
		}

		// CJK search + highlight
		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_search", `{
			"query": {"match": {"title": "搜索引擎"}},
			"highlight": {"fields": {"title": {}}}
		}`)
		if st != http.StatusOK {
			t.Fatalf("CJK search failed: %d %s", st, raw)
		}
		hits = m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "p4" {
			t.Fatalf("expected only p4 for CJK 搜索引擎, got %+v", hits)
		}
		hl := hits[0].(map[string]any)["highlight"].(map[string]any)["title"].([]any)[0].(string)
		if !strings.Contains(hl, "<em>搜索引擎</em>") {
			t.Fatalf("expected CJK highlight, got %q", hl)
		}

		// bool + range + wildcard + sort + aggs
		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_search", `{
			"query": {
				"bool": {
					"filter": [
						{"range": {"price": {"gte": 50, "lte": 300}}},
						{"wildcard": {"brand": "*Box"}}
					]
				}
			},
			"sort": [{"price": "asc"}],
			"aggs": {
				"by_category": {
					"terms": {"field": "category"},
					"aggs": {"avg_price": {"avg": {"field": "price"}}}
				},
				"price_stats": {"stats": {"field": "price"}}
			}
		}`)
		if st != http.StatusOK {
			t.Fatalf("bool+aggs search failed: %d %s", st, raw)
		}
		hits = m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != 2 || hits[0].(map[string]any)["_id"] != "p2" || hits[1].(map[string]any)["_id"] != "p4" {
			t.Fatalf("expected sorted [p2, p4], got %+v", hits)
		}
		aggs := m["aggregations"].(map[string]any)
		if int(aggs["price_stats"].(map[string]any)["count"].(float64)) != 2 {
			t.Fatalf("expected price_stats count=2, got %+v", aggs["price_stats"])
		}

		// _delete_by_query
		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_delete_by_query", `{"query":{"term":{"category":"deprecated"}}}`)
		if st != http.StatusOK || int(m["deleted"].(float64)) != 1 {
			t.Fatalf("_delete_by_query failed: %d %s", st, raw)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "es", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["docs_seeded"].(float64)) < 8 {
			t.Fatalf("es seed_demo unexpected: %+v", seed)
		}

		idxRes := env.inspect(t, "es", "indices", nil)
		if int(idxRes["total"].(float64)) < 3 {
			t.Fatalf("es indices unexpected: %+v", idxRes)
		}

		searchRes := env.inspect(t, "es", "search", map[string]any{"index": "products", "q": "wireless"})
		total := int(searchRes["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64))
		if total < 1 {
			t.Fatalf("es inspector search unexpected: %+v", searchRes)
		}

		reqRes := env.inspect(t, "es", "request", map[string]any{
			"method": "GET",
			"path":   "/_cluster/health",
		})
		if int(reqRes["status"].(float64)) != 200 {
			t.Fatalf("es inspector request unexpected: %+v", reqRes)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		// Compact to snapshot, then add an incremental WAL doc, then restart.
		env.inspect(t, "es", "compact", nil)
		st, _, _, raw := esHTTP(t, client, http.MethodPut, base+"/catalog/_doc/post-compact", `{"title":"WAL durability check","category":"ops","brand":"MidBox","price":120,"in_stock":true}`)
		if st != http.StatusCreated {
			t.Fatalf("put post-compact doc failed: %d %s", st, raw)
		}

		addr = env.restartService(t, "es")
		base = "http://" + addr

		// Snapshot doc p4 survives
		st, _, m, _ := esHTTP(t, client, http.MethodGet, base+"/catalog/_doc/p4", "")
		if st != http.StatusOK || m["found"] != true {
			t.Fatalf("snapshot doc p4 lost after restart: %d %+v", st, m)
		}
		// Incremental WAL doc survives and is searchable
		st, _, m, raw = esHTTP(t, client, http.MethodPost, base+"/catalog/_search", `{"query":{"match":{"title":"durability"}}}`)
		if st != http.StatusOK {
			t.Fatalf("post-restart search failed: %d %s", st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "post-compact" {
			t.Fatalf("WAL doc lost after restart: %+v", hits)
		}
	})
}
