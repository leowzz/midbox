package es

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestAggregations_UpgradesAndUnknownValidation(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	st, _, _, raw := httpJSON(t, http.MethodPut, base+"/metrics", `{
		"mappings": {
			"properties": {
				"service": {"type": "keyword"},
				"env": {"type": "keyword"},
				"latency": {"type": "double"},
				"ts": {"type": "date"},
				"msg": {"type": "text"}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("create metrics index failed: %d %s", st, raw)
	}

	now := time.Now().UTC().Truncate(time.Second)
	recentTS := now.Add(-2 * 24 * time.Hour).Format(time.RFC3339)
	oldTS := now.Add(-20 * 24 * time.Hour).Format(time.RFC3339)

	bulk := strings.Join([]string{
		`{"index":{"_id":"m1"}}`,
		`{"service":"api","env":"prod","latency":10,"ts":"2026-03-01T01:15:00Z","msg":"ok fast"}`,
		`{"index":{"_id":"m2"}}`,
		`{"service":"api","env":"prod","latency":20,"ts":"2026-03-01T01:45:00Z","msg":"ok normal"}`,
		`{"index":{"_id":"m3"}}`,
		`{"service":"api","env":"staging","latency":30,"ts":"2026-03-03T02:10:00Z","msg":"warn slow"}`,
		`{"index":{"_id":"m4"}}`,
		`{"service":"billing","env":"prod","latency":40,"ts":"2026-03-03T05:00:00Z","msg":"ok billing"}`,
		`{"index":{"_id":"m5"}}`,
		`{"service":"billing","env":"prod","latency":50,"ts":"2026-04-02T12:00:00Z","msg":"error timeout"}`,
		"",
	}, "\n")
	st, _, m, raw := httpJSON(t, http.MethodPost, base+"/metrics/_bulk", bulk)
	if st != http.StatusOK || m["errors"] != false {
		t.Fatalf("bulk index failed: %d %s", st, raw)
	}

	// 1. date_histogram (1d with min_doc_count: 0 gap filling, format, nested avg + top_hits)
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/metrics/_search", `{
		"size": 0,
		"query": {"range": {"ts": {"gte": "2026-03-01T00:00:00Z", "lt": "2026-03-05T00:00:00Z"}}},
		"aggs": {
			"per_day": {
				"date_histogram": {
					"field": "ts",
					"calendar_interval": "1d",
					"format": "yyyy-MM-dd",
					"min_doc_count": 0
				},
				"aggs": {
					"avg_lat": {"avg": {"field": "latency"}},
					"latest": {
						"top_hits": {
							"size": 1,
							"sort": [{"latency": "desc"}],
							"_source": ["service", "latency"]
						}
					}
				}
			},
			"per_day_nonempty": {
				"date_histogram": {
					"field": "ts",
					"interval": "1d",
					"min_doc_count": 1
				}
			},
			"per_hour": {
				"date_histogram": {
					"field": "ts",
					"fixed_interval": "1h",
					"min_doc_count": 1
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("date_histogram failed: %d %s", st, raw)
	}
	aggs := m["aggregations"].(map[string]any)
	dayBuckets := aggs["per_day"].(map[string]any)["buckets"].([]any)
	// 2026-03-01 (2), 2026-03-02 (0 gap filled!), 2026-03-03 (2)
	if len(dayBuckets) != 3 {
		t.Fatalf("expected 3 daily buckets (including 0-doc gap), got %d: %+v", len(dayBuckets), dayBuckets)
	}
	b0 := dayBuckets[0].(map[string]any)
	b1 := dayBuckets[1].(map[string]any)
	b2 := dayBuckets[2].(map[string]any)
	if b0["key_as_string"] != "2026-03-01" || int(b0["doc_count"].(float64)) != 2 {
		t.Fatalf("unexpected day bucket 0: %+v", b0)
	}
	if b1["key_as_string"] != "2026-03-02" || int(b1["doc_count"].(float64)) != 0 {
		t.Fatalf("unexpected gap day bucket 1: %+v", b1)
	}
	if b2["key_as_string"] != "2026-03-03" || int(b2["doc_count"].(float64)) != 2 {
		t.Fatalf("unexpected day bucket 2: %+v", b2)
	}
	if b0["avg_lat"].(map[string]any)["value"].(float64) != 15 {
		t.Fatalf("expected avg_lat=15 in day 0, got %+v", b0["avg_lat"])
	}
	topHits0 := b0["latest"].(map[string]any)["hits"].(map[string]any)
	if int(topHits0["total"].(map[string]any)["value"].(float64)) != 2 {
		t.Fatalf("expected top_hits total=2, got %+v", topHits0)
	}
	thList := topHits0["hits"].([]any)
	if len(thList) != 1 || thList[0].(map[string]any)["_id"] != "m2" {
		t.Fatalf("expected top_hits hit m2 (highest latency 20), got %+v", thList)
	}
	thSrc := thList[0].(map[string]any)["_source"].(map[string]any)
	if _, hasMsg := thSrc["msg"]; hasMsg {
		t.Fatalf("top_hits _source filter should exclude msg: %+v", thSrc)
	}

	nonEmpty := aggs["per_day_nonempty"].(map[string]any)["buckets"].([]any)
	if len(nonEmpty) != 2 {
		t.Fatalf("expected 2 non-empty day buckets with min_doc_count=1, got %d", len(nonEmpty))
	}
	perHour := aggs["per_hour"].(map[string]any)["buckets"].([]any)
	if len(perHour) != 3 {
		t.Fatalf("expected 3 hourly buckets (01:00, 02:00, 05:00), got %d: %+v", len(perHour), perHour)
	}

	// date_histogram 1M & 1y & 1w & 30s
	for _, iv := range []string{"1s", "30s", "1m", "5m", "1h", "1d", "1w", "1M", "1y"} {
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/metrics/_search", fmt.Sprintf(`{
			"size": 0,
			"aggs": {"dh": {"date_histogram": {"field": "ts", "interval": %q, "min_doc_count": 1}}}
		}`, iv))
		if st != http.StatusOK {
			t.Fatalf("date_histogram interval=%s failed: %d %s", iv, st, raw)
		}
		b := m["aggregations"].(map[string]any)["dh"].(map[string]any)["buckets"].([]any)
		if len(b) == 0 {
			t.Fatalf("date_histogram interval=%s returned 0 buckets", iv)
		}
		if iv == "1M" && len(b) != 2 {
			t.Fatalf("expected 2 monthly buckets (Mar & Apr), got %d: %+v", len(b), b)
		}
		if iv == "1y" && len(b) != 1 {
			t.Fatalf("expected 1 yearly bucket (2026), got %d: %+v", len(b), b)
		}
	}

	// 2. date_range (ISO + date math now-7d + nested sub-agg)
	_, _, _, _ = httpJSON(t, http.MethodPut, base+"/events/_doc/e1", fmt.Sprintf(`{"ts":%q,"val":10}`, recentTS))
	_, _, _, _ = httpJSON(t, http.MethodPut, base+"/events/_doc/e2", fmt.Sprintf(`{"ts":%q,"val":30}`, oldTS))

	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/events/_search", `{
		"size": 0,
		"aggs": {
			"age": {
				"date_range": {
					"field": "ts",
					"format": "yyyy-MM-dd",
					"ranges": [
						{"key": "older", "to": "now-7d"},
						{"key": "last_7d", "from": "now-7d", "to": "now+1h"}
					]
				},
				"aggs": {
					"sum_val": {"sum": {"field": "val"}}
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("date_range failed: %d %s", st, raw)
	}
	drBuckets := m["aggregations"].(map[string]any)["age"].(map[string]any)["buckets"].([]any)
	if len(drBuckets) != 2 {
		t.Fatalf("expected 2 date_range buckets, got %d", len(drBuckets))
	}
	olderB := drBuckets[0].(map[string]any)
	recentB := drBuckets[1].(map[string]any)
	if olderB["key"] != "older" || int(olderB["doc_count"].(float64)) != 1 || olderB["to_as_string"] == "" {
		t.Fatalf("unexpected older bucket: %+v", olderB)
	}
	if recentB["key"] != "last_7d" || int(recentB["doc_count"].(float64)) != 1 || recentB["from_as_string"] == "" || recentB["to_as_string"] == "" {
		t.Fatalf("unexpected last_7d bucket: %+v", recentB)
	}
	if recentB["sum_val"].(map[string]any)["value"].(float64) != 10 {
		t.Fatalf("expected sum_val=10 in last_7d, got %+v", recentB["sum_val"])
	}

	// 3. filter, filters (map & array), extended_stats, percentiles, top-level top_hits
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/metrics/_search", `{
		"size": 0,
		"aggs": {
			"prod_only": {
				"filter": {"term": {"env": "prod"}},
				"aggs": {
					"avg_lat": {"avg": {"field": "latency"}}
				}
			},
			"by_service_map": {
				"filters": {
					"other_bucket": true,
					"other_bucket_key": "other",
					"filters": {
						"api_prod": {"bool": {"filter": [{"term": {"service": "api"}}, {"term": {"env": "prod"}}]}},
						"billing_all": {"term": {"service": "billing"}}
					}
				},
				"aggs": {
					"max_lat": {"max": {"field": "latency"}}
				}
			},
			"by_service_arr": {
				"filters": {
					"filters": [
						{"term": {"service": "api"}},
						{"term": {"service": "billing"}}
					]
				}
			},
			"lat_ext": {"extended_stats": {"field": "latency"}},
			"lat_pct_default": {"percentiles": {"field": "latency"}},
			"lat_pct_custom": {"percentiles": {"field": "latency", "percents": [50, 90, 99.5]}},
			"top_two": {
				"top_hits": {
					"from": 1,
					"size": 2,
					"sort": [{"latency": "asc"}]
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("combined aggs failed: %d %s", st, raw)
	}
	aggs = m["aggregations"].(map[string]any)

	// filter
	prodOnly := aggs["prod_only"].(map[string]any)
	if int(prodOnly["doc_count"].(float64)) != 4 {
		t.Fatalf("expected prod_only doc_count=4, got %+v", prodOnly)
	}
	if prodOnly["avg_lat"].(map[string]any)["value"].(float64) != 30 {
		t.Fatalf("expected prod_only avg_lat=30 ((10+20+40+50)/4), got %+v", prodOnly["avg_lat"])
	}

	// filters (named map + other_bucket)
	fMap := aggs["by_service_map"].(map[string]any)["buckets"].(map[string]any)
	if int(fMap["api_prod"].(map[string]any)["doc_count"].(float64)) != 2 ||
		fMap["api_prod"].(map[string]any)["max_lat"].(map[string]any)["value"].(float64) != 20 {
		t.Fatalf("unexpected api_prod bucket: %+v", fMap["api_prod"])
	}
	if int(fMap["billing_all"].(map[string]any)["doc_count"].(float64)) != 2 {
		t.Fatalf("unexpected billing_all bucket: %+v", fMap["billing_all"])
	}
	if int(fMap["other"].(map[string]any)["doc_count"].(float64)) != 1 {
		t.Fatalf("expected other_bucket doc_count=1 (m3 staging), got %+v", fMap["other"])
	}

	// filters (array)
	fArr := aggs["by_service_arr"].(map[string]any)["buckets"].([]any)
	if len(fArr) != 2 || int(fArr[0].(map[string]any)["doc_count"].(float64)) != 3 || int(fArr[1].(map[string]any)["doc_count"].(float64)) != 2 {
		t.Fatalf("unexpected array filters buckets: %+v", fArr)
	}

	// extended_stats on [10, 20, 30, 40, 50]: count=5, min=10, max=50, avg=30, sum=150, sum_sq=5500, var=200, std=sqrt(200)
	ext := aggs["lat_ext"].(map[string]any)
	expectedStd := math.Sqrt(200)
	if int(ext["count"].(float64)) != 5 ||
		ext["min"].(float64) != 10 ||
		ext["max"].(float64) != 50 ||
		ext["avg"].(float64) != 30 ||
		ext["sum"].(float64) != 150 ||
		ext["sum_of_squares"].(float64) != 5500 ||
		!almostEqual(ext["variance"].(float64), 200, 1e-6) ||
		!almostEqual(ext["std_deviation"].(float64), expectedStd, 1e-6) {
		t.Fatalf("unexpected extended_stats: %+v", ext)
	}
	bounds := ext["std_deviation_bounds"].(map[string]any)
	if !almostEqual(bounds["upper"].(float64), 30+2*expectedStd, 1e-6) ||
		!almostEqual(bounds["lower"].(float64), 30-2*expectedStd, 1e-6) {
		t.Fatalf("unexpected std_deviation_bounds: %+v", bounds)
	}

	// percentiles default & custom
	pctDef := aggs["lat_pct_default"].(map[string]any)["values"].(map[string]any)
	for _, k := range []string{"1.0", "5.0", "25.0", "50.0", "75.0", "95.0", "99.0"} {
		if _, ok := pctDef[k]; !ok {
			t.Fatalf("missing default percentile key %q in %+v", k, pctDef)
		}
	}
	if !almostEqual(pctDef["50.0"].(float64), 30, 1e-6) || !almostEqual(pctDef["25.0"].(float64), 20, 1e-6) || !almostEqual(pctDef["75.0"].(float64), 40, 1e-6) {
		t.Fatalf("unexpected default percentile values: %+v", pctDef)
	}
	pctCust := aggs["lat_pct_custom"].(map[string]any)["values"].(map[string]any)
	if !almostEqual(pctCust["50.0"].(float64), 30, 1e-6) || !almostEqual(pctCust["90.0"].(float64), 46, 1e-6) || !almostEqual(pctCust["99.5"].(float64), 49.8, 1e-6) {
		t.Fatalf("unexpected custom percentile values: %+v", pctCust)
	}

	// top-level top_hits (from: 1, size: 2, sort asc -> m2, m3)
	topTwo := aggs["top_two"].(map[string]any)["hits"].(map[string]any)["hits"].([]any)
	if len(topTwo) != 2 || topTwo[0].(map[string]any)["_id"] != "m2" || topTwo[1].(map[string]any)["_id"] != "m3" {
		t.Fatalf("unexpected top_two hits: %+v", topTwo)
	}

	// 4. Unknown aggregation MUST return 400 parsing_exception (top-level, nested, and 0-hit query)
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"top_level", `{"size":0,"aggs":{"bad":{"totally_unknown":{"field":"latency"}}}}`, "unknown aggregation [totally_unknown]"},
		{"nested_sub_agg", `{"size":0,"aggs":{"by_svc":{"terms":{"field":"service"},"aggs":{"bad":{"bogus_metric":{"field":"latency"}}}}}}`, "unknown aggregation [bogus_metric]"},
		{"zero_hits_still_validates", `{"size":0,"query":{"term":{"service":"nonexistent"}},"aggs":{"bad":{"magic_agg":{"field":"latency"}}}}`, "unknown aggregation [magic_agg]"},
	} {
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/metrics/_search", tc.body)
		if st != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got %d %s", tc.name, st, raw)
		}
		errObj := m["error"].(map[string]any)
		if errObj["type"] != "parsing_exception" || !strings.Contains(errObj["reason"].(string), tc.want) {
			t.Fatalf("%s: unexpected error payload: %+v", tc.name, m)
		}
	}
}

func TestEndpoints_MSearch_SearchAfter_Scroll_UpdateByQuery_Reindex_Analyze_Settings(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	// Seed two indices
	st, _, _, raw := httpJSON(t, http.MethodPut, base+"/items", `{
		"mappings": {"properties": {"name": {"type": "text"}, "cat": {"type": "keyword"}, "price": {"type": "long"}}}
	}`)
	if st != http.StatusOK {
		t.Fatalf("create items failed: %d %s", st, raw)
	}
	bulk := strings.Join([]string{
		`{"index":{"_index":"items","_id":"i1"}}`, `{"name":"Alpha item","cat":"a","price":10}`,
		`{"index":{"_index":"items","_id":"i2"}}`, `{"name":"Beta item","cat":"a","price":20}`,
		`{"index":{"_index":"items","_id":"i3"}}`, `{"name":"Gamma item","cat":"b","price":20}`,
		`{"index":{"_index":"items","_id":"i4"}}`, `{"name":"Delta item","cat":"b","price":30}`,
		`{"index":{"_index":"items","_id":"i5"}}`, `{"name":"Epsilon item","cat":"c","price":40}`,
		`{"index":{"_index":"other","_id":"o1"}}`, `{"name":"Other index doc","cat":"z","price":99}`,
		"",
	}, "\n")
	st, _, m, raw := httpJSON(t, http.MethodPost, base+"/_bulk", bulk)
	if st != http.StatusOK || m["errors"] != false {
		t.Fatalf("bulk failed: %d %s", st, raw)
	}

	// 1. POST /_msearch and POST /{index}/_msearch (including partial error in batch)
	msearchBody := strings.Join([]string{
		`{"index":"items"}`,
		`{"query":{"term":{"cat":"a"}}}`,
		`{"index":"other"}`,
		`{"query":{"match_all":{}}}`,
		`{"index":"items"}`,
		`{"aggs":{"bad":{"nonexistent_agg":{"field":"price"}}}}`,
		"",
	}, "\n")
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_msearch", msearchBody)
	if st != http.StatusOK {
		t.Fatalf("POST /_msearch failed: %d %s", st, raw)
	}
	responses := m["responses"].([]any)
	if len(responses) != 3 {
		t.Fatalf("expected 3 msearch responses, got %d: %s", len(responses), raw)
	}
	r0 := responses[0].(map[string]any)
	r1 := responses[1].(map[string]any)
	r2 := responses[2].(map[string]any)
	if int(r0["status"].(float64)) != 200 || int(r0["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64)) != 2 {
		t.Fatalf("unexpected msearch response[0]: %+v", r0)
	}
	if int(r1["status"].(float64)) != 200 || int(r1["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64)) != 1 {
		t.Fatalf("unexpected msearch response[1]: %+v", r1)
	}
	if int(r2["status"].(float64)) != 400 || r2["error"].(map[string]any)["type"] != "parsing_exception" {
		t.Fatalf("expected 400 parsing_exception in msearch response[2], got %+v", r2)
	}

	// Index-scoped /items/_msearch with empty header {}
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_msearch", "{}\n{\"query\":{\"term\":{\"cat\":\"b\"}}}\n")
	if st != http.StatusOK {
		t.Fatalf("POST /items/_msearch failed: %d %s", st, raw)
	}
	if int(m["responses"].([]any)[0].(map[string]any)["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64)) != 2 {
		t.Fatalf("unexpected /items/_msearch result: %s", raw)
	}

	// 2. search_after + always emit sort when sort is specified (including _score)
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_search", `{"sort":[{"_score":"desc"}],"size":2}`)
	if st != http.StatusOK {
		t.Fatalf("sort by _score failed: %d %s", st, raw)
	}
	firstHit := m["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)
	if _, hasSort := firstHit["sort"]; !hasSort {
		t.Fatalf("expected sort array on hit when sort is explicitly specified: %+v", firstHit)
	}

	// Paginate all 5 items in pages of 2 using search_after
	var collected []string
	var cursor []any
	for page := 0; page < 5; page++ {
		reqBody := `{"size":2,"sort":[{"price":"asc"},{"_id":"asc"}]}`
		if cursor != nil {
			reqBody = fmt.Sprintf(`{"size":2,"sort":[{"price":"asc"},{"_id":"asc"}],"search_after":[%v,%q]}`, cursor[0], cursor[1])
		}
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_search", reqBody)
		if st != http.StatusOK {
			t.Fatalf("search_after page %d failed: %d %s", page, st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) == 0 {
			break
		}
		for _, h := range hits {
			hm := h.(map[string]any)
			collected = append(collected, hm["_id"].(string))
		}
		cursor = hits[len(hits)-1].(map[string]any)["sort"].([]any)
	}
	wantOrder := []string{"i1", "i2", "i3", "i4", "i5"}
	if strings.Join(collected, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("search_after pagination mismatch: got %v, want %v", collected, wantOrder)
	}

	// Invalid search_after (from > 0) -> 400
	st, _, _, _ = httpJSON(t, http.MethodPost, base+"/items/_search", `{"from":1,"sort":[{"price":"asc"}],"search_after":[10]}`)
	if st != http.StatusBadRequest {
		t.Fatalf("expected 400 for search_after with from>0, got %d", st)
	}

	// 3. _scroll lifecycle: init -> next batches -> clear -> 404 after clear
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_search?scroll=1m", `{"size":2,"sort":[{"price":"asc"},{"_id":"asc"}]}`)
	if st != http.StatusOK {
		t.Fatalf("scroll init failed: %d %s", st, raw)
	}
	scrollID, _ := m["_scroll_id"].(string)
	if scrollID == "" {
		t.Fatalf("expected _scroll_id in scroll init response: %s", raw)
	}
	var scrolled []string
	for _, h := range m["hits"].(map[string]any)["hits"].([]any) {
		scrolled = append(scrolled, h.(map[string]any)["_id"].(string))
	}
	for round := 0; round < 5; round++ {
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, scrollID))
		if st != http.StatusOK {
			t.Fatalf("scroll next round %d failed: %d %s", round, st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) == 0 {
			break
		}
		for _, h := range hits {
			scrolled = append(scrolled, h.(map[string]any)["_id"].(string))
		}
	}
	if strings.Join(scrolled, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("scroll collected %v, want %v", scrolled, wantOrder)
	}
	// Clear via DELETE /_search/scroll/{id}
	st, _, m, raw = httpJSON(t, http.MethodDelete, base+"/_search/scroll/"+scrollID, "")
	if st != http.StatusOK || m["succeeded"] != true || int(m["num_freed"].(float64)) != 1 {
		t.Fatalf("DELETE /_search/scroll/{id} failed: %d %s", st, raw)
	}
	// Subsequent scroll call must return 404 search_context_missing_exception
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_search/scroll", fmt.Sprintf(`{"scroll":"1m","scroll_id":%q}`, scrollID))
	if st != http.StatusNotFound || m["error"].(map[string]any)["type"] != "search_context_missing_exception" {
		t.Fatalf("expected 404 after scroll clear, got %d %s", st, raw)
	}

	// Clear via DELETE /_search/scroll with JSON body
	st, _, m, _ = httpJSON(t, http.MethodPost, base+"/items/_search?scroll=1m", `{"size":1}`)
	sid2 := m["_scroll_id"].(string)
	st, _, m, raw = httpJSON(t, http.MethodDelete, base+"/_search/scroll", fmt.Sprintf(`{"scroll_id":[%q]}`, sid2))
	if st != http.StatusOK || int(m["num_freed"].(float64)) != 1 {
		t.Fatalf("DELETE /_search/scroll body failed: %d %s", st, raw)
	}

	// 4. POST /{index}/_update_by_query (doc merge + script rejection)
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_update_by_query", `{
		"query": {"term": {"cat": "a"}},
		"doc": {"status": "promoted", "discount": 5}
	}`)
	if st != http.StatusOK || int(m["total"].(float64)) != 2 || int(m["updated"].(float64)) != 2 {
		t.Fatalf("_update_by_query failed: %d %s", st, raw)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_source/i1", "")
	if m["status"] != "promoted" || int(m["discount"].(float64)) != 5 || m["name"] != "Alpha item" {
		t.Fatalf("i1 not merged properly after _update_by_query: %+v", m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base+"/items/_source/i4", "")
	if _, hasStatus := m["status"]; hasStatus {
		t.Fatalf("non-matching i4 should not have been updated: %+v", m)
	}
	// Script must return 400 illegal_argument_exception
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/items/_update_by_query", `{
		"query": {"match_all": {}},
		"script": {"source": "ctx._source.price += 1", "lang": "painless"}
	}`)
	if st != http.StatusBadRequest || m["error"].(map[string]any)["type"] != "illegal_argument_exception" {
		t.Fatalf("expected 400 illegal_argument_exception for script in _update_by_query, got %d %s", st, raw)
	}

	// 5. POST /_reindex (with source.query, size, and op_type: create)
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_reindex", `{
		"source": {"index": "items", "query": {"range": {"price": {"gte": 20}}}, "size": 3},
		"dest": {"index": "items_v2", "op_type": "create"}
	}`)
	if st != http.StatusOK || int(m["total"].(float64)) != 3 || int(m["created"].(float64)) != 3 || int(m["updated"].(float64)) != 0 {
		t.Fatalf("_reindex failed: %d %s", st, raw)
	}
	// Re-run with op_type: create and default conflicts (abort) -> 409 conflict
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_reindex", `{
		"source": {"index": "items", "query": {"range": {"price": {"gte": 20}}}},
		"dest": {"index": "items_v2", "op_type": "create"}
	}`)
	if st != http.StatusConflict || int(m["version_conflicts"].(float64)) < 1 {
		t.Fatalf("expected 409 conflict on duplicate op_type=create reindex, got %d %s", st, raw)
	}
	// Re-run with op_type: create and conflicts: proceed -> 200 with 1 newly created (i5) and 3 conflicts
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_reindex", `{
		"source": {"index": "items", "query": {"range": {"price": {"gte": 20}}}},
		"dest": {"index": "items_v2", "op_type": "create"},
		"conflicts": "proceed"
	}`)
	if st != http.StatusOK || int(m["created"].(float64)) != 1 || int(m["version_conflicts"].(float64)) != 3 {
		t.Fatalf("expected 1 created and 3 conflicts on proceed reindex, got %d %s", st, raw)
	}

	// 6. GET & POST /_analyze and /{index}/_analyze
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/_analyze", `{"text":"Hello Search 搜索引擎"}`)
	if st != http.StatusOK {
		t.Fatalf("POST /_analyze failed: %d %s", st, raw)
	}
	toks := m["tokens"].([]any)
	if len(toks) < 4 {
		t.Fatalf("expected >= 4 tokens from English+CJK analyze, got %+v", toks)
	}
	t0 := toks[0].(map[string]any)
	if t0["token"] != "hello" || int(t0["start_offset"].(float64)) != 0 || int(t0["end_offset"].(float64)) != 5 || int(t0["position"].(float64)) != 0 {
		t.Fatalf("unexpected first analyze token: %+v", t0)
	}
	// GET with query param on index-scoped endpoint
	st, _, m, raw = httpJSON(t, http.MethodGet, base+"/items/_analyze?text=Fast+Go_Engine", "")
	if st != http.StatusOK || len(m["tokens"].([]any)) != 3 {
		t.Fatalf("GET /items/_analyze failed: %d %s", st, raw)
	}
	// Nonexistent index -> 404
	st, _, _, _ = httpJSON(t, http.MethodPost, base+"/no_such_idx/_analyze", `{"text":"abc"}`)
	if st != http.StatusNotFound {
		t.Fatalf("expected 404 for nonexistent index _analyze, got %d", st)
	}

	// 7. PUT /{index}/_settings
	st, _, m, raw = httpJSON(t, http.MethodPut, base+"/items/_settings", `{
		"index": {"refresh_interval": "5s", "max_result_window": 50000},
		"index.number_of_replicas": "1"
	}`)
	if st != http.StatusOK || m["acknowledged"] != true {
		t.Fatalf("PUT /items/_settings failed: %d %s", st, raw)
	}
	st, _, m, raw = httpJSON(t, http.MethodGet, base+"/items/_settings", "")
	if st != http.StatusOK {
		t.Fatalf("GET /items/_settings failed: %d %s", st, raw)
	}
	idxSettings := m["items"].(map[string]any)["settings"].(map[string]any)["index"].(map[string]any)
	if idxSettings["refresh_interval"] != "5s" || idxSettings["number_of_replicas"] != "1" || int(idxSettings["max_result_window"].(float64)) != 50000 {
		t.Fatalf("merged settings not reflected: %+v", idxSettings)
	}
}

func TestScrollBackgroundTTLCleanup(t *testing.T) {
	eng, err := OpenEngine("", "scroll-ttl", true, 10, "no")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	_, _, _, _, _, err = eng.IndexDoc("docs", "d1", []byte(`{"title":"hello"}`), false)
	if err != nil {
		t.Fatal(err)
	}

	// Create a scroll with a very short TTL and verify expiration + purge.
	resp, err := eng.SearchScrollInit("docs", SearchRequest{}, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	sid := resp["_scroll_id"].(string)
	if eng.ActiveScrollCount() != 1 {
		t.Fatalf("expected 1 active scroll, got %d", eng.ActiveScrollCount())
	}

	time.Sleep(50 * time.Millisecond)

	// Calling purgeExpiredScrolls (same helper used by background ticker) removes expired entry.
	if removed := eng.purgeExpiredScrolls(time.Now()); removed != 1 {
		t.Fatalf("expected 1 expired scroll purged, got %d", removed)
	}
	if eng.ActiveScrollCount() != 0 {
		t.Fatalf("expected 0 active scrolls after purge, got %d", eng.ActiveScrollCount())
	}
	if _, err := eng.SearchScrollNext(sid, time.Minute); err == nil {
		t.Fatalf("expected error for expired scroll %s", sid)
	}
}

func TestQueryDSL_Fuzzy_SimpleQueryString_Nested(t *testing.T) {
	svc, base := startTestService(t, t.TempDir(), nil)
	defer func() { _ = svc.Stop(context.Background()) }()

	// 1. Fuzzy + simple_query_string dataset
	st, _, _, raw := httpJSON(t, http.MethodPut, base+"/catalog", `{
		"mappings": {
			"properties": {
				"title": {"type": "text"},
				"body": {"type": "text"},
				"brand": {"type": "keyword"}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("create catalog failed: %d %s", st, raw)
	}
	bulk := strings.Join([]string{
		`{"index":{"_id":"c1"}}`, `{"title":"Mechanical Keyboard Pro","body":"Fast embedded search engine in Go","brand":"KeyForge"}`,
		`{"index":{"_id":"c2"}}`, `{"title":"Wireless Silent Mouse","body":"Ergonomic wireless mouse for desktop","brand":"KeyForge"}`,
		`{"index":{"_id":"c3"}}`, `{"title":"Rust Search Runtime","body":"Embedded search runtime written in Rust","brand":"FerrisLab"}`,
		"",
	}, "\n")
	st, _, m, raw := httpJSON(t, http.MethodPost, base+"/catalog/_bulk", bulk)
	if st != http.StatusOK || m["errors"] != false {
		t.Fatalf("bulk catalog failed: %d %s", st, raw)
	}

	// Top-level fuzzy: shorthand, explicit fuzziness=1, AUTO, transposition ("saerch" -> "search"), keyword field
	for _, tc := range []struct {
		name    string
		query   string
		wantIDs []string
	}{
		{"fuzzy_shorthand", `{"fuzzy":{"title":"keybord"}}`, []string{"c1"}},
		{"fuzzy_object_auto", `{"fuzzy":{"body":{"value":"saerch","fuzziness":"AUTO"}}}`, []string{"c1", "c3"}},
		{"fuzzy_dist_1_match", `{"fuzzy":{"title":{"value":"keybord","fuzziness":1}}}`, []string{"c1"}},
		{"fuzzy_dist_1_miss", `{"fuzzy":{"title":{"value":"kxybxard","fuzziness":1}}}`, nil},
		{"fuzzy_dist_2_match", `{"fuzzy":{"title":{"value":"kxybxard","fuzziness":2}}}`, []string{"c1"}},
		{"fuzzy_keyword", `{"fuzzy":{"brand":{"value":"KeyForgg","fuzziness":1}}}`, []string{"c1", "c2"}},
	} {
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/catalog/_search", `{"query":`+tc.query+`}`)
		if st != http.StatusOK {
			t.Fatalf("%s failed: %d %s", tc.name, st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != len(tc.wantIDs) {
			t.Fatalf("%s: expected %d hits (%v), got %d: %s", tc.name, len(tc.wantIDs), tc.wantIDs, len(hits), raw)
		}
	}

	// simple_query_string: +, -, |, "phrase", prefix*, default_operator
	for _, tc := range []struct {
		name      string
		queryJSON string
		wantCount int
		wantID    string
	}{
		{
			"required_and_not",
			`{"simple_query_string":{"query":"+search -rust","fields":["title","body"]}}`,
			1, "c1",
		},
		{
			"binary_or_with_default_and",
			`{"simple_query_string":{"query":"keyboard | mouse","fields":["title"],"default_operator":"AND"}}`,
			2, "",
		},
		{
			"phrase_and_not",
			`{"simple_query_string":{"query":"\"embedded search\" -go","fields":["body"]}}`,
			1, "c3",
		},
		{
			"prefix_wildcard",
			`{"simple_query_string":{"query":"key* -mouse","fields":["title","brand"]}}`,
			1, "c1",
		},
		{
			"binary_plus_operator",
			`{"simple_query_string":{"query":"embedded + rust","fields":["title","body"],"default_operator":"OR"}}`,
			1, "c3",
		},
		{
			"default_operator_and",
			`{"simple_query_string":{"query":"wireless mouse","fields":["title","body"],"default_operator":"AND"}}`,
			1, "c2",
		},
	} {
		st, _, m, raw = httpJSON(t, http.MethodPost, base+"/catalog/_search", `{"query":`+tc.queryJSON+`}`)
		if st != http.StatusOK {
			t.Fatalf("%s failed: %d %s", tc.name, st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != tc.wantCount {
			t.Fatalf("%s: expected %d hits, got %d: %s", tc.name, tc.wantCount, len(hits), raw)
		}
		if tc.wantID != "" && hits[0].(map[string]any)["_id"] != tc.wantID {
			t.Fatalf("%s: expected hit %q, got %+v", tc.name, tc.wantID, hits[0])
		}
	}

	// 2. Lightweight nested query: prevent cross-object false matches!
	st, _, _, raw = httpJSON(t, http.MethodPut, base+"/orders", `{
		"mappings": {
			"properties": {
				"customer": {"type": "keyword"},
				"items": {
					"type": "nested",
					"properties": {
						"color": {"type": "keyword"},
						"size": {"type": "keyword"},
						"qty": {"type": "long"}
					}
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("create orders failed: %d %s", st, raw)
	}
	orderBulk := strings.Join([]string{
		// o1 has red+S and blue+L: must NOT match nested (color=red AND size=L)!
		`{"index":{"_id":"o1"}}`, `{"customer":"alice","items":[{"color":"red","size":"S","qty":1},{"color":"blue","size":"L","qty":5}]}`,
		// o2 has red+L: MUST match nested (color=red AND size=L)!
		`{"index":{"_id":"o2"}}`, `{"customer":"bob","items":[{"color":"green","size":"M","qty":2},{"color":"red","size":"L","qty":3}]}`,
		// o3 has no red+L
		`{"index":{"_id":"o3"}}`, `{"customer":"carol","items":[{"color":"blue","size":"S","qty":10}]}`,
		"",
	}, "\n")
	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/orders/_bulk", orderBulk)
	if st != http.StatusOK || m["errors"] != false {
		t.Fatalf("bulk orders failed: %d %s", st, raw)
	}

	st, _, m, raw = httpJSON(t, http.MethodPost, base+"/orders/_search", `{
		"query": {
			"nested": {
				"path": "items",
				"query": {
					"bool": {
						"must": [
							{"term": {"items.color": "red"}},
							{"term": {"items.size": "L"}}
						]
					}
				}
			}
		}
	}`)
	if st != http.StatusOK {
		t.Fatalf("nested query failed: %d %s", st, raw)
	}
	hits := m["hits"].(map[string]any)["hits"].([]any)
	if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "o2" {
		t.Fatalf("expected ONLY o2 for nested color=red AND size=L (not o1 cross-match), got %+v", hits)
	}

	// Nested query with range inside bool + concurrent reads/writes race check
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			st, _, m, raw := httpJSON(t, http.MethodPost, base+"/orders/_search", `{
				"query": {
					"nested": {
						"path": "items",
						"query": {
							"bool": {
								"must": [
									{"term": {"items.color": "blue"}},
									{"range": {"items.qty": {"gte": 5}}}
								]
							}
						}
					}
				}
			}`)
			if st != http.StatusOK {
				t.Errorf("concurrent nested search failed: %d %s", st, raw)
				return
			}
			if int(m["hits"].(map[string]any)["total"].(map[string]any)["value"].(float64)) < 2 {
				t.Errorf("expected >= 2 hits for blue qty>=5, got %+v", m)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			_, _, _, _ = httpJSON(t, http.MethodPut, base+fmt.Sprintf("/orders/_doc/conc-%d", i),
				`{"customer":"dave","items":[{"color":"yellow","size":"XL","qty":1}]}`)
		}
	}()
	wg.Wait()
}

func TestWALPersistence_Settings_UpdateByQuery_Reindex(t *testing.T) {
	dir := t.TempDir()
	svc, base := startTestService(t, dir, map[string]any{"fsync": "always"})

	// Create index, update settings, index docs, update_by_query, reindex
	st, _, _, raw := httpJSON(t, http.MethodPut, base+"/src", `{"mappings":{"properties":{"tag":{"type":"keyword"}}}}`)
	if st != http.StatusOK {
		t.Fatalf("create src failed: %d %s", st, raw)
	}
	st, _, _, raw = httpJSON(t, http.MethodPut, base+"/src/_settings", `{"index":{"refresh_interval":"10s"}}`)
	if st != http.StatusOK {
		t.Fatalf("put settings failed: %d %s", st, raw)
	}
	_, _, _, _ = httpJSON(t, http.MethodPut, base+"/src/_doc/1", `{"tag":"v1","n":1}`)
	_, _, _, _ = httpJSON(t, http.MethodPut, base+"/src/_doc/2", `{"tag":"v1","n":2}`)

	st, _, _, raw = httpJSON(t, http.MethodPost, base+"/src/_update_by_query", `{"query":{"term":{"tag":"v1"}},"doc":{"migrated":true}}`)
	if st != http.StatusOK {
		t.Fatalf("update_by_query failed: %d %s", st, raw)
	}
	st, _, _, raw = httpJSON(t, http.MethodPost, base+"/_reindex", `{"source":{"index":"src"},"dest":{"index":"dst"}}`)
	if st != http.StatusOK {
		t.Fatalf("reindex failed: %d %s", st, raw)
	}

	// Restart #1: verify WAL replay preserves settings, update_by_query, and reindex
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop #1: %v", err)
	}
	svc2, base2 := startTestService(t, dir, map[string]any{"fsync": "always"})

	st, _, m, _ := httpJSON(t, http.MethodGet, base2+"/src/_settings", "")
	if st != http.StatusOK || m["src"].(map[string]any)["settings"].(map[string]any)["index"].(map[string]any)["refresh_interval"] != "10s" {
		t.Fatalf("refresh_interval lost after WAL replay: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base2+"/dst/_source/1", "")
	if st != http.StatusOK || m["migrated"] != true {
		t.Fatalf("reindexed + updated doc lost after WAL replay: %d %+v", st, m)
	}

	// Compact to snapshot, update settings again, Restart #2
	if _, err := svc2.Inspect(context.Background(), "compact", nil); err != nil {
		t.Fatalf("compact failed: %v", err)
	}
	st, _, _, _ = httpJSON(t, http.MethodPut, base2+"/dst/_settings", `{"refresh_interval":"30s"}`)
	if st != http.StatusOK {
		t.Fatalf("put settings post-compact failed: %d", st)
	}
	if err := svc2.Stop(context.Background()); err != nil {
		t.Fatalf("stop #2: %v", err)
	}

	svc3, base3 := startTestService(t, dir, nil)
	defer func() { _ = svc3.Stop(context.Background()) }()

	st, _, m, _ = httpJSON(t, http.MethodGet, base3+"/src/_settings", "")
	if st != http.StatusOK || m["src"].(map[string]any)["settings"].(map[string]any)["index"].(map[string]any)["refresh_interval"] != "10s" {
		t.Fatalf("snapshot settings lost after restart #2: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base3+"/dst/_settings", "")
	if st != http.StatusOK || m["dst"].(map[string]any)["settings"].(map[string]any)["index"].(map[string]any)["refresh_interval"] != "30s" {
		t.Fatalf("post-compact WAL settings lost after restart #2: %d %+v", st, m)
	}
	st, _, m, _ = httpJSON(t, http.MethodGet, base3+"/dst/_count", "")
	if st != http.StatusOK || int(m["count"].(float64)) != 2 {
		t.Fatalf("dst docs lost after snapshot restart: %d %+v", st, m)
	}
}

func TestAuditRegressions_ConcurrentSettings_CJKSimpleQuery_Precedence_ScoreSearchAfter_AggValidation(t *testing.T) {
	// 1. Concurrent CreateIndex + PutSettings with WAL enabled (must be race-free).
	t.Run("concurrent_create_index_and_put_settings", func(t *testing.T) {
		eng, err := OpenEngine(t.TempDir(), "race-settings", true, 10, "no")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = eng.Close() }()

		for i := 0; i < 40; i++ {
			name := fmt.Sprintf("idx-%d", i)
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, _ = eng.CreateIndex(name, map[string]any{"index": map[string]any{"refresh_interval": "1s"}}, nil, nil)
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < 10; j++ {
					_ = eng.PutSettings(name, map[string]any{"index": map[string]any{"refresh_interval": fmt.Sprintf("%ds", j+2)}})
				}
			}()
			wg.Wait()
		}
	})

	// 2. CJK simple_query_string with 0xA0 ('你' = E4 BD A0) and 0x85 ('全' = E5 85 A8) bytes.
	t.Run("cjk_simple_query_string", func(t *testing.T) {
		svc, base := startTestService(t, t.TempDir(), nil)
		defer func() { _ = svc.Stop(context.Background()) }()

		_, _, _, _ = httpJSON(t, http.MethodPut, base+"/cjk/_doc/1", `{"title":"你好，分布式全文搜索引擎"}`)
		_, _, _, _ = httpJSON(t, http.MethodPut, base+"/cjk/_doc/2", `{"title":"数据库与缓存系统"}`)

		st, _, m, raw := httpJSON(t, http.MethodPost, base+"/cjk/_search", `{
			"query": {
				"simple_query_string": {
					"query": "+你好 +全文",
					"fields": ["title"]
				}
			}
		}`)
		if st != http.StatusOK {
			t.Fatalf("CJK simple_query_string failed: %d %s", st, raw)
		}
		hits := m["hits"].(map[string]any)["hits"].([]any)
		if len(hits) != 1 || hits[0].(map[string]any)["_id"] != "1" {
			t.Fatalf("expected doc 1 for CJK '+你好 +全文', got %+v", hits)
		}
	})

	// 3. simple_query_string precedence mixing AND/+ and | (a b | c, a + b | c, a (b | c)).
	t.Run("simple_query_string_precedence", func(t *testing.T) {
		svc, base := startTestService(t, t.TempDir(), nil)
		defer func() { _ = svc.Stop(context.Background()) }()

		bulk := strings.Join([]string{
			`{"index":{"_id":"only_a"}}`, `{"body":"alpha"}`,
			`{"index":{"_id":"only_c"}}`, `{"body":"gamma"}`,
			`{"index":{"_id":"a_and_b"}}`, `{"body":"alpha beta"}`,
			`{"index":{"_id":"a_and_c"}}`, `{"body":"alpha gamma"}`,
			"",
		}, "\n")
		st, _, m, raw := httpJSON(t, http.MethodPost, base+"/prec/_bulk", bulk)
		if st != http.StatusOK || m["errors"] != false {
			t.Fatalf("bulk failed: %d %s", st, raw)
		}

		collectIDs := func(qJSON string) map[string]bool {
			st, _, m, raw := httpJSON(t, http.MethodPost, base+"/prec/_search", `{"query":`+qJSON+`}`)
			if st != http.StatusOK {
				t.Fatalf("search %s failed: %d %s", qJSON, st, raw)
			}
			got := make(map[string]bool)
			for _, h := range m["hits"].(map[string]any)["hits"].([]any) {
				got[h.(map[string]any)["_id"].(string)] = true
			}
			return got
		}

		// default_operator=AND on "alpha beta | gamma" => (alpha AND beta) OR gamma: must NOT match only_a.
		got1 := collectIDs(`{"simple_query_string":{"query":"alpha beta | gamma","fields":["body"],"default_operator":"AND"}}`)
		if got1["only_a"] || !got1["a_and_b"] || !got1["only_c"] || !got1["a_and_c"] {
			t.Fatalf("unexpected matches for default AND 'alpha beta | gamma': %+v", got1)
		}

		// default_operator=OR on "alpha + beta | gamma" => (alpha AND beta) OR gamma: must match only_c and a_and_b, NOT only_a.
		got2 := collectIDs(`{"simple_query_string":{"query":"alpha + beta | gamma","fields":["body"],"default_operator":"OR"}}`)
		if got2["only_a"] || !got2["a_and_b"] || !got2["only_c"] || !got2["a_and_c"] {
			t.Fatalf("unexpected matches for default OR 'alpha + beta | gamma': %+v", got2)
		}

		// default_operator=AND on "alpha (beta | gamma)" => alpha AND (beta OR gamma): must match a_and_b, a_and_c only.
		got3 := collectIDs(`{"simple_query_string":{"query":"alpha (beta | gamma)","fields":["body"],"default_operator":"AND"}}`)
		if got3["only_a"] || got3["only_c"] || !got3["a_and_b"] || !got3["a_and_c"] {
			t.Fatalf("unexpected matches for default AND 'alpha (beta | gamma)': %+v", got3)
		}
	})

	// 4. search_after with _score ties within 1e-6 must not skip documents.
	t.Run("search_after_score_tie_consistency", func(t *testing.T) {
		specs := parseSortSpecs([]any{"_score", "_id"})
		matches := []matchedDoc{
			{indexName: "t", doc: &StoredDoc{ID: "z"}, score: 1.2345674},
			{indexName: "t", doc: &StoredDoc{ID: "a"}, score: 1.2345671},
		}
		sortMatches(matches, specs)
		// Rounded scores are both 1.234567, so tie-breaker _id asc puts "a" before "z".
		if matches[0].doc.ID != "a" || matches[1].doc.ID != "z" {
			t.Fatalf("expected rounded tie-break order [a, z], got [%s, %s]", matches[0].doc.ID, matches[1].doc.ID)
		}
		cursor := []any{
			extractSortDisplayValue(matches[0], specs[0]),
			extractSortDisplayValue(matches[0], specs[1]),
		}
		var nextPage []string
		for _, m := range matches {
			if compareMatchToSearchAfter(m, specs, cursor) > 0 {
				nextPage = append(nextPage, m.doc.ID)
			}
		}
		if len(nextPage) != 1 || nextPage[0] != "z" {
			t.Fatalf("search_after skipped doc on score tie: cursor=%v, nextPage=%v", cursor, nextPage)
		}
	})

	// 5. Deterministic validateAggSpecs regardless of map iteration order.
	t.Run("deterministic_agg_validation", func(t *testing.T) {
		svc, base := startTestService(t, t.TempDir(), nil)
		defer func() { _ = svc.Stop(context.Background()) }()
		_, _, _, _ = httpJSON(t, http.MethodPut, base+"/v/_doc/1", `{"x":10}`)

		for i := 0; i < 30; i++ {
			st, _, m, raw := httpJSON(t, http.MethodPost, base+"/v/_search", `{
				"size": 0,
				"aggs": {
					"mixed": {
						"avg": {"field": "x"},
						"bogus_extra": {"field": "x"}
					}
				}
			}`)
			if st != http.StatusBadRequest || m["error"].(map[string]any)["type"] != "parsing_exception" {
				t.Fatalf("iter %d: expected deterministic 400 parsing_exception for mixed valid+unknown agg, got %d %s", i, st, raw)
			}
		}

		// Multiple valid agg types in a single spec must also return 400.
		st, _, m, raw := httpJSON(t, http.MethodPost, base+"/v/_search", `{
			"size": 0,
			"aggs": {
				"two_types": {
					"avg": {"field": "x"},
					"sum": {"field": "x"}
				}
			}
		}`)
		if st != http.StatusBadRequest || m["error"].(map[string]any)["type"] != "parsing_exception" {
			t.Fatalf("expected 400 for multi-type agg spec, got %d %s", st, raw)
		}
	})

	// 6. Top-level knn must return 400 parsing_exception rather than falling back to match_all.
	t.Run("knn_rejected", func(t *testing.T) {
		svc, base := startTestService(t, t.TempDir(), nil)
		defer func() { _ = svc.Stop(context.Background()) }()
		_, _, _, _ = httpJSON(t, http.MethodPut, base+"/v/_doc/1", `{"title":"hello"}`)

		st, _, m, raw := httpJSON(t, http.MethodPost, base+"/v/_search", `{
			"knn": {"field": "vec", "query_vector": [0.1, 0.2], "k": 3, "num_candidates": 5}
		}`)
		if st != http.StatusBadRequest || m["error"].(map[string]any)["type"] != "parsing_exception" {
			t.Fatalf("expected 400 parsing_exception for knn, got %d %s", st, raw)
		}
	})
}
