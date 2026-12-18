package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
)

// --- Minimal Protobuf wire encoder helpers for testing ---

func pbAppendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func pbTag(b []byte, fieldNum, wireType int) []byte {
	return pbAppendVarint(b, uint64(fieldNum<<3|wireType))
}

func pbBytes(b []byte, fieldNum int, val []byte) []byte {
	b = pbTag(b, fieldNum, wireBytes)
	b = pbAppendVarint(b, uint64(len(val)))
	return append(b, val...)
}

func pbString(b []byte, fieldNum int, s string) []byte {
	return pbBytes(b, fieldNum, []byte(s))
}

func pbVarint(b []byte, fieldNum int, v uint64) []byte {
	b = pbTag(b, fieldNum, wireVarint)
	return pbAppendVarint(b, v)
}

func pbFixed64(b []byte, fieldNum int, v uint64) []byte {
	b = pbTag(b, fieldNum, wireFixed64)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(b, buf[:]...)
}

func pbDouble(b []byte, fieldNum int, v float64) []byte {
	return pbFixed64(b, fieldNum, math.Float64bits(v))
}

func pbKVString(k, v string) []byte {
	var av []byte
	av = pbString(av, 1, v)
	var kv []byte
	kv = pbString(kv, 1, k)
	kv = pbBytes(kv, 2, av)
	return kv
}

func pbKVInt(k string, v int64) []byte {
	var av []byte
	av = pbVarint(av, 3, uint64(v))
	var kv []byte
	kv = pbString(kv, 1, k)
	kv = pbBytes(kv, 2, av)
	return kv
}

func pbKVBool(k string, v bool) []byte {
	var av []byte
	if v {
		av = pbVarint(av, 2, 1)
	} else {
		av = pbVarint(av, 2, 0)
	}
	var kv []byte
	kv = pbString(kv, 1, k)
	kv = pbBytes(kv, 2, av)
	return kv
}

func pbKVDouble(k string, v float64) []byte {
	var av []byte
	av = pbDouble(av, 4, v)
	var kv []byte
	kv = pbString(kv, 1, k)
	kv = pbBytes(kv, 2, av)
	return kv
}

func buildSampleTracesProtobuf(traceHex, spanHex, parentHex, service, name string, startNs, endNs uint64) []byte {
	tBytes, _ := hex.DecodeString(traceHex)
	sBytes, _ := hex.DecodeString(spanHex)
	pBytes, _ := hex.DecodeString(parentHex)

	var ev []byte
	ev = pbFixed64(ev, 1, startNs+1_000_000)
	ev = pbString(ev, 2, "db.query.start")
	ev = pbBytes(ev, 3, pbKVString("sql", "SELECT 1"))

	var st []byte
	st = pbString(st, 2, "all good")
	st = pbVarint(st, 3, 1) // STATUS_CODE_OK

	var sp []byte
	sp = pbBytes(sp, 1, tBytes)
	sp = pbBytes(sp, 2, sBytes)
	if len(pBytes) > 0 {
		sp = pbBytes(sp, 4, pBytes)
	}
	sp = pbString(sp, 5, name)
	sp = pbVarint(sp, 6, 2) // SPAN_KIND_SERVER
	sp = pbFixed64(sp, 7, startNs)
	sp = pbFixed64(sp, 8, endNs)
	sp = pbBytes(sp, 9, pbKVString("http.method", "POST"))
	sp = pbBytes(sp, 9, pbKVInt("http.status_code", 200))
	sp = pbBytes(sp, 9, pbKVBool("cache.hit", true))
	sp = pbBytes(sp, 9, pbKVDouble("score", 98.5))
	sp = pbBytes(sp, 11, ev)
	sp = pbBytes(sp, 15, st)

	var scope []byte
	scope = pbString(scope, 1, "go.opentelemetry.io/test")

	var ss []byte
	ss = pbBytes(ss, 1, scope)
	ss = pbBytes(ss, 2, sp)

	var res []byte
	res = pbBytes(res, 1, pbKVString("service.name", service))

	var rs []byte
	rs = pbBytes(rs, 1, res)
	rs = pbBytes(rs, 2, ss)

	var req []byte
	req = pbBytes(req, 1, rs)
	return req
}

func buildSampleMetricsProtobuf(service string, ts uint64) []byte {
	// Gauge data point
	var gdp []byte
	gdp = pbFixed64(gdp, 3, ts)
	gdp = pbDouble(gdp, 4, 42.75)
	gdp = pbBytes(gdp, 7, pbKVString("env", "dev"))
	var gauge []byte
	gauge = pbBytes(gauge, 1, gdp)
	var mGauge []byte
	mGauge = pbString(mGauge, 1, "cpu.utilization")
	mGauge = pbString(mGauge, 2, "CPU percent")
	mGauge = pbString(mGauge, 3, "%")
	mGauge = pbBytes(mGauge, 5, gauge)

	// Sum data point (as_int)
	var sdp []byte
	sdp = pbFixed64(sdp, 3, ts)
	sdp = pbFixed64(sdp, 6, 128)
	var sumMsg []byte
	sumMsg = pbBytes(sumMsg, 1, sdp)
	var mSum []byte
	mSum = pbString(mSum, 1, "requests.count")
	mSum = pbString(mSum, 3, "1")
	mSum = pbBytes(mSum, 7, sumMsg)

	// Histogram data point with packed bucket_counts and explicit_bounds
	var packedBuckets []byte
	for _, c := range []uint64{2, 5, 3} {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], c)
		packedBuckets = append(packedBuckets, buf[:]...)
	}
	var packedBounds []byte
	for _, b := range []float64{10.0, 50.0} {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(b))
		packedBounds = append(packedBounds, buf[:]...)
	}
	var hdp []byte
	hdp = pbFixed64(hdp, 3, ts)
	hdp = pbFixed64(hdp, 4, 10)
	hdp = pbDouble(hdp, 5, 250.0)
	hdp = pbBytes(hdp, 6, packedBuckets)
	hdp = pbBytes(hdp, 7, packedBounds)
	hdp = pbBytes(hdp, 9, pbKVString("route", "/checkout"))
	var hist []byte
	hist = pbBytes(hist, 1, hdp)
	var mHist []byte
	mHist = pbString(mHist, 1, "http.duration")
	mHist = pbString(mHist, 3, "ms")
	mHist = pbBytes(mHist, 9, hist)

	var sm []byte
	sm = pbBytes(sm, 2, mGauge)
	sm = pbBytes(sm, 2, mSum)
	sm = pbBytes(sm, 2, mHist)

	var res []byte
	res = pbBytes(res, 1, pbKVString("service.name", service))

	var rm []byte
	rm = pbBytes(rm, 1, res)
	rm = pbBytes(rm, 2, sm)

	var req []byte
	req = pbBytes(req, 1, rm)
	return req
}

func buildSampleLogsProtobuf(service, traceHex, spanHex, body string, ts uint64) []byte {
	tBytes, _ := hex.DecodeString(traceHex)
	sBytes, _ := hex.DecodeString(spanHex)
	var bodyAV []byte
	bodyAV = pbString(bodyAV, 1, body)

	var lr []byte
	lr = pbFixed64(lr, 1, ts)
	lr = pbVarint(lr, 2, 17) // ERROR
	lr = pbString(lr, 3, "ERROR")
	lr = pbBytes(lr, 5, bodyAV)
	lr = pbBytes(lr, 6, pbKVString("component", "billing"))
	lr = pbBytes(lr, 9, tBytes)
	lr = pbBytes(lr, 10, sBytes)

	var sl []byte
	sl = pbBytes(sl, 2, lr)

	var res []byte
	res = pbBytes(res, 1, pbKVString("service.name", service))

	var rl []byte
	rl = pbBytes(rl, 1, res)
	rl = pbBytes(rl, 2, sl)

	var req []byte
	req = pbBytes(req, 1, rl)
	return req
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func TestJSONAndProtobufDecoders(t *testing.T) {
	now := uint64(time.Now().UnixNano())
	traceHex := "0102030405060708090a0b0c0d0e0f10"
	spanHex := "1112131415161718"

	// 1. Protobuf traces
	pbTrace := buildSampleTracesProtobuf(traceHex, spanHex, "", "checkout-pb", "POST /pay", now, now+25_000_000)
	spans, err := decodeTracesProtobuf(pbTrace)
	if err != nil {
		t.Fatalf("decodeTracesProtobuf: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	sp := spans[0]
	if sp.TraceID != traceHex || sp.SpanID != spanHex || sp.Service != "checkout-pb" || sp.Name != "POST /pay" {
		t.Fatalf("unexpected protobuf span: %+v", sp)
	}
	if sp.Kind != "SERVER" || sp.StatusCode != "OK" || sp.DurationMs < 24.9 || sp.DurationMs > 25.1 {
		t.Fatalf("unexpected span metadata: %+v", sp)
	}
	if sp.Attributes["http.status_code"] != int64(200) || sp.Attributes["cache.hit"] != true || len(sp.Events) != 1 {
		t.Fatalf("unexpected span attrs/events: %+v %+v", sp.Attributes, sp.Events)
	}

	// 2. Protobuf metrics (gauge, sum, histogram)
	pbMetrics := buildSampleMetricsProtobuf("worker-pb", now)
	metrics, err := decodeMetricsProtobuf(pbMetrics)
	if err != nil {
		t.Fatalf("decodeMetricsProtobuf: %v", err)
	}
	if len(metrics) != 3 {
		t.Fatalf("expected 3 metrics, got %d", len(metrics))
	}
	if metrics[0].Type != "gauge" || metrics[0].Value != 42.75 {
		t.Fatalf("unexpected gauge: %+v", metrics[0])
	}
	if metrics[1].Type != "sum" || metrics[1].Value != 128 {
		t.Fatalf("unexpected sum: %+v", metrics[1])
	}
	if metrics[2].Type != "histogram" || metrics[2].Count != 10 || metrics[2].Sum != 250 || metrics[2].Value != 25 || len(metrics[2].BucketCounts) != 3 {
		t.Fatalf("unexpected histogram: %+v", metrics[2])
	}

	// 3. Protobuf logs
	pbLogs := buildSampleLogsProtobuf("billing-pb", traceHex, spanHex, "invoice failed", now)
	logs, err := decodeLogsProtobuf(pbLogs)
	if err != nil {
		t.Fatalf("decodeLogsProtobuf: %v", err)
	}
	if len(logs) != 1 || logs[0].TraceID != traceHex || logs[0].SeverityText != "ERROR" || logs[0].Body != "invoice failed" {
		t.Fatalf("unexpected protobuf logs: %+v", logs)
	}

	// 4. JSON traces with mixed string/int timestamps and complex anyValue types
	jsonTrace := fmt.Sprintf(`{
		"resourceSpans": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "web-json"}}]},
			"scopeSpans": [{
				"scope": {"name": "demo"},
				"spans": [{
					"traceId": %q,
					"spanId": %q,
					"name": "GET /items",
					"kind": "SPAN_KIND_SERVER",
					"startTimeUnixNano": "%d",
					"endTimeUnixNano": %d,
					"attributes": [
						{"key": "tags", "value": {"arrayValue": {"values": [{"stringValue": "a"}, {"intValue": "2"}]}}},
						{"key": "meta", "value": {"kvlistValue": {"values": [{"key": "ok", "value": {"boolValue": true}}]}}}
					],
					"status": {"code": 2, "message": "boom"}
				}]
			}]
		}]
	}`, traceHex, spanHex, now, now+12_000_000)

	jspans, err := decodeTracesJSON([]byte(jsonTrace))
	if err != nil || len(jspans) != 1 {
		t.Fatalf("decodeTracesJSON: err=%v spans=%+v", err, jspans)
	}
	if jspans[0].StatusCode != "ERROR" || jspans[0].Kind != "SERVER" || jspans[0].Service != "web-json" {
		t.Fatalf("unexpected json span: %+v", jspans[0])
	}
	if _, ok := jspans[0].Attributes["tags"].([]any); !ok {
		t.Fatalf("expected arrayValue decoded: %+v", jspans[0].Attributes)
	}
	if kv, ok := jspans[0].Attributes["meta"].(map[string]any); !ok || kv["ok"] != true {
		t.Fatalf("expected kvlistValue decoded: %+v", jspans[0].Attributes)
	}
}

func TestHTTPGzipPersistenceAndCompaction(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)
	opts := core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{
			"self_monitor": false,
			"max_spans":    100,
			"max_metrics":  100,
			"max_logs":     100,
			"persist":      true,
		},
	}
	if err := svc.Start(context.Background(), opts); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := &http.Client{Timeout: 5 * time.Second}

	// Send gzip-compressed JSON trace
	tracePayload := `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"gzip-svc"}}]},"scopeSpans":[{"spans":[{"traceId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","spanId":"1111111111111111","name":"gzip-op","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000050000000"}]}]}]}`
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(tracePayload))
	_ = gw.Close()

	req, _ := http.NewRequest(http.MethodPost, base+"/v1/traces", &gzBuf)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("post gzip trace: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("unexpected gzip response: status=%d headers=%v", resp.StatusCode, resp.Header)
	}

	// Send protobuf trace
	pbPayload := buildSampleTracesProtobuf("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "2222222222222222", "", "proto-svc", "proto-op", 1700000000000000000, 1700000000030000000)
	pbResp, err := client.Post(base+"/v1/traces", "application/x-protobuf", bytes.NewReader(pbPayload))
	if err != nil {
		t.Fatalf("post protobuf trace: %v", err)
	}
	_, _ = io.Copy(io.Discard, pbResp.Body)
	pbResp.Body.Close()
	client.CloseIdleConnections()
	if pbResp.StatusCode != http.StatusOK || !strings.Contains(pbResp.Header.Get("Content-Type"), "application/x-protobuf") {
		t.Fatalf("unexpected protobuf response: %d %s", pbResp.StatusCode, pbResp.Header.Get("Content-Type"))
	}

	// Restart service and verify WAL recovery
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop otlp: %v", err)
	}
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), opts); err != nil {
		t.Fatalf("restart otlp: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	rawSum, err := svc2.Inspect(context.Background(), "summary", nil)
	if err != nil {
		t.Fatalf("inspect summary: %v", err)
	}
	sum := rawSum.(SummaryResult)
	if sum.Spans != 2 || sum.Traces != 2 {
		t.Fatalf("expected 2 recovered spans/traces after restart, got %+v", sum)
	}

	// Clear traces only
	if _, err := svc2.Inspect(context.Background(), "clear", map[string]any{"signal": "traces"}); err != nil {
		t.Fatalf("clear traces: %v", err)
	}
	rawSum, _ = svc2.Inspect(context.Background(), "summary", nil)
	if rawSum.(SummaryResult).Spans != 0 {
		t.Fatalf("expected 0 spans after clear, got %+v", rawSum)
	}
}

func TestSelfMonitoringSupervisorAndLoggerTee(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	reg := core.NewRegistry()
	reg.MustRegister(New)

	var logBuf bytes.Buffer
	baseLogger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sup := core.NewSupervisor(cfgMgr, reg, baseLogger, "test-ver")
	defer sup.Shutdown(context.Background())

	wrappedLogger := core.WrapLoggerWithTelemetry(baseLogger, sup)

	// Fast path must be false before OTLP starts.
	if sup.TelemetryActive() {
		t.Fatalf("expected TelemetryActive=false before otlp starts")
	}

	port := freePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "default", "otlp", "127.0.0.1", port, map[string]any{
		"self_monitor":        true,
		"scrape_interval_sec": 1,
		"persist":             true,
	}); err != nil {
		t.Fatalf("config otlp: %v", err)
	}
	if err := sup.StartService(context.Background(), "default", "otlp"); err != nil {
		t.Fatalf("start otlp: %v", err)
	}

	if !sup.TelemetryActive() {
		t.Fatalf("expected TelemetryActive=true after starting otlp with self_monitor=true")
	}

	// Emit a wrapped slog record with span context and trigger a project lifecycle event.
	traceID := core.NewTraceID()
	spanID := core.NewSpanID()
	ctx := core.ContextWithSpan(context.Background(), traceID, spanID)
	wrappedLogger.InfoContext(ctx, "custom tee log message", "component", "test")
	if err := sup.CreateProject("obs-test", "observability test namespace"); err != nil {
		t.Fatalf("create project: %v", err)
	}

	// Verify immediate scraped midbox.* metrics, lifecycle span, and mirrored slog record.
	metricsRes, err := sup.InspectService(context.Background(), "default", "otlp", "metrics", map[string]any{"service": "midbox"})
	if err != nil {
		t.Fatalf("inspect metrics: %v", err)
	}
	mr := metricsRes.(MetricsResult)
	foundMem := false
	foundSvcOps := false
	for _, s := range mr.Series {
		if s.Name == "midbox.process.memory_mb" {
			foundMem = true
		}
		if s.Name == "midbox.service.ops_total" {
			foundSvcOps = true
		}
	}
	if !foundMem || !foundSvcOps {
		t.Fatalf("expected midbox host and service metrics, got %+v", mr.Series)
	}

	logsRes, err := sup.InspectService(context.Background(), "default", "otlp", "logs", map[string]any{"trace_id": traceID})
	if err != nil {
		t.Fatalf("inspect logs: %v", err)
	}
	lr := logsRes.(LogsResult)
	if len(lr.Logs) != 1 || lr.Logs[0].Body != "custom tee log message" {
		t.Fatalf("expected mirrored slog record for trace %s, got %+v", traceID, lr.Logs)
	}

	// Stopping OTLP must detach sink cleanly and restore fast path to false.
	if err := sup.StopService(context.Background(), "default", "otlp"); err != nil {
		t.Fatalf("stop otlp: %v", err)
	}
	if sup.TelemetryActive() {
		t.Fatalf("expected TelemetryActive=false after stopping otlp")
	}
}

func BenchmarkOTLPIngestJSON(b *testing.B) {
	st, err := OpenStore(b.TempDir(), false, 5000, 5000, 5000)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	h := newHTTPHandler(st, false, nil, nil)
	payload := []byte(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"bench-json"}}]},"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","name":"GET /bench","kind":2,"startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000010000000","status":{"code":1}}]}]}]}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req, _ := http.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		w := &discardResponseWriter{hdr: make(http.Header)}
		h.ServeHTTP(w, req)
		if w.code != http.StatusOK {
			b.Fatalf("unexpected status %d", w.code)
		}
	}
}

func BenchmarkOTLPIngestProtobuf(b *testing.B) {
	st, err := OpenStore(b.TempDir(), false, 5000, 5000, 5000)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	h := newHTTPHandler(st, false, nil, nil)
	payload := buildSampleTracesProtobuf("0102030405060708090a0b0c0d0e0f10", "1112131415161718", "", "bench-pb", "GET /bench", 1700000000000000000, 1700000000010000000)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req, _ := http.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-protobuf")
		w := &discardResponseWriter{hdr: make(http.Header)}
		h.ServeHTTP(w, req)
		if w.code != http.StatusOK {
			b.Fatalf("unexpected status %d", w.code)
		}
	}
}

type discardResponseWriter struct {
	hdr  http.Header
	code int
}

func (d *discardResponseWriter) Header() http.Header         { return d.hdr }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return io.Discard.Write(p) }
func (d *discardResponseWriter) WriteHeader(code int)        { d.code = code }

// Ensure JSON marshaling of Inspector types succeeds cleanly.
func TestInspectorJSONSerialization(t *testing.T) {
	st, err := OpenStore(t.TempDir(), false, 100, 100, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	svc := &Service{selfMonitor: true, scrapeIntervalSec: 5}
	res := svc.seedDemo(st)
	if res["status"] != "seeded" {
		t.Fatalf("unexpected seed result: %+v", res)
	}
	for _, val := range []any{
		st.Summary(true, 5),
		st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", 120, 15),
		st.QueryTraces("", "", "", 10),
		st.QueryMetrics("", "", "", 10),
		st.QueryLogs("", "", "", "", 10),
	} {
		if _, err := json.Marshal(val); err != nil {
			t.Fatalf("marshal %T failed: %v", val, err)
		}
	}
}

func TestStartupCompactionAndCleanClose(t *testing.T) {
	dir := t.TempDir()
	const maxSpans = 100

	// Write > maxSpans*2 lines directly to traces.jsonl before opening Store.
	walPath := filepath.Join(dir, tracesFileName)
	var buf bytes.Buffer
	now := time.Now().UnixNano()
	for i := 0; i < maxSpans*2+25; i++ {
		sp := SpanRecord{
			TraceID:           fmt.Sprintf("%032x", i+1),
			SpanID:            fmt.Sprintf("%016x", i+1),
			Name:              fmt.Sprintf("op-%d", i),
			Service:           "compact-svc",
			StartTimeUnixNano: now + int64(i),
			EndTimeUnixNano:   now + int64(i) + 1000,
			StatusCode:        "OK",
		}
		b, _ := json.Marshal(sp)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(walPath, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("seed wal: %v", err)
	}

	st, err := OpenStore(dir, true, maxSpans, 100, 100)
	if err != nil {
		t.Fatalf("OpenStore with oversized WAL: %v", err)
	}
	if st.tracesFile == nil {
		t.Fatalf("expected tracesFile to be open after startup compaction")
	}
	if st.tracesLines != maxSpans {
		t.Fatalf("expected startup compaction to trim tracesLines to %d, got %d", maxSpans, st.tracesLines)
	}

	// Verify compacted WAL file on disk has exactly maxSpans lines.
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read compacted wal: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != maxSpans {
		t.Fatalf("expected %d lines on disk after startup compaction, got %d", maxSpans, len(lines))
	}

	// Verify subsequent append writes cleanly and Close() succeeds.
	st.AppendSpans([]SpanRecord{{
		TraceID:           "ffffffffffffffffffffffffffffffff",
		SpanID:            "ffffffffffffffff",
		Name:              "post-compact",
		Service:           "compact-svc",
		StartTimeUnixNano: now + 999999,
		EndTimeUnixNano:   now + 1000999,
		StatusCode:        "OK",
	}})
	if err := st.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}
	// Closing twice must be idempotent.
	if err := st.Close(); err != nil {
		t.Fatalf("second Close store: %v", err)
	}
}

type stubSink struct {
	enabled  bool
	interval time.Duration
}

func (s *stubSink) IngestInternalSpans([]core.TelemetrySpan)     {}
func (s *stubSink) IngestInternalMetrics([]core.TelemetryMetric) {}
func (s *stubSink) IngestInternalLogs([]core.TelemetryLog)       {}
func (s *stubSink) SelfMonitorConfig() (bool, time.Duration)     { return s.enabled, s.interval }

func TestTelemetryHubConcurrentAttachDetach(t *testing.T) {
	hub := core.NewTelemetryHub(func() []core.TelemetryMetric {
		return []core.TelemetryMetric{{Name: "midbox.test", Type: "gauge", Service: "midbox", Value: 1, TimeUnixNano: time.Now().UnixNano()}}
	})
	defer hub.Close()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("ns%d/otlp", idx)
			iv := time.Duration(1+(idx%3)) * time.Second
			hub.Attach(id, &stubSink{enabled: true, interval: iv})
			time.Sleep(5 * time.Millisecond)
			hub.Detach(id)
		}(i)
	}
	wg.Wait()
	if hub.Active() {
		t.Fatalf("expected hub.Active()=false after all sinks detached")
	}
}

func TestSelfDashboardInspectorAction(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)
	opts := core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{
			"self_monitor":        true,
			"scrape_interval_sec": 7,
			"persist":             false,
		},
	}
	if err := svc.Start(context.Background(), opts); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	baseNs := time.Now().Add(-30 * time.Second).UnixNano()

	// Ingest 3 scrape ticks of midbox process + per-service metrics (out of order timestamps to test sorting),
	// plus an external service metric that must NOT leak into self_dashboard.
	svc.IngestInternalMetrics([]core.TelemetryMetric{
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 2e9, Value: 48.5},
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 1e9, Value: 42.0},
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 55.25},
		{Name: "midbox.process.goroutines", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 1e9, Value: 24},
		{Name: "midbox.process.goroutines", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 2e9, Value: 30},
		{Name: "midbox.process.goroutines", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 28},
		{Name: "midbox.services.running", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 2},
		// External metric with same name should be excluded
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "external-app", TimeUnixNano: baseNs + 4e9, Value: 9999},

		// Per-service metrics: redis & kafka
		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 1e9, Value: 10, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 25.5, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.ops_total", Unit: "1", Type: "sum", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 1200, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.connections", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 4, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.errors_total", Unit: "1", Type: "sum", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 1, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.storage_bytes", Unit: "By", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 2048, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		{Name: "midbox.service.items", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 42, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},

		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 14.5, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
		{Name: "midbox.service.ops_total", Unit: "1", Type: "sum", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 300, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
		{Name: "midbox.service.connections", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 2, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
		{Name: "midbox.service.errors_total", Unit: "1", Type: "sum", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 2, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
		{Name: "midbox.service.storage_bytes", Unit: "By", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 8192, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
		{Name: "midbox.service.items", Unit: "1", Type: "gauge", Service: "midbox", TimeUnixNano: baseNs + 3e9, Value: 15, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
	})

	// Ingest midbox traces + one external trace
	svc.IngestInternalSpans([]core.TelemetrySpan{
		{TraceID: "00000000000000000000000000000001", SpanID: "0000000000000001", Name: "midbox.lifecycle.start", Service: "midbox", StartTimeUnixNano: baseNs + 1e9, EndTimeUnixNano: baseNs + 1_010_000_000, StatusCode: "OK"},
		{TraceID: "00000000000000000000000000000002", SpanID: "0000000000000002", Name: "HTTP POST /api/services/redis/start", Service: "midbox", StartTimeUnixNano: baseNs + 3e9, EndTimeUnixNano: baseNs + 3_025_000_000, StatusCode: "OK"},
		{TraceID: "00000000000000000000000000000003", SpanID: "0000000000000003", Name: "external.op", Service: "api-gateway", StartTimeUnixNano: baseNs + 4e9, EndTimeUnixNano: baseNs + 4_010_000_000, StatusCode: "OK"},
	})

	// Ingest midbox logs + one external log
	svc.IngestInternalLogs([]core.TelemetryLog{
		{TimeUnixNano: baseNs + 1e9, SeverityNumber: 9, SeverityText: "INFO", Body: "older midbox log", Service: "midbox"},
		{TimeUnixNano: baseNs + 2e9, SeverityNumber: 13, SeverityText: "WARN", Body: "newer midbox log", Service: "midbox"},
		{TimeUnixNano: baseNs + 3e9, SeverityNumber: 17, SeverityText: "ERROR", Body: "external log", Service: "api-gateway"},
	})

	raw, err := svc.Inspect(context.Background(), "self_dashboard", map[string]any{
		"limit":        2,
		"recent_limit": 1,
	})
	if err != nil {
		t.Fatalf("inspect self_dashboard: %v", err)
	}
	res, ok := raw.(SelfDashboardResult)
	if !ok {
		t.Fatalf("expected SelfDashboardResult, got %T", raw)
	}

	if !res.SelfMonitor || res.ScrapeIntervalSec != 7 || res.OtlpAddr != fmt.Sprintf("127.0.0.1:%d", port) {
		t.Fatalf("unexpected header metadata: %+v", res)
	}

	// Process memory_mb should be trimmed to last 2 points (48.5, 55.25), ignoring external-app
	mem := res.Process["midbox.process.memory_mb"]
	if len(mem.Points) != 2 || mem.Points[0].Value != 48.5 || mem.Points[1].Value != 55.25 {
		t.Fatalf("unexpected memory_mb points: %+v", mem)
	}
	if mem.Latest != 55.25 || mem.Min != 48.5 || mem.Max != 55.25 {
		t.Fatalf("unexpected memory_mb stats: %+v", mem)
	}

	// Services must be sorted: kafka, then redis
	if len(res.Services) != 2 || res.Services[0].Service != "kafka" || res.Services[1].Service != "redis" {
		t.Fatalf("unexpected services order: %+v", res.Services)
	}
	if res.Services[1].OpsPerSec != 25.5 || len(res.Services[1].Series["ops_per_sec"]) != 2 {
		t.Fatalf("unexpected redis series: %+v", res.Services[1])
	}

	// Recent traces & logs must filter to midbox only, newest first, bounded by recent_limit=1
	if len(res.RecentTraces) != 1 || res.RecentTraces[0].RootSpan != "HTTP POST /api/services/redis/start" {
		t.Fatalf("unexpected recent_traces: %+v", res.RecentTraces)
	}
	if len(res.RecentLogs) != 1 || res.RecentLogs[0].Body != "newer midbox log" {
		t.Fatalf("unexpected recent_logs: %+v", res.RecentLogs)
	}

	// Totals must aggregate across all midbox signals (before recent_limit truncation)
	if res.Totals.RunningServices != 2 ||
		res.Totals.TotalOps != 1500 ||
		res.Totals.TotalOpsPerSec != 40 ||
		res.Totals.TotalConnections != 6 ||
		res.Totals.TotalErrors != 3 ||
		res.Totals.TotalStorageBytes != 10240 ||
		res.Totals.TotalItems != 57 ||
		res.Totals.MidboxTraces != 2 ||
		res.Totals.MidboxLogs != 2 {
		t.Fatalf("unexpected totals: %+v", res.Totals)
	}

	// Verify JSON serialization produces expected field names
	blob, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("json.Marshal(SelfDashboardResult): %v", err)
	}
	if !strings.Contains(string(blob), `"otlp_addr"`) || !strings.Contains(string(blob), `"recent_traces"`) {
		t.Fatalf("unexpected JSON output: %s", string(blob))
	}
}
