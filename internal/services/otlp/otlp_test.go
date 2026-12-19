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
	"runtime"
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
	nowNs := uint64(time.Now().UnixNano())
	tracePayload := fmt.Sprintf(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"gzip-svc"}}]},"scopeSpans":[{"spans":[{"traceId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","spanId":"1111111111111111","name":"gzip-op","startTimeUnixNano":"%d","endTimeUnixNano":"%d"}]}]}]}`, nowNs, nowNs+50_000_000)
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
	pbPayload := buildSampleTracesProtobuf("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "2222222222222222", "", "proto-svc", "proto-op", nowNs, nowNs+30_000_000)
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
	nowNs := time.Now().UnixNano()
	payload := []byte(fmt.Sprintf(`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"bench-json"}}]},"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","name":"GET /bench","kind":2,"startTimeUnixNano":"%d","endTimeUnixNano":"%d","status":{"code":1}}]}]}]}`, nowNs, nowNs+10_000_000))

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
	nowNs := uint64(time.Now().UnixNano())
	payload := buildSampleTracesProtobuf("0102030405060708090a0b0c0d0e0f10", "1112131415161718", "", "bench-pb", "GET /bench", nowNs, nowNs+10_000_000)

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
		st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", "all", 120, 15, 0),
		st.QueryTraces("", "", "", 10, 0),
		st.QueryMetrics("", "", "", 10, 0),
		st.QueryLogs("", "", "", "", "", 10, 0),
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
	if st.tracesWAL.file == nil {
		t.Fatalf("expected tracesWAL.file to be open after startup compaction")
	}
	if st.tracesWAL.lines != maxSpans {
		t.Fatalf("expected startup compaction to trim tracesWAL.lines to %d, got %d", maxSpans, st.tracesWAL.lines)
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
	if !strings.Contains(string(blob), `"otlp_addr"`) || !strings.Contains(string(blob), `"recent_traces"`) || !strings.Contains(string(blob), `"retention_hours"`) {
		t.Fatalf("unexpected JSON output: %s", string(blob))
	}
}

func TestRingBufO1WrapAndPopFront(t *testing.T) {
	r := newRingBuf[*int](4)
	vals := make([]*int, 10)
	for i := range vals {
		v := i + 1
		vals[i] = &v
	}

	// Fill to capacity without evictions.
	for i := 0; i < 4; i++ {
		if evicted, ok := r.Push(vals[i]); ok || evicted != nil {
			t.Fatalf("unexpected eviction at i=%d: %v %v", i, evicted, ok)
		}
	}
	if r.Len() != 4 || *r.At(0) != 1 || *r.At(3) != 4 {
		t.Fatalf("unexpected ring state after fill: len=%d at0=%d at3=%d", r.Len(), *r.At(0), *r.At(3))
	}

	// Wrap around with O(1) overwrites.
	for i := 4; i < 10; i++ {
		evicted, ok := r.Push(vals[i])
		if !ok || evicted != vals[i-4] {
			t.Fatalf("push %d: expected eviction %d, got %v (ok=%v)", i, *vals[i-4], evicted, ok)
		}
	}
	snap := r.Snapshot()
	if len(snap) != 4 || *snap[0] != 7 || *snap[1] != 8 || *snap[2] != 9 || *snap[3] != 10 {
		t.Fatalf("unexpected wrapped snapshot: %+v", snap)
	}

	// PopFront in FIFO order and verify vacated backing slots are zeroed for GC.
	v, ok := r.PopFront()
	if !ok || *v != 7 || r.Len() != 3 {
		t.Fatalf("PopFront 1 failed: v=%v ok=%v len=%d", v, ok, r.Len())
	}
	// Previous head slot must be nil.
	prevSlot := (r.head + len(r.buf) - 1) % len(r.buf)
	if r.buf[prevSlot] != nil {
		t.Fatalf("expected vacated ring slot to be zeroed for GC")
	}

	// Compact out middle element (9) while wrapped.
	removed := r.Compact(func(p *int) bool { return *p != 9 }, nil)
	if removed != 1 || r.Len() != 2 || *r.At(0) != 8 || *r.At(1) != 10 {
		t.Fatalf("unexpected state after Compact: removed=%d len=%d", removed, r.Len())
	}

	// Verify Clear empties ring cleanly.
	r.Clear()
	if r.Len() != 0 {
		t.Fatalf("expected len=0 after Clear, got %d", r.Len())
	}
	if _, ok := r.PopFront(); ok {
		t.Fatalf("expected PopFront false on empty ring")
	}

	// Verify ptrQueue FIFO fast-path, out-of-order fallback, and compaction.
	var q ptrQueue[int]
	for i := 0; i < 200; i++ {
		q.Push(i)
	}
	// Remove an out-of-order item first.
	if !q.Remove(5) || q.Len() != 199 {
		t.Fatalf("out-of-order Remove(5) failed: len=%d", q.Len())
	}
	// Pop 150 items from front to exercise head-compaction threshold (head >= 64 && head*2 >= len(buf)).
	for i := 0; i < 150; i++ {
		if i == 5 {
			continue
		}
		if !q.Remove(i) {
			t.Fatalf("FIFO Remove(%d) failed", i)
		}
	}
	if q.Len() != 50 {
		t.Fatalf("expected 50 remaining items in ptrQueue, got %d", q.Len())
	}
	if q.head >= 64 && q.head*2 >= len(q.buf) {
		t.Fatalf("expected ptrQueue to compact backing slice, head=%d len=%d", q.head, len(q.buf))
	}
	items := q.Items()
	if len(items) != 50 || items[0] != 150 || items[49] != 199 {
		t.Fatalf("unexpected ptrQueue remaining items: len=%d first=%d last=%d", len(items), items[0], items[len(items)-1])
	}
}

func TestRetentionTTLExpiryStartupAndLive(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	oldTs := now.Add(-8 * 24 * time.Hour).UnixNano() // 8 days ago (> 7d default)
	midTs := now.Add(-2 * time.Hour).UnixNano()      // 2 hours ago
	newTs := now.Add(-5 * time.Minute).UnixNano()    // 5 minutes ago

	// 1. Seed WAL directly with 60 expired (>7d) records + 5 fresh records across all 3 signals.
	stInit, err := OpenStoreWithRetention(dir, true, 500, 500, 500, 0) // retention disabled while seeding
	if err != nil {
		t.Fatalf("open seed store: %v", err)
	}
	var seedSpans []SpanRecord
	var seedMetrics []MetricRecord
	var seedLogs []LogRecord
	for i := 0; i < 60; i++ {
		seedSpans = append(seedSpans, SpanRecord{
			TraceID: fmt.Sprintf("%032x", i+1), SpanID: fmt.Sprintf("%016x", i+1),
			Name: "old-span", Service: "legacy-svc", StartTimeUnixNano: oldTs + int64(i), EndTimeUnixNano: oldTs + int64(i) + 1000, StatusCode: "ERROR",
		})
		seedMetrics = append(seedMetrics, MetricRecord{
			Name: "old.metric", Type: "gauge", Service: "legacy-svc", TimeUnixNano: oldTs + int64(i), Value: float64(i),
		})
		seedLogs = append(seedLogs, LogRecord{
			TimeUnixNano: oldTs + int64(i), SeverityNumber: 9, SeverityText: "INFO", Body: "old log " + strings.Repeat("x", 120), Service: "legacy-svc",
		})
	}
	for i := 0; i < 5; i++ {
		seedSpans = append(seedSpans, SpanRecord{
			TraceID: fmt.Sprintf("%032x", 1000+i), SpanID: fmt.Sprintf("%016x", 1000+i),
			Name: "fresh-span", Service: "live-svc", StartTimeUnixNano: midTs + int64(i), EndTimeUnixNano: midTs + int64(i) + 1000, StatusCode: "OK",
		})
		seedMetrics = append(seedMetrics, MetricRecord{
			Name: "fresh.metric", Type: "gauge", Service: "live-svc", TimeUnixNano: midTs + int64(i), Value: float64(i),
		})
		seedLogs = append(seedLogs, LogRecord{
			TimeUnixNano: midTs + int64(i), SeverityNumber: 9, SeverityText: "INFO", Body: "fresh log", Service: "live-svc",
		})
	}
	stInit.AppendSpans(seedSpans)
	stInit.AppendMetrics(seedMetrics)
	stInit.AppendLogs(seedLogs)
	bytesBeforeStartup := stInit.StorageBytes()
	if err := stInit.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}

	// 2. Reopen with default 7d retention: >7d records must be evicted on load and WAL compacted on disk.
	st, err := OpenStore(dir, true, 500, 500, 500)
	if err != nil {
		t.Fatalf("reopen with 7d retention: %v", err)
	}
	defer st.Close()

	sp, tr, me, lg := st.Counts()
	if sp != 5 || tr != 5 || me != 5 || lg != 5 {
		t.Fatalf("expected 5 fresh records per signal after startup expiry, got spans=%d traces=%d metrics=%d logs=%d", sp, tr, me, lg)
	}
	if sum := st.Summary(false, 5); sum.ErrorSpans != 0 || sum.RetentionHours != DefaultRetentionHours {
		t.Fatalf("unexpected summary after startup expiry: %+v", sum)
	}
	bytesAfterStartup := st.StorageBytes()
	if bytesAfterStartup >= bytesBeforeStartup/2 {
		t.Fatalf("expected WAL disk bytes to shrink markedly after startup expiry: before=%d after=%d", bytesBeforeStartup, bytesAfterStartup)
	}

	// 3. Append a fresh record + an out-of-order older record (2h ago) + a zero-timestamp record,
	// then call ExpireBefore(1h ago) and verify out-of-order expiry and live WAL reclamation.
	st.AppendSpans([]SpanRecord{
		{TraceID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SpanID: "1111111111111111", Name: "newest", Service: "live-svc", StartTimeUnixNano: newTs, EndTimeUnixNano: newTs + 1000, StatusCode: "OK"},
		{TraceID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", SpanID: "2222222222222222", Name: "ooo-old", Service: "live-svc", StartTimeUnixNano: midTs, EndTimeUnixNano: midTs + 1000, StatusCode: "ERROR"},
		{TraceID: "cccccccccccccccccccccccccccccccc", SpanID: "3333333333333333", Name: "zero-ts", Service: "live-svc", StatusCode: "OK"},
	})
	st.AppendMetrics([]MetricRecord{
		{Name: "fresh.metric", Type: "gauge", Service: "live-svc", TimeUnixNano: newTs, Value: 99},
		{Name: "fresh.metric", Type: "gauge", Service: "live-svc", TimeUnixNano: midTs, Value: 1},
		{Name: "zero.metric", Type: "gauge", Service: "live-svc", Value: 7},
	})
	st.AppendLogs([]LogRecord{
		{TimeUnixNano: newTs, SeverityNumber: 9, SeverityText: "INFO", Body: "newest log", Service: "live-svc"},
		{TimeUnixNano: midTs, SeverityNumber: 9, SeverityText: "INFO", Body: "ooo old log", Service: "live-svc"},
		{SeverityNumber: 9, SeverityText: "INFO", Body: "zero ts log", Service: "live-svc"},
	})

	cutoff1h := now.Add(-1 * time.Hour).UnixNano()
	expSp, expMe, expLg := st.ExpireBefore(cutoff1h)
	if expSp != 6 || expMe != 6 || expLg != 6 {
		t.Fatalf("expected 6 expired per signal (5 initial + 1 out-of-order), got spans=%d metrics=%d logs=%d", expSp, expMe, expLg)
	}
	st.WaitCompaction()

	sp, tr, me, lg = st.Counts()
	if sp != 2 || tr != 2 || me != 2 || lg != 2 {
		t.Fatalf("expected 2 remaining records per signal (newest + zero-ts stamped), got spans=%d traces=%d metrics=%d logs=%d", sp, tr, me, lg)
	}
	// Verify WAL on disk was actually compacted down to minimal lines per file.
	// traces.jsonl and logs.jsonl have 2 flat lines; metrics.jsonl has 2 series defs + 2 compact points = 4 lines.
	wantLines := map[string]int{
		tracesFileName:  2,
		metricsFileName: 4,
		logsFileName:    2,
	}
	for fn, want := range wantLines {
		raw, err := os.ReadFile(filepath.Join(dir, fn))
		if err != nil {
			t.Fatalf("read %s: %v", fn, err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != want {
			t.Fatalf("expected %s to have %d compacted lines on disk, got %d", fn, want, len(lines))
		}
	}
}

func TestConcurrentAppendDuringAsyncCompaction(t *testing.T) {
	dir := t.TempDir()
	const capSize = 100
	st, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}

	const writers = 6
	const perWriter = 120 // total 720 records per signal -> triggers multiple async compactions (> 200 lines)
	now := time.Now().UnixNano()

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})

	// Concurrent readers exercising QueryTraces/Metrics/Logs/SelfDashboard under -race.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					_ = st.QueryTraces("", "", "", 20, 0)
					_ = st.QueryMetrics("", "", "", 20, 0)
					_ = st.QueryLogs("", "", "", "", "", 20, 0)
					_ = st.Summary(true, 5)
				}
			}
		}()
	}

	// Concurrent writers pushing spans, metrics, and logs simultaneously.
	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			for i := 0; i < perWriter; i++ {
				seq := wid*10000 + i
				ts := now + int64(seq)
				st.AppendSpans([]SpanRecord{{
					TraceID:           fmt.Sprintf("%032x", seq+1),
					SpanID:            fmt.Sprintf("%016x", seq+1),
					Name:              fmt.Sprintf("op-%d", seq),
					Service:           "race-svc",
					StartTimeUnixNano: ts,
					EndTimeUnixNano:   ts + 1000,
					StatusCode:        "OK",
				}})
				st.AppendMetrics([]MetricRecord{{
					Name:         "race.metric",
					Type:         "gauge",
					Service:      "race-svc",
					TimeUnixNano: ts,
					Value:        float64(seq),
				}})
				st.AppendLogs([]LogRecord{{
					TimeUnixNano:   ts,
					SeverityNumber: 9,
					SeverityText:   "INFO",
					Body:           fmt.Sprintf("log-%d", seq),
					Service:        "race-svc",
				}})
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	wg.Wait()

	// Append a sentinel batch after concurrent burst, wait for any in-flight compaction, and close cleanly.
	sentinelTs := now + 999_999_999
	st.AppendSpans([]SpanRecord{{
		TraceID: "deadbeefdeadbeefdeadbeefdeadbeef", SpanID: "1234567890abcdef",
		Name: "sentinel-span", Service: "race-svc", StartTimeUnixNano: sentinelTs, EndTimeUnixNano: sentinelTs + 5000, StatusCode: "OK",
	}})
	st.AppendMetrics([]MetricRecord{{
		Name: "sentinel.metric", Type: "gauge", Service: "race-svc", TimeUnixNano: sentinelTs, Value: 777,
	}})
	st.AppendLogs([]LogRecord{{
		TimeUnixNano: sentinelTs, SeverityNumber: 17, SeverityText: "ERROR", Body: "sentinel-log", Service: "race-svc",
	}})

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify zero leaked .tmp files in dataDir.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leaked temp compaction file: %s", e.Name())
		}
	}

	// Reopen and verify all recent records including sentinels survived with zero loss.
	st2, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer st2.Close()

	sp, _, me, lg := st2.Counts()
	if sp != capSize || me != capSize || lg != capSize {
		t.Fatalf("expected full rings (%d) after reload, got spans=%d metrics=%d logs=%d", capSize, sp, me, lg)
	}
	if _, ok := st2.GetTrace("deadbeefdeadbeefdeadbeefdeadbeef"); !ok {
		t.Fatalf("sentinel span lost during async compaction")
	}
	mRes := st2.QueryMetrics("sentinel.metric", "", "", 10, 0)
	if len(mRes.Points) != 1 || mRes.Points[0].Value != 777 {
		t.Fatalf("sentinel metric lost during async compaction: %+v", mRes)
	}
	lRes := st2.QueryLogs("", "", "ERROR", "", "sentinel-log", 10, 0)
	if len(lRes.Logs) != 1 || lRes.Logs[0].Body != "sentinel-log" {
		t.Fatalf("sentinel log lost during async compaction: %+v", lRes)
	}
}

func TestConcurrentAppendClearCompactSync(t *testing.T) {
	dir := t.TempDir()
	const capSize = 100
	st, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}

	now := time.Now().UnixNano()
	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Continuous writers repeatedly exceeding 2*capSize to keep async compaction active.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				seq := wid*100000 + i
				ts := now + int64(seq)
				st.AppendSpans([]SpanRecord{{
					TraceID:           fmt.Sprintf("%032x", seq+1),
					SpanID:            fmt.Sprintf("%016x", seq+1),
					Name:              "stress-span",
					Service:           "stress-svc",
					StartTimeUnixNano: ts,
					EndTimeUnixNano:   ts + 1000,
					StatusCode:        "OK",
				}})
				st.AppendMetrics([]MetricRecord{{
					Name:         "stress.metric",
					Type:         "gauge",
					Service:      "stress-svc",
					TimeUnixNano: ts,
					Value:        float64(i),
				}})
				st.AppendLogs([]LogRecord{{
					TimeUnixNano:   ts,
					SeverityNumber: 9,
					SeverityText:   "INFO",
					Body:           "stress-log",
					Service:        "stress-svc",
				}})
			}
		}(w)
	}

	// Interleave Clear() and CompactSync() calls while async compactions are actively firing.
	var opErr error
	var errMu sync.Mutex
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if opErr == nil {
			opErr = err
		}
		errMu.Unlock()
	}

	var ctrlWG sync.WaitGroup
	ctrlWG.Add(2)
	go func() {
		defer ctrlWG.Done()
		signals := []string{"traces", "metrics", "logs", "all"}
		for i := 0; i < 12; i++ {
			time.Sleep(5 * time.Millisecond)
			recordErr(st.Clear(signals[i%len(signals)]))
		}
	}()
	go func() {
		defer ctrlWG.Done()
		for i := 0; i < 12; i++ {
			time.Sleep(5 * time.Millisecond)
			recordErr(st.CompactSync())
		}
	}()

	ctrlWG.Wait()
	close(stop)
	wg.Wait()

	if opErr != nil {
		t.Fatalf("concurrent Clear/CompactSync error: %v", opErr)
	}

	// Write final post-stress marker, CompactSync, and Close cleanly.
	markerTs := now + 9_999_999_999
	st.AppendSpans([]SpanRecord{{
		TraceID:           "feedfacefeedfacefeedfacefeedface",
		SpanID:            "feedfacefeedface",
		Name:              "post-stress",
		Service:           "stress-svc",
		StartTimeUnixNano: markerTs,
		EndTimeUnixNano:   markerTs + 1000,
		StatusCode:        "OK",
	}})
	st.AppendMetrics([]MetricRecord{{
		Name:         "post.stress.metric",
		Type:         "gauge",
		Service:      "stress-svc",
		TimeUnixNano: markerTs,
		Value:        987.65,
		Attributes:   map[string]any{"phase": "post-stress"},
	}})
	if err := st.CompactSync(); err != nil {
		t.Fatalf("final CompactSync: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify no leaked .tmp files remain.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leaked temp compaction file: %s", e.Name())
		}
	}

	// Reopen cleanly and confirm WAL integrity.
	st2, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("reopen after stress: %v", err)
	}
	defer st2.Close()

	if _, ok := st2.GetTrace("feedfacefeedfacefeedfacefeedface"); !ok {
		t.Fatalf("expected post-stress marker span to survive reopen")
	}
	mRes := st2.QueryMetrics("post.stress.metric", "", "", 10, 0)
	if len(mRes.Points) != 1 || mRes.Points[0].Value != 987.65 || mRes.Points[0].Attributes["phase"] != "post-stress" {
		t.Fatalf("expected post-stress marker metric to survive reopen, got %+v", mRes)
	}
}

func TestTimeWindowFiltering(t *testing.T) {
	// Validate parseTimeWindow helper first.
	for _, tc := range []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{"", 0, false},
		{"all", 0, false},
		{"ALL", 0, false},
		{"15m", 15 * time.Minute, false},
		{"30m", 30 * time.Minute, false},
		{"1h", time.Hour, false},
		{"6h", 6 * time.Hour, false},
		{"24h", 24 * time.Hour, false},
		{"48h", 48 * time.Hour, false},
		{"3d", 72 * time.Hour, false},
		{"7d", 168 * time.Hour, false},
		{"-5m", 0, true},
		{"bogus", 0, true},
		{"d", 0, true},
		{"36501d", 0, true},
		{"1000000d", 0, true},
		{"1e20d", 0, true},
	} {
		got, err := parseTimeWindow(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Fatalf("parseTimeWindow(%q): err=%v wantErr=%v", tc.raw, err, tc.wantErr)
		}
		if !tc.wantErr && got != tc.want {
			t.Fatalf("parseTimeWindow(%q): got=%v want=%v", tc.raw, got, tc.want)
		}
	}

	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{
			"self_monitor":        true,
			"scrape_interval_sec": 5,
			"retention_hours":     168,
			"persist":             false,
		},
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	now := time.Now()
	t5m := now.Add(-5 * time.Minute).UnixNano()
	t30m := now.Add(-30 * time.Minute).UnixNano()
	t2d := now.Add(-48 * time.Hour).UnixNano()

	// Seed 3 age buckets (5m, 30m, 2d) for midbox traces, metrics (process + services), and logs.
	svc.IngestInternalSpans([]core.TelemetrySpan{
		{TraceID: "00000000000000000000000000000011", SpanID: "0000000000000011", Name: "span-2d", Service: "midbox", StartTimeUnixNano: t2d, EndTimeUnixNano: t2d + 1e6, StatusCode: "OK"},
		{TraceID: "00000000000000000000000000000022", SpanID: "0000000000000022", Name: "span-30m", Service: "midbox", StartTimeUnixNano: t30m, EndTimeUnixNano: t30m + 1e6, StatusCode: "OK"},
		{TraceID: "00000000000000000000000000000033", SpanID: "0000000000000033", Name: "span-5m", Service: "midbox", StartTimeUnixNano: t5m, EndTimeUnixNano: t5m + 1e6, StatusCode: "OK"},
	})
	svc.IngestInternalMetrics([]core.TelemetryMetric{
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: t2d, Value: 10},
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: t30m, Value: 20},
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: t5m, Value: 30},
		// redis only has a 2d-old point (to verify empty series safety on 15m window!)
		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: t2d, Value: 50, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "redis"}},
		// kafka has a 5m-old point
		{Name: "midbox.service.ops_per_sec", Unit: "ops/s", Type: "gauge", Service: "midbox", TimeUnixNano: t5m, Value: 12, Attributes: map[string]any{"midbox.project": "default", "midbox.service": "kafka"}},
	})
	svc.IngestInternalLogs([]core.TelemetryLog{
		{TimeUnixNano: t2d, SeverityNumber: 9, SeverityText: "INFO", Body: "log-2d", Service: "midbox"},
		{TimeUnixNano: t30m, SeverityNumber: 9, SeverityText: "INFO", Body: "log-30m", Service: "midbox"},
		{TimeUnixNano: t5m, SeverityNumber: 9, SeverityText: "INFO", Body: "log-5m", Service: "midbox"},
	})

	// Traces window assertions: 15m -> 1, 1h -> 2, 7d -> 3, all -> 3
	for _, tc := range []struct {
		win  string
		want int
	}{
		{"15m", 1},
		{"1h", 2},
		{"7d", 3},
		{"all", 3},
	} {
		rawTr, err := svc.Inspect(context.Background(), "traces", map[string]any{"window": tc.win})
		if err != nil {
			t.Fatalf("traces window=%s: %v", tc.win, err)
		}
		if got := len(rawTr.(TracesResult).Traces); got != tc.want {
			t.Fatalf("traces window=%s: got %d want %d", tc.win, got, tc.want)
		}

		rawMet, err := svc.Inspect(context.Background(), "metrics", map[string]any{"name": "midbox.process.memory_mb", "window": tc.win})
		if err != nil {
			t.Fatalf("metrics series window=%s: %v", tc.win, err)
		}
		if got := len(rawMet.(MetricsResult).Points); got != tc.want {
			t.Fatalf("metrics series window=%s: got %d want %d", tc.win, got, tc.want)
		}

		rawCat, err := svc.Inspect(context.Background(), "metrics", map[string]any{"window": tc.win})
		if err != nil {
			t.Fatalf("metrics catalog window=%s: %v", tc.win, err)
		}
		for _, s := range rawCat.(MetricsResult).Series {
			if s.Name == "midbox.process.memory_mb" && s.PointCount != tc.want {
				t.Fatalf("metrics catalog window=%s: memory_mb PointCount=%d want %d", tc.win, s.PointCount, tc.want)
			}
		}

		rawLg, err := svc.Inspect(context.Background(), "logs", map[string]any{"window": tc.win})
		if err != nil {
			t.Fatalf("logs window=%s: %v", tc.win, err)
		}
		if got := len(rawLg.(LogsResult).Logs); got != tc.want {
			t.Fatalf("logs window=%s: got %d want %d", tc.win, got, tc.want)
		}

		rawDash, err := svc.Inspect(context.Background(), "self_dashboard", map[string]any{"window": tc.win})
		if err != nil {
			t.Fatalf("self_dashboard window=%s: %v", tc.win, err)
		}
		dash := rawDash.(SelfDashboardResult)
		if dash.Window != tc.win || dash.RetentionHours != 168 {
			t.Fatalf("self_dashboard window=%s metadata mismatch: window=%q retention=%d", tc.win, dash.Window, dash.RetentionHours)
		}
		if got := len(dash.Process["midbox.process.memory_mb"].Points); got != tc.want {
			t.Fatalf("self_dashboard process window=%s: got %d want %d", tc.win, got, tc.want)
		}
		if got := len(dash.RecentTraces); got != tc.want {
			t.Fatalf("self_dashboard traces window=%s: got %d want %d", tc.win, got, tc.want)
		}
		if got := len(dash.RecentLogs); got != tc.want {
			t.Fatalf("self_dashboard logs window=%s: got %d want %d", tc.win, got, tc.want)
		}
		if tc.win == "15m" {
			// redis points are outside 15m; must return clean empty slice without crashing.
			foundRedis := false
			for _, se := range dash.Services {
				if se.Service == "redis" {
					foundRedis = true
					if se.Series["ops_per_sec"] == nil || len(se.Series["ops_per_sec"]) != 0 {
						t.Fatalf("expected non-nil empty series for redis on 15m window, got %+v", se.Series["ops_per_sec"])
					}
				}
			}
			if !foundRedis {
				t.Fatalf("expected redis entry with empty series on 15m window")
			}
		}
	}

	// Verify explicit since_ns overrides window.
	rawSince, err := svc.Inspect(context.Background(), "logs", map[string]any{"since_ns": now.Add(-10 * time.Minute).UnixNano()})
	if err != nil || len(rawSince.(LogsResult).Logs) != 1 {
		t.Fatalf("expected 1 log with since_ns=10m ago, err=%v res=%+v", err, rawSince)
	}

	// Verify invalid window returns an error.
	if _, err := svc.Inspect(context.Background(), "traces", map[string]any{"window": "not-a-window"}); err == nil {
		t.Fatalf("expected error on invalid window")
	}
}

func TestOptionDefaultsAndBounds(t *testing.T) {
	svc := New().(*Service)
	meta := svc.Meta()
	checked := map[string]bool{}
	for _, opt := range meta.Options {
		switch opt.Key {
		case "scrape_interval_sec":
			checked[opt.Key] = true
			if opt.Default != 20 {
				t.Fatalf("option scrape_interval_sec default = %v, want 20", opt.Default)
			}
		case "retention_hours":
			checked[opt.Key] = true
			if opt.Default != 6 {
				t.Fatalf("option retention_hours default = %v, want 6", opt.Default)
			}
		case "max_records":
			checked[opt.Key] = true
			if opt.Default != 10000 {
				t.Fatalf("option max_records default = %v, want 10000", opt.Default)
			}
			if !strings.Contains(opt.Description, "100-500000") {
				t.Fatalf("option max_records description %q missing (100-500000)", opt.Description)
			}
		case "max_spans", "max_metrics", "max_logs":
			checked[opt.Key] = true
			if opt.Default != 0 || opt.OverrideOf != "max_records" {
				t.Fatalf("option %s default=%v override_of=%q, want default=0 override_of=max_records", opt.Key, opt.Default, opt.OverrideOf)
			}
		}
	}
	if len(checked) != 6 {
		t.Fatalf("expected all 6 core options in Meta(), found %v", checked)
	}

	// Default options on Start() must resolve to scrape=20s, retention=6h, caps=(10000,10000,10000).
	port1 := freePort(t)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port1,
		DataDir: t.TempDir(),
		Options: map[string]any{"persist": false, "grpc_port": 0},
	}); err != nil {
		t.Fatalf("start with defaults: %v", err)
	}
	if svc.scrapeIntervalSec != 20 || svc.retentionHours != 6 || svc.maxSpans != 10000 || svc.maxMetrics != 10000 || svc.maxLogs != 10000 {
		t.Fatalf("defaults = (scrape=%d, retention=%d, caps=%d/%d/%d), want (20, 6, 10000/10000/10000)",
			svc.scrapeIntervalSec, svc.retentionHours, svc.maxSpans, svc.maxMetrics, svc.maxLogs)
	}
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop default svc: %v", err)
	}

	// Shared max_records with selective per-signal override and clamping to [100, 500000].
	svc2 := New().(*Service)
	port2 := freePort(t)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port2,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"persist":     false,
			"grpc_port":   0,
			"max_records": 30000,
			"max_spans":   999999,
			"max_metrics": 0, // inherits max_records (30000)
			"max_logs":    10,
		},
	}); err != nil {
		t.Fatalf("start with bounded caps: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()
	if svc2.maxSpans != 500000 || svc2.maxMetrics != 30000 || svc2.maxLogs != 100 {
		t.Fatalf("resolved caps = (%d, %d, %d), want (500000, 30000, 100)", svc2.maxSpans, svc2.maxMetrics, svc2.maxLogs)
	}
}

func TestQueryLogsComponentFilterAndDiscovery(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"persist": false, "self_monitor": false},
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	now := time.Now().UnixNano()
	svc.store.AppendLogs([]LogRecord{
		{
			TimeUnixNano: now + 1, SeverityNumber: 9, SeverityText: "INFO",
			Body: "AOF replayed", Service: "midbox",
			Attributes: map[string]any{"midbox.service": "redis", "midbox.event": "aof.replayed"},
		},
		{
			TimeUnixNano: now + 2, SeverityNumber: 9, SeverityText: "INFO",
			Body: "topic created", Service: "midbox",
			Attributes: map[string]any{"midbox.service": "kafka", "midbox.event": "topic.created"},
		},
		{
			TimeUnixNano: now + 3, SeverityNumber: 13, SeverityText: "WARN",
			Body: "bucket warning", Service: "midbox",
			Attributes: map[string]any{"midbox.service": "s3", "midbox.event": "bucket.created"},
		},
		{
			TimeUnixNano: now + 4, SeverityNumber: 17, SeverityText: "ERROR",
			Body: "invoice charge failed", Service: "billing-api",
			Attributes: map[string]any{"component": "billing"},
		},
		{
			TimeUnixNano: now + 5, SeverityNumber: 9, SeverityText: "INFO",
			Body: "token refreshed", Service: "auth-api",
			Attributes: map[string]any{"subsystem": "auth-worker"},
		},
		{
			TimeUnixNano: now + 6, SeverityNumber: 9, SeverityText: "INFO",
			Body: "request handled", Service: "gateway", ScopeName: "otelhttp",
		},
		{
			TimeUnixNano: now + 7, SeverityNumber: 9, SeverityText: "INFO",
			Body: "plain log without component", Service: "misc-svc",
		},
	})

	wantComponents := []string{"auth-worker", "billing", "kafka", "otelhttp", "redis", "s3"}
	checkComponents := func(label string, got []string) {
		t.Helper()
		if len(got) != len(wantComponents) {
			t.Fatalf("%s: components = %v, want %v", label, got, wantComponents)
		}
		for i := range wantComponents {
			if got[i] != wantComponents[i] {
				t.Fatalf("%s: components[%d] = %q, want %q (all=%v)", label, i, got[i], wantComponents[i], got)
			}
		}
	}

	// Unfiltered query discovers all components in sorted order.
	all := svc.store.QueryLogs("", "", "", "", "", 50, 0)
	if all.Total != 7 || len(all.Logs) != 7 {
		t.Fatalf("expected 7 logs, got total=%d len=%d", all.Total, len(all.Logs))
	}
	checkComponents("unfiltered", all.Components)

	// Case-insensitive filtering against midbox.service, component, subsystem, and scope.
	cases := []struct {
		filter   string
		wantBody string
	}{
		{"REDIS", "AOF replayed"},
		{"billing", "invoice charge failed"},
		{"AUTH-WORKER", "token refreshed"},
		{"OtelHTTP", "request handled"},
	}
	for _, tc := range cases {
		res := svc.store.QueryLogs("", tc.filter, "", "", "", 50, 0)
		if res.Total != 1 || len(res.Logs) != 1 || res.Logs[0].Body != tc.wantBody {
			t.Fatalf("component=%q: got total=%d logs=%+v, want body=%q", tc.filter, res.Total, res.Logs, tc.wantBody)
		}
		// Components list must still include all discovered components even while filtered.
		checkComponents("filtered:"+tc.filter, res.Components)
	}

	// Verify Inspector action wires component parameter end-to-end.
	raw, err := svc.Inspect(context.Background(), "logs", map[string]any{"component": "kafka"})
	if err != nil {
		t.Fatalf("inspect logs component=kafka: %v", err)
	}
	res := raw.(LogsResult)
	if res.Total != 1 || len(res.Logs) != 1 || res.Logs[0].Body != "topic created" {
		t.Fatalf("inspect component=kafka: unexpected result %+v", res)
	}
	checkComponents("inspect:kafka", res.Components)
}

func BenchmarkStoreAppendMetricsAtCap50k(b *testing.B) {
	const capSize = 50_000
	st, err := OpenStoreWithRetention(b.TempDir(), false, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	baseTs := time.Now().UnixNano()
	// Pre-fill ring to full 50,000 capacity so every benchmark op performs steady-state eviction.
	batch := make([]MetricRecord, 1000)
	for filled := 0; filled < capSize; filled += len(batch) {
		for j := range batch {
			idx := filled + j
			batch[j] = MetricRecord{
				Name:         fmt.Sprintf("midbox.metric.%d", idx%32),
				Type:         "gauge",
				Service:      "midbox",
				TimeUnixNano: baseTs + int64(idx),
				Value:        float64(idx),
			}
		}
		st.AppendMetrics(batch)
	}

	metricNames := make([]string, 32)
	for i := range metricNames {
		metricNames[i] = fmt.Sprintf("midbox.metric.%d", i)
	}
	rec := []MetricRecord{{
		Name:         metricNames[0],
		Type:         "gauge",
		Service:      "midbox",
		TimeUnixNano: baseTs + capSize + 1,
		Value:        42.5,
	}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec[0].Name = metricNames[i%len(metricNames)]
		rec[0].TimeUnixNano = baseTs + int64(capSize+i+1)
		st.AppendMetrics(rec)
	}
}

func BenchmarkStoreAppendSpansAtCap50k(b *testing.B) {
	const capSize = 50_000
	st, err := OpenStoreWithRetention(b.TempDir(), false, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	baseTs := time.Now().UnixNano()
	// Pre-fill ring to full 50,000 capacity so every benchmark op performs steady-state eviction.
	batch := make([]SpanRecord, 1000)
	for filled := 0; filled < capSize; filled += len(batch) {
		for j := range batch {
			idx := filled + j
			batch[j] = SpanRecord{
				TraceID:           fmt.Sprintf("%032x", idx%1000+1),
				SpanID:            fmt.Sprintf("%016x", idx+1),
				Name:              "GET /bench",
				Service:           "midbox",
				StartTimeUnixNano: baseTs + int64(idx),
				EndTimeUnixNano:   baseTs + int64(idx) + 1000,
				StatusCode:        "OK",
			}
		}
		st.AppendSpans(batch)
	}

	traceIDs := make([]string, 1000)
	for i := range traceIDs {
		traceIDs[i] = fmt.Sprintf("%032x", i+1)
	}
	rec := []SpanRecord{{
		TraceID:           traceIDs[0],
		SpanID:            "0000000000000001",
		Name:              "GET /bench",
		Service:           "midbox",
		StartTimeUnixNano: baseTs + capSize + 1,
		EndTimeUnixNano:   baseTs + capSize + 1001,
		StatusCode:        "OK",
	}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec[0].TraceID = traceIDs[i%len(traceIDs)]
		rec[0].StartTimeUnixNano = baseTs + int64(capSize+i+1)
		rec[0].EndTimeUnixNano = rec[0].StartTimeUnixNano + 1000
		st.AppendSpans(rec)
	}
}

func buildSelfMonitorMetricBatch(services []string, resAttrs map[string]any, ts int64, tick int) []MetricRecord {
	recs := make([]MetricRecord, 0, 3+len(services)*6)
	recs = append(recs,
		MetricRecord{
			Name:               "midbox.process.memory_mb",
			Description:        "MidBox Go heap allocation in megabytes",
			Unit:               "MB",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       ts,
			Value:              24.5 + float64(tick%20)*0.25,
			ResourceAttributes: resAttrs,
		},
		MetricRecord{
			Name:               "midbox.process.goroutines",
			Description:        "Active goroutines in MidBox process",
			Unit:               "1",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       ts,
			Value:              float64(64 + tick%16),
			ResourceAttributes: resAttrs,
		},
		MetricRecord{
			Name:               "midbox.services.running",
			Description:        "Number of running middleware instances across MidBox namespaces",
			Unit:               "1",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       ts,
			Value:              float64(len(services)),
			ResourceAttributes: resAttrs,
		},
	)
	for si, svc := range services {
		attrs := map[string]any{
			"midbox.project": "default",
			"midbox.service": svc,
		}
		recs = append(recs,
			MetricRecord{
				Name:               "midbox.service.ops_total",
				Description:        "Total operations processed by middleware instance",
				Unit:               "1",
				Type:               "sum",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64((tick+1)*100 + si),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			MetricRecord{
				Name:               "midbox.service.ops_per_sec",
				Description:        "Operations per second of middleware instance across the scrape interval",
				Unit:               "ops/s",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64(10 + (tick+si)%50),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			MetricRecord{
				Name:               "midbox.service.connections",
				Description:        "Active client connections to middleware instance",
				Unit:               "1",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64(2 + si%5),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			MetricRecord{
				Name:               "midbox.service.errors_total",
				Description:        "Total error count recorded by middleware instance",
				Unit:               "1",
				Type:               "sum",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64(tick / 100),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			MetricRecord{
				Name:               "midbox.service.storage_bytes",
				Description:        "Disk or memory storage footprint in bytes",
				Unit:               "By",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64(4096 * (si + 1)),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			MetricRecord{
				Name:               "midbox.service.items",
				Description:        "Stored item/key/record count in middleware instance",
				Unit:               "1",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       ts,
				Value:              float64(500 + tick + si),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
		)
	}
	return recs
}

func TestMetricsSeriesInterningMemoryAndDisk(t *testing.T) {
	dir := t.TempDir()
	const capSize = 50_000
	services := []string{"redis", "kafka", "es", "mongo", "s3", "mqtt", "smtp", "rabbitmq", "nats", "otlp"}
	resAttrs := map[string]any{
		"service.name":    "midbox",
		"service.version": "0.1.0",
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}

	// Establish clean baseline heap before allocating the 50k-metric store.
	runtime.GC()
	runtime.GC()
	var beforeMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)

	st, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}

	baseTs := time.Now().Add(-2 * time.Hour).UnixNano()
	const batchSize = 63 // 3 process + 10 services * 6 metrics = 63 series
	ticks := capSize/batchSize + 2
	for tick := 0; tick < ticks; tick++ {
		ts := baseTs + int64(tick)*int64(5*time.Second)
		st.AppendMetrics(buildSelfMonitorMetricBatch(services, resAttrs, ts, tick))
	}
	if err := st.CompactSync(); err != nil {
		t.Fatalf("CompactSync: %v", err)
	}

	runtime.GC()
	runtime.GC()
	var afterMem runtime.MemStats
	runtime.ReadMemStats(&afterMem)

	var heapDeltaBytes int64
	if afterMem.HeapAlloc > beforeMem.HeapAlloc {
		heapDeltaBytes = int64(afterMem.HeapAlloc - beforeMem.HeapAlloc)
	}
	heapDeltaMB := float64(heapDeltaBytes) / (1024 * 1024)

	info, err := os.Stat(filepath.Join(dir, metricsFileName))
	if err != nil {
		t.Fatalf("stat metrics.jsonl: %v", err)
	}
	diskBytes := info.Size()
	diskMB := float64(diskBytes) / (1024 * 1024)

	t.Logf("50k metrics (63 series): live heap delta = %.2f MiB (%d bytes), metrics.jsonl = %.2f MiB (%d bytes)",
		heapDeltaMB, heapDeltaBytes, diskMB, diskBytes)

	if diskBytes >= 4*1024*1024 {
		t.Fatalf("metrics.jsonl too large: %d bytes (%.2f MiB), want < 4 MiB", diskBytes, diskMB)
	}
	if heapDeltaBytes >= 10*1024*1024 {
		t.Fatalf("live heap delta too large: %d bytes (%.2f MiB), want < 10 MiB", heapDeltaBytes, heapDeltaMB)
	}

	st.mu.RLock()
	seriesCount := len(st.seriesByKey)
	seriesIDCount := len(st.seriesByID)
	resCount := st.resources.len()
	st.mu.RUnlock()
	if seriesCount != 63 || seriesIDCount != 63 {
		t.Fatalf("expected 63 interned series, got byKey=%d byID=%d", seriesCount, seriesIDCount)
	}
	if resCount != 1 {
		t.Fatalf("expected 1 interned resource entry, got %d", resCount)
	}

	dashBefore := st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", "all", 120, 15, 0)
	catBefore := st.QueryMetrics("", "", "", 100, 0)
	opsBefore := st.QueryMetrics("midbox.service.ops_total", "midbox", "", 50, 0)

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from compact WAL and verify 100% identical recovery of all 50,000 points.
	st2, err := OpenStoreWithRetention(dir, true, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer st2.Close()

	_, _, me, _ := st2.Counts()
	if me != capSize {
		t.Fatalf("reopened metrics count = %d, want %d", me, capSize)
	}

	dashAfter := st2.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", "all", 120, 15, 0)
	catAfter := st2.QueryMetrics("", "", "", 100, 0)
	opsAfter := st2.QueryMetrics("midbox.service.ops_total", "midbox", "", 50, 0)

	b1, _ := json.Marshal(dashBefore)
	b2, _ := json.Marshal(dashAfter)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("SelfDashboard mismatch after compact WAL reload")
	}
	c1, _ := json.Marshal(catBefore)
	c2, _ := json.Marshal(catAfter)
	if !bytes.Equal(c1, c2) {
		t.Fatalf("QueryMetrics catalog mismatch after compact WAL reload")
	}
	o1, _ := json.Marshal(opsBefore)
	o2, _ := json.Marshal(opsAfter)
	if !bytes.Equal(o1, o2) {
		t.Fatalf("QueryMetrics points mismatch after compact WAL reload")
	}
	runtime.KeepAlive(st)
}

func TestMetricsLegacyWALBackwardsCompatAndUpgrade(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UnixNano()
	resAttrs := map[string]any{
		"service.name":    "midbox",
		"service.version": "0.1.0",
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}

	// Write 200 legacy flat MetricRecord JSONL lines (gauge, sum, and histogram).
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for i := 0; i < 190; i++ {
		rec := MetricRecord{
			Name:               "midbox.service.ops_total",
			Description:        "Total operations processed by middleware instance",
			Unit:               "1",
			Type:               "sum",
			Service:            "midbox",
			TimeUnixNano:       now - int64(200-i)*int64(time.Second),
			Value:              float64(i * 10),
			Attributes:         map[string]any{"midbox.project": "default", "midbox.service": "redis"},
			ResourceAttributes: resAttrs,
		}
		if err := enc.Encode(rec); err != nil {
			t.Fatalf("encode legacy gauge/sum: %v", err)
		}
	}
	for i := 0; i < 10; i++ {
		rec := MetricRecord{
			Name:               "http.server.duration",
			Description:        "HTTP request latency histogram",
			Unit:               "ms",
			Type:               "histogram",
			Service:            "api-gateway",
			ScopeName:          "otelhttp",
			TimeUnixNano:       now - int64(10-i)*int64(time.Second),
			Value:              float64(25 + i),
			Count:              10,
			Sum:                float64((25 + i) * 10),
			BucketCounts:       []uint64{2, 5, 3},
			ExplicitBounds:     []float64{10, 50},
			Attributes:         map[string]any{"http.route": "/checkout"},
			ResourceAttributes: map[string]any{"service.name": "api-gateway"},
		}
		if err := enc.Encode(rec); err != nil {
			t.Fatalf("encode legacy histogram: %v", err)
		}
	}

	walPath := filepath.Join(dir, metricsFileName)
	if err := os.WriteFile(walPath, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write legacy metrics.jsonl: %v", err)
	}
	legacySize := int64(buf.Len())

	// Opening the Store must recover 100% of records AND auto-compact into compact WAL format.
	st, err := OpenStoreWithRetention(dir, true, 1000, 1000, 1000, DefaultRetention)
	if err != nil {
		t.Fatalf("OpenStore on legacy WAL: %v", err)
	}

	_, _, me, _ := st.Counts()
	if me != 200 {
		t.Fatalf("expected 200 recovered legacy metrics, got %d", me)
	}
	histRes := st.QueryMetrics("http.server.duration", "api-gateway", "", 20, 0)
	if len(histRes.Points) != 10 {
		t.Fatalf("expected 10 histogram points, got %d", len(histRes.Points))
	}
	hp := histRes.Points[9]
	if hp.Count != 10 || hp.Sum != 340 || len(hp.BucketCounts) != 3 || hp.BucketCounts[1] != 5 || len(hp.ExplicitBounds) != 2 || hp.Attributes["http.route"] != "/checkout" {
		t.Fatalf("histogram point mismatch after legacy load: %+v", hp)
	}

	upgradedRaw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read upgraded metrics.jsonl: %v", err)
	}
	upgradedSize := int64(len(upgradedRaw))
	t.Logf("legacy WAL upgrade: %d bytes -> %d bytes (%.1fx smaller)", legacySize, upgradedSize, float64(legacySize)/float64(upgradedSize))
	if upgradedSize >= legacySize/2 {
		t.Fatalf("expected upgraded compact WAL to shrink by >2x: legacy=%d upgraded=%d", legacySize, upgradedSize)
	}
	if !bytes.Contains(upgradedRaw, []byte(`"_t":"s"`)) || !bytes.Contains(upgradedRaw, []byte(`"_t":"p"`)) {
		t.Fatalf("expected upgraded WAL to contain compact _t:s and _t:p records")
	}

	// Append a new point after upgrade, close, reopen, and verify both old + new survive cleanly.
	st.AppendMetrics([]MetricRecord{{
		Name:               "midbox.service.ops_total",
		Description:        "Total operations processed by middleware instance",
		Unit:               "1",
		Type:               "sum",
		Service:            "midbox",
		TimeUnixNano:       now + int64(time.Second),
		Value:              9999,
		Attributes:         map[string]any{"midbox.project": "default", "midbox.service": "redis"},
		ResourceAttributes: resAttrs,
	}})
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := OpenStoreWithRetention(dir, true, 1000, 1000, 1000, DefaultRetention)
	if err != nil {
		t.Fatalf("reopen upgraded store: %v", err)
	}
	defer st2.Close()

	_, _, me2, _ := st2.Counts()
	if me2 != 201 {
		t.Fatalf("expected 201 metrics after reopen, got %d", me2)
	}
	opsRes := st2.QueryMetrics("midbox.service.ops_total", "midbox", "", 5, 0)
	if len(opsRes.Points) != 5 || opsRes.Points[4].Value != 9999 {
		t.Fatalf("expected newly appended metric after upgrade to survive reopen, got %+v", opsRes.Points)
	}
}

func TestMetricsHighCardinalityRefCountPruning(t *testing.T) {
	dir := t.TempDir()
	const maxCap = 200
	st, err := OpenStoreWithRetention(dir, true, maxCap, maxCap, maxCap, DefaultRetention)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer st.Close()

	baseTs := time.Now().UnixNano()
	for i := 0; i < 2000; i++ {
		st.AppendMetrics([]MetricRecord{{
			Name:         "ephemeral.metric",
			Type:         "gauge",
			Service:      "card-svc",
			TimeUnixNano: baseTs + int64(i),
			Value:        float64(i),
			Attributes:   map[string]any{"req.id": fmt.Sprintf("req-%d", i)},
			ResourceAttributes: map[string]any{
				"service.name": "card-svc",
				"instance.id":  fmt.Sprintf("inst-%d", i),
			},
		}})
	}
	st.WaitCompaction()

	st.mu.RLock()
	byKey := len(st.seriesByKey)
	byID := len(st.seriesByID)
	written := len(st.metricsWrittenSeries)
	resLen := st.resources.len()
	st.mu.RUnlock()

	if byKey > maxCap || byID > maxCap || written > maxCap || resLen > maxCap {
		t.Fatalf("cardinality leak: byKey=%d byID=%d written=%d resources=%d (all must be <= %d)",
			byKey, byID, written, resLen, maxCap)
	}
	if byKey != maxCap || byID != maxCap {
		t.Fatalf("expected exactly %d live unique series, got byKey=%d byID=%d", maxCap, byKey, byID)
	}

	// Expire everything and verify ref-counted maps drain completely to 0.
	_, expMe, _ := st.ExpireBefore(baseTs + 10_000)
	if expMe != maxCap {
		t.Fatalf("expected %d expired metrics, got %d", maxCap, expMe)
	}
	st.WaitCompaction()
	st.mu.RLock()
	if len(st.seriesByKey) != 0 || len(st.seriesByID) != 0 || len(st.metricsWrittenSeries) != 0 || st.resources.len() != 0 {
		t.Fatalf("expected 0 interned entries after expiry, got byKey=%d byID=%d written=%d res=%d",
			len(st.seriesByKey), len(st.seriesByID), len(st.metricsWrittenSeries), st.resources.len())
	}
	st.mu.RUnlock()

	// Also verify span & log resourceInterner pruning under eviction and Clear.
	for i := 0; i < 500; i++ {
		st.AppendSpans([]SpanRecord{{
			TraceID:            fmt.Sprintf("%032x", i+1),
			SpanID:             fmt.Sprintf("%016x", i+1),
			Name:               "span",
			Service:            "s",
			StartTimeUnixNano:  baseTs + int64(i),
			EndTimeUnixNano:    baseTs + int64(i) + 10,
			StatusCode:         "OK",
			ResourceAttributes: map[string]any{"pod": fmt.Sprintf("pod-span-%d", i)},
		}})
		st.AppendLogs([]LogRecord{{
			TimeUnixNano:       baseTs + int64(i),
			SeverityNumber:     9,
			SeverityText:       "INFO",
			Body:               "msg",
			Service:            "s",
			ResourceAttributes: map[string]any{"pod": fmt.Sprintf("pod-log-%d", i)},
		}})
	}
	st.WaitCompaction()
	st.mu.RLock()
	if got := st.resources.len(); got > maxCap*2 {
		t.Fatalf("span/log resource interner leak: got %d, want <= %d", got, maxCap*2)
	}
	st.mu.RUnlock()

	if err := st.Clear("all"); err != nil {
		t.Fatalf("Clear(all): %v", err)
	}
	st.mu.RLock()
	if st.resources.len() != 0 {
		t.Fatalf("expected 0 resource entries after Clear(all), got %d", st.resources.len())
	}
	st.mu.RUnlock()
}

func TestSelfDashboardFilteredSeriesMetricAndShortHistory(t *testing.T) {
	st, err := OpenStoreWithRetention(t.TempDir(), false, 1000, 10000, 1000, DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	baseTs := time.Now().Add(-10 * time.Minute).UnixNano()
	resAttrs := map[string]any{"service.name": "midbox"}

	// Seed a short historical series in an archived project ("stag") far behind active data.
	for i := 0; i < 3; i++ {
		ts := baseTs + int64(i)*int64(5*time.Second)
		attrs := map[string]any{"midbox.project": "stag", "midbox.service": "redis"}
		st.AppendMetrics([]MetricRecord{
			{Name: "midbox.service.ops_per_sec", Service: "midbox", TimeUnixNano: ts, Value: float64(i + 1), Attributes: attrs, ResourceAttributes: resAttrs},
			{Name: "midbox.service.ops_total", Service: "midbox", TimeUnixNano: ts, Value: float64((i + 1) * 10), Attributes: attrs, ResourceAttributes: resAttrs},
			{Name: "midbox.service.storage_bytes", Service: "midbox", TimeUnixNano: ts, Value: 1024, Attributes: attrs, ResourceAttributes: resAttrs},
		})
	}
	// Seed 200 newer ticks for active "default" services.
	for tick := 1; tick <= 200; tick++ {
		ts := baseTs + int64(tick+10)*int64(5*time.Second)
		st.AppendMetrics(buildSelfMonitorMetricBatch([]string{"redis", "postgres"}, resAttrs, ts, tick))
	}

	full := st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", "all", 50, 15, 0)
	filtered := st.QuerySelfDashboardFiltered(true, 5, "127.0.0.1:4318", "", "all", 50, 15, 0, "storage_bytes")

	if filtered.Totals != full.Totals {
		t.Fatalf("totals mismatch:\nfiltered=%+v\nfull=%+v", filtered.Totals, full.Totals)
	}
	if len(filtered.Services) != len(full.Services) {
		t.Fatalf("service count mismatch: got %d want %d", len(filtered.Services), len(full.Services))
	}
	for i := range full.Services {
		fs, gs := full.Services[i], filtered.Services[i]
		if gs.Service != fs.Service || gs.Project != fs.Project ||
			gs.OpsPerSec != fs.OpsPerSec || gs.OpsTotal != fs.OpsTotal ||
			gs.Connections != fs.Connections || gs.ErrorsTotal != fs.ErrorsTotal ||
			gs.StorageBytes != fs.StorageBytes || gs.Items != fs.Items ||
			gs.LastSeenNs != fs.LastSeenNs {
			t.Fatalf("scalar mismatch for %s/%s: got %+v want %+v", fs.Project, fs.Service, gs, fs)
		}
		if len(gs.Series) != 1 {
			t.Fatalf("expected only 1 series key for %s/%s, got %d (%v)", fs.Project, fs.Service, len(gs.Series), gs.Series)
		}
		if len(gs.Series["storage_bytes"]) != len(fs.Series["storage_bytes"]) {
			t.Fatalf("storage_bytes len mismatch for %s/%s: got %d want %d", fs.Project, fs.Service, len(gs.Series["storage_bytes"]), len(fs.Series["storage_bytes"]))
		}
		if fs.Project == "stag" && len(gs.Series["storage_bytes"]) != 3 {
			t.Fatalf("expected stag/redis short history to keep all 3 points, got %d", len(gs.Series["storage_bytes"]))
		}
	}
}

func TestSelfDashboardCacheInvalidation(t *testing.T) {
	st, err := OpenStoreWithRetention(t.TempDir(), false, 1000, 1000, 1000, DefaultRetention)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixNano()
	st.AppendMetrics([]MetricRecord{
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: now - 10e9, Value: 4.1},
	})

	first := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
	if got := len(first.Process["midbox.process.memory_mb"].Points); got != 1 {
		t.Fatalf("expected 1 point initially, got %d", got)
	}

	// Repeated query with unchanged store state must hit cache (0 allocations).
	allocs := testing.AllocsPerRun(50, func() {
		res := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
		if len(res.Process["midbox.process.memory_mb"].Points) != 1 {
			t.Fatalf("unexpected cached point count")
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs on cache hit, got %.1f", allocs)
	}

	// Metric write invalidates cache.
	st.AppendMetrics([]MetricRecord{
		{Name: "midbox.process.memory_mb", Unit: "MB", Type: "gauge", Service: "midbox", TimeUnixNano: now - 5e9, Value: 4.2},
	})
	afterMetric := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
	if got := len(afterMetric.Process["midbox.process.memory_mb"].Points); got != 2 {
		t.Fatalf("expected 2 points after AppendMetrics, got %d", got)
	}

	// Span and log writes invalidate cache.
	st.AppendSpans([]SpanRecord{
		{TraceID: "00000000000000000000000000000099", SpanID: "0000000000000099", Name: "op", Service: "midbox", StartTimeUnixNano: now - 4e9, EndTimeUnixNano: now - 3e9, StatusCode: "OK"},
	})
	st.AppendLogs([]LogRecord{
		{TimeUnixNano: now - 3e9, SeverityNumber: 9, SeverityText: "INFO", Body: "started", Service: "midbox"},
	})
	afterTraceLog := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
	if afterTraceLog.Totals.MidboxTraces != 1 || afterTraceLog.Totals.MidboxLogs != 1 {
		t.Fatalf("expected trace=1 log=1 after writes, got %+v", afterTraceLog.Totals)
	}

	// Expiry invalidates cache.
	st.ExpireBefore(now - 6e9)
	afterExpire := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
	if got := len(afterExpire.Process["midbox.process.memory_mb"].Points); got != 1 {
		t.Fatalf("expected 1 point after ExpireBefore, got %d", got)
	}

	// Clear invalidates cache.
	if err := st.Clear("all"); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	afterClear := st.QuerySelfDashboardFiltered(true, 20, "127.0.0.1:4318", "", "all", 120, 15, 0, "ops_per_sec")
	if got := len(afterClear.Process["midbox.process.memory_mb"].Points); got != 0 || afterClear.Totals.MidboxTraces != 0 || afterClear.Totals.MidboxLogs != 0 {
		t.Fatalf("expected empty dashboard after Clear, got points=%d totals=%+v", got, afterClear.Totals)
	}
}

func BenchmarkSelfDashboard50k(b *testing.B) {
	const capSize = 50_000
	st, err := OpenStoreWithRetention(b.TempDir(), false, capSize, capSize, capSize, DefaultRetention)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()

	services := []string{"redis", "kafka", "es", "mongo", "s3", "mqtt", "smtp", "rabbitmq", "nats", "otlp"}
	resAttrs := map[string]any{
		"service.name":    "midbox",
		"service.version": "0.1.0",
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}
	baseTs := time.Now().Add(-2 * time.Hour).UnixNano()
	ticks := capSize/63 + 2
	for tick := 0; tick < ticks; tick++ {
		ts := baseTs + int64(tick)*int64(5*time.Second)
		st.AppendMetrics(buildSelfMonitorMetricBatch(services, resAttrs, ts, tick))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := st.QuerySelfDashboard(true, 5, "127.0.0.1:4318", "", "all", 120, 15, 0)
		if len(res.Services) != len(services) {
			b.Fatalf("unexpected services count: %d", len(res.Services))
		}
	}
}
