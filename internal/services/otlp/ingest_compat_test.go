package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/leo/midbox/internal/core"
)

func buildGRPCFrame(t *testing.T, payload []byte, compressGzip bool) []byte {
	t.Helper()
	var flag byte
	body := payload
	if compressGzip {
		flag = 1
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write(payload); err != nil {
			t.Fatalf("gzip grpc payload: %v", err)
		}
		if err := gw.Close(); err != nil {
			t.Fatalf("close gzip writer: %v", err)
		}
		body = buf.Bytes()
	}
	frame := make([]byte, 5+len(body))
	frame[0] = flag
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(body)))
	copy(frame[5:], body)
	return frame
}

func newH2CClient() *http.Client {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Protocols: p,
		},
	}
}

func newH2TLSClient(caPool *x509.CertPool) *http.Client {
	p := new(http.Protocols)
	p.SetHTTP2(true)
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Protocols: p,
			TLSClientConfig: &tls.Config{
				RootCAs:    caPool,
				ServerName: "127.0.0.1",
				MinVersion: tls.VersionTLS12,
			},
		},
	}
}

func invokeGRPC(t *testing.T, client *http.Client, url string, payload []byte, compressGzip bool, overrideEnc string) (*http.Response, []byte) {
	t.Helper()
	frame := buildGRPCFrame(t, payload, compressGzip)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(frame))
	if err != nil {
		t.Fatalf("new grpc request: %v", err)
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	if overrideEnc != "" {
		req.Header.Set("Grpc-Encoding", overrideEnc)
	} else if compressGzip {
		req.Header.Set("Grpc-Encoding", "gzip")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do grpc %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read grpc response: %v", err)
	}
	return resp, body
}

func grpcStatusFromResp(resp *http.Response) (string, string) {
	if s := resp.Trailer.Get("Grpc-Status"); s != "" {
		return s, resp.Trailer.Get("Grpc-Message")
	}
	return resp.Header.Get("Grpc-Status"), resp.Header.Get("Grpc-Message")
}

func TestOTLPGRPC_H2C_And_TLS(t *testing.T) {
	tlsMgr, err := core.NewTLSManager("", "", "")
	if err != nil {
		t.Fatalf("new tls manager: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(tlsMgr.CACertPEM()) {
		t.Fatalf("append dev ca pem")
	}

	httpPort := freePort(t)
	grpcPort := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project:   "default",
		Host:      "127.0.0.1",
		Port:      httpPort,
		DataDir:   t.TempDir(),
		TLSConfig: tlsMgr.ServerTLSConfig(),
		Options: map[string]any{
			"grpc_port":    grpcPort,
			"self_monitor": false,
			"persist":      false,
		},
	}); err != nil {
		t.Fatalf("start otlp with grpc: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	if svc.GRPCPort() != grpcPort || svc.GRPCAddr() != fmt.Sprintf("127.0.0.1:%d", grpcPort) {
		t.Fatalf("unexpected grpc addr=%q port=%d", svc.GRPCAddr(), svc.GRPCPort())
	}

	h2cClient := newH2CClient()
	defer h2cClient.CloseIdleConnections()
	tlsClient := newH2TLSClient(caPool)
	defer tlsClient.CloseIdleConnections()

	now := uint64(time.Now().UnixNano())
	h2cBase := "http://" + svc.GRPCAddr()
	tlsBase := "https://" + svc.GRPCAddr()

	// 1. Plaintext HTTP/2 (h2c): Traces (uncompressed), Metrics (gzip), Logs (gzip)
	traceH2C := buildSampleTracesProtobuf("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1", "1111111111111111", "", "grpc-h2c-svc", "GET /grpc-h2c", now, now+20_000_000)
	resp, body := invokeGRPC(t, h2cClient, h2cBase+grpcPathTraces, traceH2C, false, "")
	st, msg := grpcStatusFromResp(resp)
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK || st != "0" || !bytes.Equal(body, emptyGRPCFrame) {
		t.Fatalf("h2c trace failed: proto=%d status=%d grpc-status=%q msg=%q body=%x", resp.ProtoMajor, resp.StatusCode, st, msg, body)
	}

	metricH2C := buildSampleMetricsProtobuf("grpc-h2c-svc", now)
	resp, body = invokeGRPC(t, h2cClient, h2cBase+grpcPathMetrics, metricH2C, true, "")
	st, msg = grpcStatusFromResp(resp)
	if resp.ProtoMajor != 2 || st != "0" || !bytes.Equal(body, emptyGRPCFrame) {
		t.Fatalf("h2c gzip metric failed: proto=%d grpc-status=%q msg=%q body=%x", resp.ProtoMajor, st, msg, body)
	}

	logH2C := buildSampleLogsProtobuf("grpc-h2c-svc", "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1", "1111111111111111", "grpc h2c log line", now)
	resp, body = invokeGRPC(t, h2cClient, h2cBase+grpcPathLogs, logH2C, true, "")
	st, msg = grpcStatusFromResp(resp)
	if resp.ProtoMajor != 2 || st != "0" || !bytes.Equal(body, emptyGRPCFrame) {
		t.Fatalf("h2c gzip log failed: proto=%d grpc-status=%q msg=%q body=%x", resp.ProtoMajor, st, msg, body)
	}

	// 2. TLS HTTP/2 (h2 ALPN): Traces, Metrics, Logs
	traceTLS := buildSampleTracesProtobuf("b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2", "2222222222222222", "", "grpc-tls-svc", "POST /grpc-tls", now, now+12_000_000)
	resp, body = invokeGRPC(t, tlsClient, tlsBase+grpcPathTraces, traceTLS, false, "")
	st, msg = grpcStatusFromResp(resp)
	if resp.ProtoMajor != 2 || resp.TLS == nil || resp.TLS.NegotiatedProtocol != "h2" || st != "0" || !bytes.Equal(body, emptyGRPCFrame) {
		t.Fatalf("tls h2 trace failed: proto=%d tls=%v grpc-status=%q msg=%q body=%x", resp.ProtoMajor, resp.TLS, st, msg, body)
	}

	metricTLS := buildSampleMetricsProtobuf("grpc-tls-svc", now)
	resp, _ = invokeGRPC(t, tlsClient, tlsBase+grpcPathMetrics, metricTLS, true, "")
	if st, msg := grpcStatusFromResp(resp); st != "0" {
		t.Fatalf("tls h2 metric failed: grpc-status=%q msg=%q", st, msg)
	}

	logTLS := buildSampleLogsProtobuf("grpc-tls-svc", "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2", "2222222222222222", "grpc tls log line", now)
	resp, _ = invokeGRPC(t, tlsClient, tlsBase+grpcPathLogs, logTLS, false, "")
	if st, msg := grpcStatusFromResp(resp); st != "0" {
		t.Fatalf("tls h2 log failed: grpc-status=%q msg=%q", st, msg)
	}

	// 3. Error & status code handling
	// Unknown method -> UNIMPLEMENTED (12)
	resp, _ = invokeGRPC(t, h2cClient, h2cBase+"/opentelemetry.proto.collector.unknown.v1.Svc/Export", nil, false, "")
	if st, _ := grpcStatusFromResp(resp); st != "12" {
		t.Fatalf("unknown method expected grpc-status=12, got %q", st)
	}
	// Unsupported encoding -> UNIMPLEMENTED (12)
	resp, _ = invokeGRPC(t, h2cClient, h2cBase+grpcPathTraces, traceH2C, true, "zstd")
	if st, _ := grpcStatusFromResp(resp); st != "12" {
		t.Fatalf("unsupported encoding expected grpc-status=12, got %q", st)
	}
	// Malformed protobuf -> INVALID_ARGUMENT (3)
	resp, _ = invokeGRPC(t, h2cClient, h2cBase+grpcPathTraces, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, false, "")
	if st, msg := grpcStatusFromResp(resp); st != "3" || msg == "" {
		t.Fatalf("malformed protobuf expected grpc-status=3 + message, got status=%q msg=%q", st, msg)
	}
	// Truncated gRPC frame -> INVALID_ARGUMENT (3)
	req, _ := http.NewRequest(http.MethodPost, h2cBase+grpcPathTraces, bytes.NewReader([]byte{0x00, 0x00, 0x00}))
	req.Header.Set("Content-Type", "application/grpc")
	resp, err = h2cClient.Do(req)
	if err != nil {
		t.Fatalf("truncated frame request: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if st, _ := grpcStatusFromResp(resp); st != "3" {
		t.Fatalf("truncated frame expected grpc-status=3, got %q", st)
	}
	// Non-gRPC Content-Type -> HTTP 415
	req, _ = http.NewRequest(http.MethodPost, h2cBase+grpcPathTraces, bytes.NewReader(emptyGRPCFrame))
	req.Header.Set("Content-Type", "application/json")
	resp, err = h2cClient.Do(req)
	if err != nil {
		t.Fatalf("non-grpc ct request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("non-grpc ct expected 415, got %d", resp.StatusCode)
	}

	// 4. Verify all ingested telemetry is queryable via Inspector + Summary + Health
	sumRaw, err := svc.Inspect(context.Background(), "summary", nil)
	if err != nil {
		t.Fatalf("inspect summary: %v", err)
	}
	sum := sumRaw.(SummaryResult)
	if sum.Traces != 2 || sum.Metrics < 2 || sum.Logs != 2 || sum.GRPCPort != grpcPort || sum.GRPCAddr == "" {
		t.Fatalf("unexpected summary after gRPC ingest: %+v", sum)
	}
	if m := svc.Metrics(); m.Extra["grpc_port"] != grpcPort || m.Extra["grpc_addr"] != svc.GRPCAddr() {
		t.Fatalf("unexpected service metrics extra: %+v", m.Extra)
	}
	hResp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/health", httpPort))
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	var health map[string]any
	_ = json.NewDecoder(hResp.Body).Decode(&health)
	hResp.Body.Close()
	if int(health["grpc_port"].(float64)) != grpcPort || health["grpc_addr"] != svc.GRPCAddr() {
		t.Fatalf("unexpected /health payload: %+v", health)
	}
}

func TestOTLPGRPC_DisabledAndPortFallback(t *testing.T) {
	// 1. grpc_port = 0 disables gRPC listener completely.
	svcDisabled := New().(*Service)
	httpPort := freePort(t)
	if err := svcDisabled.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    httpPort,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":    0,
			"self_monitor": false,
			"persist":      false,
		},
	}); err != nil {
		t.Fatalf("start disabled grpc: %v", err)
	}
	defer func() { _ = svcDisabled.Stop(context.Background()) }()

	if svcDisabled.GRPCPort() != 0 || svcDisabled.GRPCAddr() != "" {
		t.Fatalf("expected grpc disabled, got port=%d addr=%q", svcDisabled.GRPCPort(), svcDisabled.GRPCAddr())
	}

	// 2. Explicit custom grpc_port conflict returns an error.
	busyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen busy port: %v", err)
	}
	defer busyLn.Close()
	busyPort := busyLn.Addr().(*net.TCPAddr).Port

	svcConflict := New().(*Service)
	err = svcConflict.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    freePort(t),
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":    busyPort,
			"self_monitor": false,
			"persist":      false,
		},
	})
	if err == nil {
		_ = svcConflict.Stop(context.Background())
		t.Fatalf("expected error when explicit custom grpc_port %d is occupied", busyPort)
	}

	// 3. Default grpc_port (4317) falls back gracefully when 4317 is occupied.
	var holdDefault net.Listener
	if ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", DefaultGRPCPort)); err == nil {
		holdDefault = ln
		defer holdDefault.Close()
	}
	svcFallback := New().(*Service)
	if err := svcFallback.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    freePort(t),
		DataDir: t.TempDir(),
		Options: map[string]any{
			"self_monitor": false,
			"persist":      false,
		},
	}); err != nil {
		t.Fatalf("start otlp with occupied default 4317 should fallback, got err: %v", err)
	}
	defer func() { _ = svcFallback.Stop(context.Background()) }()
	if svcFallback.GRPCPort() == 0 || svcFallback.GRPCPort() == DefaultGRPCPort {
		t.Fatalf("expected fallback grpc port != 0 and != %d, got %d", DefaultGRPCPort, svcFallback.GRPCPort())
	}
}

// --- Prometheus Remote Write helpers & tests ---

func buildPromLabelPB(k, v string) []byte {
	var b []byte
	b = pbString(b, 1, k)
	b = pbString(b, 2, v)
	return b
}

func buildPromSamplePB(val float64, tsMs int64) []byte {
	var b []byte
	b = pbDouble(b, 1, val)
	b = pbVarint(b, 2, uint64(tsMs))
	return b
}

func buildPromTimeSeriesPB(labels map[string]string, samples []promSample, withUnsupported bool) []byte {
	var ts []byte
	for k, v := range labels {
		ts = pbBytes(ts, 1, buildPromLabelPB(k, v))
	}
	for _, s := range samples {
		ts = pbBytes(ts, 2, buildPromSamplePB(s.value, s.timestampMs))
	}
	if withUnsupported {
		// Field 3: exemplar (arbitrary nested bytes), Field 4: native histogram
		ts = pbBytes(ts, 3, pbDouble(nil, 2, 1.23))
		ts = pbBytes(ts, 4, pbVarint(nil, 1, 42))
	}
	return ts
}

func TestPrometheusRemoteWrite(t *testing.T) {
	httpPort := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    httpPort,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":    0,
			"self_monitor": false,
			"persist":      false,
		},
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	nowMs := time.Now().UnixMilli()

	// Build WriteRequest with 4 time series + metadata (field 3) + exemplars/histograms + NaN staleness
	var wr []byte
	wr = pbBytes(wr, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "http_requests_total", "service_name": "checkout-api", "method": "POST", "code": "200"},
		[]promSample{{value: 128, timestampMs: nowMs}},
		true,
	))
	wr = pbBytes(wr, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "worker_cpu_usage", "service": "bg-worker", "env": "local"},
		[]promSample{{value: math.NaN(), timestampMs: nowMs - 1000}, {value: 0.73, timestampMs: nowMs}},
		false,
	))
	wr = pbBytes(wr, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "node_load1", "job": "node-exporter", "instance": "127.0.0.1:9100"},
		[]promSample{{value: 1.45, timestampMs: nowMs}},
		false,
	))
	wr = pbBytes(wr, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "orphan_gauge", "region": "us-east"},
		[]promSample{{value: 7.5, timestampMs: nowMs}},
		false,
	))
	// Field 3: MetricMetadata (must be skipped cleanly)
	wr = pbBytes(wr, 3, pbString(nil, 2, "http_requests_total"))

	// 1. Snappy-compressed POST /api/v1/write
	snappyPayload := snappy.Encode(nil, wr)
	req, _ := http.NewRequest(http.MethodPost, base+"/api/v1/write", bytes.NewReader(snappyPayload))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/write snappy: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for snappy /api/v1/write, got %d", resp.StatusCode)
	}

	// 2. Gzip-compressed POST /prom/api/v1/write
	var wr2 []byte
	wr2 = pbBytes(wr2, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "prom_alias_metric", "job": "scraper"},
		[]promSample{{value: 55.5, timestampMs: nowMs + 1000}},
		false,
	))
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(wr2)
	_ = gw.Close()
	req, _ = http.NewRequest(http.MethodPost, base+"/prom/api/v1/write", &gzBuf)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST /prom/api/v1/write gzip: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for gzip /prom/api/v1/write, got %d", resp.StatusCode)
	}

	// 3. Uncompressed protobuf POST /api/v1/write
	var wr3 []byte
	wr3 = pbBytes(wr3, 1, buildPromTimeSeriesPB(
		map[string]string{"__name__": "prom_raw_metric", "service_name": "raw-svc"},
		[]promSample{{value: 19.25, timestampMs: nowMs + 2000}},
		false,
	))
	resp, err = client.Post(base+"/api/v1/write", "application/x-protobuf", bytes.NewReader(wr3))
	if err != nil {
		t.Fatalf("POST /api/v1/write raw: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for uncompressed /api/v1/write, got %d", resp.StatusCode)
	}

	// 4. Error cases: GET -> 405, corrupt snappy -> 400
	getResp, _ := client.Get(base + "/api/v1/write")
	_, _ = io.Copy(io.Discard, getResp.Body)
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/v1/write expected 405, got %d", getResp.StatusCode)
	}
	badReq, _ := http.NewRequest(http.MethodPost, base+"/api/v1/write", bytes.NewReader([]byte{0xff, 0xff, 0xff}))
	badReq.Header.Set("Content-Encoding", "snappy")
	badResp, _ := client.Do(badReq)
	_, _ = io.Copy(io.Discard, badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("corrupt snappy expected 400, got %d", badResp.StatusCode)
	}

	// 5. Verify metrics in store
	checkMetric := func(name, wantSvc, wantType string, wantVal float64, wantTsNs int64, wantAttrK, wantAttrV string) {
		t.Helper()
		raw, err := svc.Inspect(context.Background(), "metrics", map[string]any{"name": name})
		if err != nil {
			t.Fatalf("inspect metric %s: %v", name, err)
		}
		res := raw.(MetricsResult)
		if len(res.Points) != 1 {
			t.Fatalf("metric %s expected 1 point, got %d (%+v)", name, len(res.Points), res.Points)
		}
		pt := res.Points[0]
		if pt.Service != wantSvc || pt.Type != wantType || pt.Value != wantVal || pt.TimeUnixNano != wantTsNs {
			t.Fatalf("metric %s mismatch: got svc=%q type=%q val=%v ts=%d", name, pt.Service, pt.Type, pt.Value, pt.TimeUnixNano)
		}
		if wantAttrK != "" && pt.Attributes[wantAttrK] != wantAttrV {
			t.Fatalf("metric %s attr %s=%v want %q", name, wantAttrK, pt.Attributes[wantAttrK], wantAttrV)
		}
	}

	checkMetric("http_requests_total", "checkout-api", "sum", 128, nowMs*1e6, "method", "POST")
	checkMetric("worker_cpu_usage", "bg-worker", "gauge", 0.73, nowMs*1e6, "env", "local")
	checkMetric("node_load1", "node-exporter", "gauge", 1.45, nowMs*1e6, "instance", "127.0.0.1:9100")
	checkMetric("orphan_gauge", "prometheus", "gauge", 7.5, nowMs*1e6, "region", "us-east")
	checkMetric("prom_alias_metric", "scraper", "gauge", 55.5, (nowMs+1000)*1e6, "", "")
	checkMetric("prom_raw_metric", "raw-svc", "gauge", 19.25, (nowMs+2000)*1e6, "", "")
}

// --- Loki Push helpers & tests ---

func buildLokiPBTimestamp(secs int64, nanos int32) []byte {
	var b []byte
	b = pbVarint(b, 1, uint64(secs))
	b = pbVarint(b, 2, uint64(nanos))
	return b
}

func buildLokiPBEntry(secs int64, nanos int32, line string, structured map[string]string) []byte {
	var b []byte
	b = pbBytes(b, 1, buildLokiPBTimestamp(secs, nanos))
	b = pbString(b, 2, line)
	for k, v := range structured {
		b = pbBytes(b, 3, buildPromLabelPB(k, v))
	}
	return b
}

func buildLokiPushPB(labels string, entries [][]byte) []byte {
	var st []byte
	st = pbString(st, 1, labels)
	for _, e := range entries {
		st = pbBytes(st, 2, e)
	}
	return pbBytes(nil, 1, st)
}

func TestLokiPush(t *testing.T) {
	httpPort := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "default",
		Host:    "127.0.0.1",
		Port:    httpPort,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":    0,
			"self_monitor": false,
			"persist":      false,
		},
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	now := time.Now()
	ts1 := now.UnixNano()
	ts2 := now.Add(time.Second).UnixNano()

	// 1. Loki JSON push (with structured metadata + trace_id + fallback service)
	jsonBody := fmt.Sprintf(`{
		"streams": [
			{
				"stream": {"service_name": "auth-api", "level": "error", "env": "dev"},
				"values": [
					["%d", "jwt signature verification failed", {"trace_id": "cccc1111cccc1111cccc1111cccc1111", "req_id": "req-77"}]
				]
			},
			{
				"stream": {"severity": "warning", "cluster": "local"},
				"values": [
					["%d", "anonymous warning line"]
				]
			}
		]
	}`, ts1, ts2)
	resp, err := client.Post(base+"/loki/api/v1/push", "application/json", strings.NewReader(jsonBody))
	if err != nil {
		t.Fatalf("POST loki json: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for loki json, got %d", resp.StatusCode)
	}

	// 2. Gzip-compressed Loki JSON push
	gzJSON := fmt.Sprintf(`{
		"streams": [{
			"stream": {"app": "billing-worker", "level": "debug"},
			"values": [["%d", "gzipped loki json log"]]
		}]
	}`, ts2+1000)
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(gzJSON))
	_ = gw.Close()
	req, _ := http.NewRequest(http.MethodPost, base+"/loki/api/v1/push", &gzBuf)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST loki gzip json: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for gzip loki json, got %d", resp.StatusCode)
	}

	// 3. Snappy protobuf logproto.PushRequest (Promtail/Alloy style: no Content-Encoding header!)
	sec := now.Unix()
	pbReq := buildLokiPushPB(
		`{job="edge-proxy", level="critical", note="a, \"quoted\" \\b"}`,
		[][]byte{
			buildLokiPBEntry(sec, 123456789, "upstream connection pool exhausted", map[string]string{"upstream": "payments"}),
		},
	)
	snappyPB := snappy.Encode(nil, pbReq)
	req, _ = http.NewRequest(http.MethodPost, base+"/loki/api/v1/push", bytes.NewReader(snappyPB))
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST loki implicit snappy protobuf: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for snappy loki protobuf, got %d", resp.StatusCode)
	}

	// 4. Uncompressed protobuf logproto.PushRequest
	pbRaw := buildLokiPushPB(
		`{service="search-indexer"}`,
		[][]byte{buildLokiPBEntry(sec+2, 0, "indexed 500 docs", nil)},
	)
	req, _ = http.NewRequest(http.MethodPost, base+"/loki/api/v1/push", bytes.NewReader(pbRaw))
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("POST loki uncompressed protobuf: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for uncompressed loki protobuf, got %d", resp.StatusCode)
	}

	// 5. Error cases: GET -> 405, invalid JSON -> 400
	getResp, _ := client.Get(base + "/loki/api/v1/push")
	_, _ = io.Copy(io.Discard, getResp.Body)
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /loki/api/v1/push expected 405, got %d", getResp.StatusCode)
	}
	badResp, _ := client.Post(base+"/loki/api/v1/push", "application/json", strings.NewReader("{bad json"))
	_, _ = io.Copy(io.Discard, badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed loki json expected 400, got %d", badResp.StatusCode)
	}

	// 6. Query store and verify all 5 logs
	rawLogs, err := svc.Inspect(context.Background(), "logs", map[string]any{"limit": 50})
	if err != nil {
		t.Fatalf("inspect logs: %v", err)
	}
	logsRes := rawLogs.(LogsResult)
	if len(logsRes.Logs) != 5 {
		t.Fatalf("expected 5 loki logs, got %d (%+v)", len(logsRes.Logs), logsRes.Logs)
	}

	byBody := make(map[string]LogRecord, len(logsRes.Logs))
	for _, l := range logsRes.Logs {
		byBody[l.Body] = l
	}

	l1 := byBody["jwt signature verification failed"]
	if l1.Service != "auth-api" || l1.SeverityText != "ERROR" || l1.SeverityNumber != 17 || l1.TraceID != "cccc1111cccc1111cccc1111cccc1111" || l1.Attributes["req_id"] != "req-77" || l1.Attributes["env"] != "dev" {
		t.Fatalf("unexpected auth-api log: %+v", l1)
	}
	l2 := byBody["anonymous warning line"]
	if l2.Service != "loki" || l2.SeverityText != "WARN" || l2.Attributes["cluster"] != "local" {
		t.Fatalf("unexpected fallback loki log: %+v", l2)
	}
	l3 := byBody["gzipped loki json log"]
	if l3.Service != "billing-worker" || l3.SeverityText != "DEBUG" {
		t.Fatalf("unexpected gzip loki log: %+v", l3)
	}
	l4 := byBody["upstream connection pool exhausted"]
	if l4.Service != "edge-proxy" || l4.SeverityText != "FATAL" || l4.TimeUnixNano != sec*1e9+123456789 || l4.Attributes["upstream"] != "payments" || l4.Attributes["note"] != `a, "quoted" \b` {
		t.Fatalf("unexpected snappy protobuf loki log: %+v", l4)
	}
	l5 := byBody["indexed 500 docs"]
	if l5.Service != "search-indexer" || l5.SeverityText != "INFO" {
		t.Fatalf("unexpected raw protobuf loki log: %+v", l5)
	}
}
