package smoke

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
)

func smokePBVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func smokePBTag(b []byte, fieldNum, wireType int) []byte {
	return smokePBVarint(b, uint64(fieldNum<<3|wireType))
}

func smokePBBytes(b []byte, fieldNum int, val []byte) []byte {
	b = smokePBTag(b, fieldNum, 2)
	b = smokePBVarint(b, uint64(len(val)))
	return append(b, val...)
}

func smokePBString(b []byte, fieldNum int, s string) []byte {
	return smokePBBytes(b, fieldNum, []byte(s))
}

func smokePBFixed64(b []byte, fieldNum int, v uint64) []byte {
	b = smokePBTag(b, fieldNum, 1)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(b, buf[:]...)
}

func smokePBKVString(k, v string) []byte {
	var av, kv []byte
	av = smokePBString(av, 1, v)
	kv = smokePBString(kv, 1, k)
	kv = smokePBBytes(kv, 2, av)
	return kv
}

func smokeBuildTracePB(traceHex, spanHex, service, name string, startNs, endNs uint64) []byte {
	tb, _ := hex.DecodeString(traceHex)
	sb, _ := hex.DecodeString(spanHex)
	var sp []byte
	sp = smokePBBytes(sp, 1, tb)
	sp = smokePBBytes(sp, 2, sb)
	sp = smokePBString(sp, 5, name)
	sp = smokePBTag(sp, 6, 0)
	sp = smokePBVarint(sp, 2) // SERVER
	sp = smokePBFixed64(sp, 7, startNs)
	sp = smokePBFixed64(sp, 8, endNs)
	var st []byte
	st = smokePBTag(st, 3, 0)
	st = smokePBVarint(st, 1) // OK
	sp = smokePBBytes(sp, 15, st)

	var ss, res, rs, req []byte
	ss = smokePBBytes(ss, 2, sp)
	res = smokePBBytes(res, 1, smokePBKVString("service.name", service))
	rs = smokePBBytes(rs, 1, res)
	rs = smokePBBytes(rs, 2, ss)
	req = smokePBBytes(req, 1, rs)
	return req
}

func smokeBuildMetricPB(service, name string, val float64, ts uint64) []byte {
	var dp []byte
	dp = smokePBFixed64(dp, 3, ts)
	dp = smokePBFixed64(dp, 4, math.Float64bits(val))
	var gauge, metric, sm, res, rm, req []byte
	gauge = smokePBBytes(gauge, 1, dp)
	metric = smokePBString(metric, 1, name)
	metric = smokePBString(metric, 3, "ms")
	metric = smokePBBytes(metric, 5, gauge)
	sm = smokePBBytes(sm, 2, metric)
	res = smokePBBytes(res, 1, smokePBKVString("service.name", service))
	rm = smokePBBytes(rm, 1, res)
	rm = smokePBBytes(rm, 2, sm)
	req = smokePBBytes(req, 1, rm)
	return req
}

func smokeBuildLogPB(service, traceHex, spanHex, msg string, ts uint64) []byte {
	tb, _ := hex.DecodeString(traceHex)
	sb, _ := hex.DecodeString(spanHex)
	var bodyAV, lr, sl, res, rl, req []byte
	bodyAV = smokePBString(bodyAV, 1, msg)
	lr = smokePBFixed64(lr, 1, ts)
	lr = smokePBTag(lr, 2, 0)
	lr = smokePBVarint(lr, 13) // WARN
	lr = smokePBString(lr, 3, "WARN")
	lr = smokePBBytes(lr, 5, bodyAV)
	lr = smokePBBytes(lr, 9, tb)
	lr = smokePBBytes(lr, 10, sb)
	sl = smokePBBytes(sl, 2, lr)
	res = smokePBBytes(res, 1, smokePBKVString("service.name", service))
	rl = smokePBBytes(rl, 1, res)
	rl = smokePBBytes(rl, 2, sl)
	req = smokePBBytes(req, 1, rl)
	return req
}

func otlpPost(t *testing.T, client *http.Client, url, contentType string, body []byte, useGzip bool) (int, http.Header, []byte) {
	t.Helper()
	var payload io.Reader
	if useGzip {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write(body); err != nil {
			t.Fatalf("gzip write: %v", err)
		}
		_ = gw.Close()
		payload = &buf
	} else {
		payload = bytes.NewReader(body)
	}
	req, err := http.NewRequest(http.MethodPost, url, payload)
	if err != nil {
		t.Fatalf("new request %s: %v", url, err)
	}
	req.Header.Set("Content-Type", contentType)
	if useGzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	return resp.StatusCode, resp.Header, raw
}

func TestSmokeOTLP(t *testing.T) {
	env := startEnv(t)

	grpcPort := allocFreePort(t)
	addr := env.startService(t, "otlp", map[string]any{
		"grpc_port":           grpcPort,
		"self_monitor":        true,
		"scrape_interval_sec": 1,
		"max_spans":           5000,
		"max_metrics":         5000,
		"max_logs":            5000,
		"persist":             true,
	})
	base := "http://" + addr
	grpcAddr := fmt.Sprintf("127.0.0.1:%d", grpcPort)
	waitTCPReady(t, grpcAddr)
	client := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	jsonTraceID := "11111111111111111111111111111111"
	pbTraceID := "22222222222222222222222222222222"
	pbSpanID := "2222222222222222"
	grpcTraceID := "33333333333333333333333333333333"
	grpcTLSTraceID := "44444444444444444444444444444444"

	t.Run("protocol/json_gzip_protobuf", func(t *testing.T) {
		// GET /health and GET /
		for _, ep := range []string{"/health", "/"} {
			resp, err := client.Get(base + ep)
			if err != nil {
				t.Fatalf("GET %s: %v", ep, err)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || body["status"] != "ok" {
				t.Fatalf("GET %s unexpected: status=%d body=%+v", ep, resp.StatusCode, body)
			}
		}

		now := time.Now().UnixNano()
		// 1. JSON POST /v1/traces (parent + child)
		traceJSON := fmt.Sprintf(`{
			"resourceSpans": [{
				"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "smoke-json-svc"}}]},
				"scopeSpans": [{
					"scope": {"name": "smoke"},
					"spans": [
						{
							"traceId": %q,
							"spanId": "aaaaaaaaaaaaaaaa",
							"name": "HTTP GET /orders",
							"kind": 2,
							"startTimeUnixNano": "%d",
							"endTimeUnixNano": "%d",
							"status": {"code": 1}
						},
						{
							"traceId": %q,
							"spanId": "bbbbbbbbbbbbbbbb",
							"parentSpanId": "aaaaaaaaaaaaaaaa",
							"name": "SELECT * FROM orders",
							"kind": 3,
							"startTimeUnixNano": "%d",
							"endTimeUnixNano": "%d",
							"attributes": [{"key": "db.system", "value": {"stringValue": "postgres"}}],
							"status": {"code": 2, "message": "query timeout"}
						}
					]
				}]
			}]
		}`, jsonTraceID, now, now+40_000_000, jsonTraceID, now+5_000_000, now+35_000_000)

		st, hdr, raw := otlpPost(t, client, base+"/v1/traces", "application/json", []byte(traceJSON), false)
		if st != http.StatusOK || strings.TrimSpace(string(raw)) != "{}" || hdr.Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("JSON /v1/traces failed: status=%d body=%q", st, string(raw))
		}

		// 2. Gzip-compressed JSON POST /v1/metrics & /v1/logs
		metricJSON := fmt.Sprintf(`{
			"resourceMetrics": [{
				"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "smoke-json-svc"}}]},
				"scopeMetrics": [{
					"metrics": [{
						"name": "smoke.queue.depth",
						"unit": "1",
						"gauge": {"dataPoints": [{"timeUnixNano": "%d", "asInt": "42"}]}
					}]
				}]
			}]
		}`, now)
		st, _, raw = otlpPost(t, client, base+"/v1/metrics", "application/json", []byte(metricJSON), true)
		if st != http.StatusOK {
			t.Fatalf("gzip JSON /v1/metrics failed: %d %s", st, raw)
		}

		logJSON := fmt.Sprintf(`{
			"resourceLogs": [{
				"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "smoke-json-svc"}}]},
				"scopeLogs": [{
					"logRecords": [{
						"timeUnixNano": "%d",
						"severityNumber": 17,
						"severityText": "ERROR",
						"body": {"stringValue": "order query timed out"},
						"traceId": %q,
						"spanId": "bbbbbbbbbbbbbbbb"
					}]
				}]
			}]
		}`, now+36_000_000, jsonTraceID)
		st, _, raw = otlpPost(t, client, base+"/v1/logs", "application/json", []byte(logJSON), true)
		if st != http.StatusOK {
			t.Fatalf("gzip JSON /v1/logs failed: %d %s", st, raw)
		}

		// 3. Protobuf POST /v1/traces, /v1/metrics, /v1/logs
		pbTrace := smokeBuildTracePB(pbTraceID, pbSpanID, "smoke-pb-svc", "GRPC /inventory.Check", uint64(now), uint64(now+15_000_000))
		st, hdr, _ = otlpPost(t, client, base+"/v1/traces", "application/x-protobuf", pbTrace, false)
		if st != http.StatusOK || !strings.Contains(hdr.Get("Content-Type"), "application/x-protobuf") {
			t.Fatalf("protobuf /v1/traces failed: %d ct=%s", st, hdr.Get("Content-Type"))
		}

		pbMetric := smokeBuildMetricPB("smoke-pb-svc", "smoke.pb.latency", 14.5, uint64(now))
		st, hdr, _ = otlpPost(t, client, base+"/v1/metrics", "application/x-protobuf", pbMetric, false)
		if st != http.StatusOK || !strings.Contains(hdr.Get("Content-Type"), "application/x-protobuf") {
			t.Fatalf("protobuf /v1/metrics failed: %d ct=%s", st, hdr.Get("Content-Type"))
		}

		pbLog := smokeBuildLogPB("smoke-pb-svc", pbTraceID, pbSpanID, "protobuf inventory warning", uint64(now))
		st, hdr, _ = otlpPost(t, client, base+"/v1/logs", "application/x-protobuf", pbLog, false)
		if st != http.StatusOK || !strings.Contains(hdr.Get("Content-Type"), "application/x-protobuf") {
			t.Fatalf("protobuf /v1/logs failed: %d ct=%s", st, hdr.Get("Content-Type"))
		}
	})

	t.Run("protocol/grpc_h2c_and_tls", func(t *testing.T) {
		// Fetch Dev Root CA for TLS HTTP/2 verification on the same gRPC port.
		caResp, err := env.httpClient.Get(env.consoleURL + "/api/tls/ca.crt")
		if err != nil {
			t.Fatalf("GET /api/tls/ca.crt: %v", err)
		}
		caPEM, _ := io.ReadAll(caResp.Body)
		caResp.Body.Close()
		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caPEM) {
			t.Fatalf("parse dev ca pem")
		}

		h2cProtos := new(http.Protocols)
		h2cProtos.SetUnencryptedHTTP2(true)
		h2cClient := &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{Protocols: h2cProtos},
		}
		t.Cleanup(h2cClient.CloseIdleConnections)

		h2TLSProtos := new(http.Protocols)
		h2TLSProtos.SetHTTP2(true)
		h2TLSClient := &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				Protocols: h2TLSProtos,
				TLSClientConfig: &tls.Config{
					RootCAs:    caPool,
					ServerName: "127.0.0.1",
					MinVersion: tls.VersionTLS12,
				},
			},
		}
		t.Cleanup(h2TLSClient.CloseIdleConnections)

		sendGRPC := func(c *http.Client, url string, pb []byte, useGzip bool) (*http.Response, []byte) {
			t.Helper()
			var flag byte
			body := pb
			if useGzip {
				flag = 1
				var buf bytes.Buffer
				gw := gzip.NewWriter(&buf)
				_, _ = gw.Write(pb)
				_ = gw.Close()
				body = buf.Bytes()
			}
			frame := make([]byte, 5+len(body))
			frame[0] = flag
			binary.BigEndian.PutUint32(frame[1:5], uint32(len(body)))
			copy(frame[5:], body)

			req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(frame))
			if err != nil {
				t.Fatalf("new grpc req: %v", err)
			}
			req.Header.Set("Content-Type", "application/grpc")
			req.Header.Set("TE", "trailers")
			if useGzip {
				req.Header.Set("Grpc-Encoding", "gzip")
			}
			resp, err := c.Do(req)
			if err != nil {
				t.Fatalf("do grpc %s: %v", url, err)
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			return resp, raw
		}

		now := uint64(time.Now().UnixNano())
		// Plaintext h2c: Traces, Metrics (gzip), Logs
		r, body := sendGRPC(h2cClient, "http://"+grpcAddr+"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
			smokeBuildTracePB(grpcTraceID, "3333333333333333", "smoke-grpc-svc", "GRPC h2c.Export", now, now+18_000_000), false)
		if r.ProtoMajor != 2 || r.StatusCode != http.StatusOK || r.Trailer.Get("Grpc-Status") != "0" || !bytes.Equal(body, []byte{0, 0, 0, 0, 0}) {
			t.Fatalf("h2c trace failed: proto=%d status=%d trailer=%v body=%x", r.ProtoMajor, r.StatusCode, r.Trailer, body)
		}
		r, _ = sendGRPC(h2cClient, "http://"+grpcAddr+"/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
			smokeBuildMetricPB("smoke-grpc-svc", "smoke.grpc.latency", 21.5, now), true)
		if r.Trailer.Get("Grpc-Status") != "0" {
			t.Fatalf("h2c gzip metric failed: trailer=%v", r.Trailer)
		}
		r, _ = sendGRPC(h2cClient, "http://"+grpcAddr+"/opentelemetry.proto.collector.logs.v1.LogsService/Export",
			smokeBuildLogPB("smoke-grpc-svc", grpcTraceID, "3333333333333333", "smoke grpc h2c log", now), false)
		if r.Trailer.Get("Grpc-Status") != "0" {
			t.Fatalf("h2c log failed: trailer=%v", r.Trailer)
		}

		// TLS HTTP/2 (h2 ALPN) on the same gRPC port
		r, body = sendGRPC(h2TLSClient, "https://"+grpcAddr+"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
			smokeBuildTracePB(grpcTLSTraceID, "4444444444444444", "smoke-grpc-tls-svc", "GRPC tls.Export", now, now+9_000_000), true)
		if r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" || r.Trailer.Get("Grpc-Status") != "0" || !bytes.Equal(body, []byte{0, 0, 0, 0, 0}) {
			t.Fatalf("tls h2 trace failed: proto=%d tls=%v trailer=%v body=%x", r.ProtoMajor, r.TLS, r.Trailer, body)
		}

		// Verify gRPC data is queryable via Inspector
		detail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": grpcTraceID})
		if int(detail["span_count"].(float64)) != 1 {
			t.Fatalf("expected grpc h2c trace, got %+v", detail)
		}
		tlsDetail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": grpcTLSTraceID})
		if int(tlsDetail["span_count"].(float64)) != 1 {
			t.Fatalf("expected grpc tls trace, got %+v", tlsDetail)
		}
		mPts := env.inspect(t, "otlp", "metrics", map[string]any{"name": "smoke.grpc.latency"})
		if len(mPts["points"].([]any)) != 1 {
			t.Fatalf("expected grpc metric point, got %+v", mPts)
		}
	})

	t.Run("protocol/prometheus_remote_write_and_loki_push", func(t *testing.T) {
		nowMs := time.Now().UnixMilli()
		// 1. Prometheus Remote Write (Snappy protobuf) -> POST /api/v1/write
		var lbl1, lbl2, lbl3, smp, ts, wr []byte
		lbl1 = smokePBString(smokePBString(nil, 1, "__name__"), 2, "smoke_prom_requests_total")
		lbl2 = smokePBString(smokePBString(nil, 1, "service_name"), 2, "smoke-prom-svc")
		lbl3 = smokePBString(smokePBString(nil, 1, "method"), 2, "POST")
		smp = smokePBFixed64(nil, 1, math.Float64bits(314.0))
		smp = smokePBTag(smp, 2, 0)
		smp = smokePBVarint(smp, uint64(nowMs))
		ts = smokePBBytes(ts, 1, lbl1)
		ts = smokePBBytes(ts, 1, lbl2)
		ts = smokePBBytes(ts, 1, lbl3)
		ts = smokePBBytes(ts, 2, smp)
		wr = smokePBBytes(nil, 1, ts)

		promReq, _ := http.NewRequest(http.MethodPost, base+"/api/v1/write", bytes.NewReader(snappy.Encode(nil, wr)))
		promReq.Header.Set("Content-Type", "application/x-protobuf")
		promReq.Header.Set("Content-Encoding", "snappy")
		promResp, err := client.Do(promReq)
		if err != nil {
			t.Fatalf("POST /api/v1/write: %v", err)
		}
		promResp.Body.Close()
		if promResp.StatusCode != http.StatusNoContent {
			t.Fatalf("expected 204 for /api/v1/write, got %d", promResp.StatusCode)
		}

		promPts := env.inspect(t, "otlp", "metrics", map[string]any{"name": "smoke_prom_requests_total"})
		pts := promPts["points"].([]any)
		if len(pts) != 1 || pts[0].(map[string]any)["service"] != "smoke-prom-svc" || pts[0].(map[string]any)["value"].(float64) != 314.0 {
			t.Fatalf("unexpected prom metric points: %+v", promPts)
		}

		// 2. Loki Push JSON -> POST /loki/api/v1/push
		lokiJSON := fmt.Sprintf(`{"streams":[{"stream":{"service_name":"smoke-loki-json","level":"error"},"values":[["%d","loki json smoke error"]]}]}`, time.Now().UnixNano())
		st, _, raw := otlpPost(t, client, base+"/loki/api/v1/push", "application/json", []byte(lokiJSON), true)
		if st != http.StatusNoContent {
			t.Fatalf("gzip loki json push failed: status=%d body=%s", st, raw)
		}

		// 3. Loki Push Snappy Protobuf (Promtail/Alloy format) -> POST /loki/api/v1/push
		var pbTS, pbEntry, pbStream, pbPush []byte
		pbTS = smokePBVarint(smokePBTag(pbTS, 1, 0), uint64(time.Now().Unix()))
		pbTS = smokePBVarint(smokePBTag(pbTS, 2, 0), 500000000)
		pbEntry = smokePBBytes(pbEntry, 1, pbTS)
		pbEntry = smokePBString(pbEntry, 2, "loki snappy protobuf smoke warn")
		pbStream = smokePBString(pbStream, 1, `{app="smoke-loki-pb", level="warn"}`)
		pbStream = smokePBBytes(pbStream, 2, pbEntry)
		pbPush = smokePBBytes(pbPush, 1, pbStream)

		lokiPBReq, _ := http.NewRequest(http.MethodPost, base+"/loki/api/v1/push", bytes.NewReader(snappy.Encode(nil, pbPush)))
		lokiPBReq.Header.Set("Content-Type", "application/x-protobuf")
		lokiPBResp, err := client.Do(lokiPBReq)
		if err != nil {
			t.Fatalf("POST /loki/api/v1/push snappy pb: %v", err)
		}
		lokiPBResp.Body.Close()
		if lokiPBResp.StatusCode != http.StatusNoContent {
			t.Fatalf("expected 204 for loki snappy pb, got %d", lokiPBResp.StatusCode)
		}

		lokiJSONLogs := env.inspect(t, "otlp", "logs", map[string]any{"service": "smoke-loki-json"})
		if len(lokiJSONLogs["logs"].([]any)) != 1 {
			t.Fatalf("expected 1 loki json log, got %+v", lokiJSONLogs)
		}
		lokiPBLogs := env.inspect(t, "otlp", "logs", map[string]any{"service": "smoke-loki-pb"})
		pbLogs := lokiPBLogs["logs"].([]any)
		if len(pbLogs) != 1 || pbLogs[0].(map[string]any)["severity_text"] != "WARN" {
			t.Fatalf("expected 1 WARN loki protobuf log, got %+v", lokiPBLogs)
		}
	})

	t.Run("self_monitor/metrics_traces_logs_and_no_loop", func(t *testing.T) {
		// Trigger console API requests + redis start/stop lifecycle events.
		if st, _ := env.apiGet(t, "/api/overview"); st != http.StatusOK {
			t.Fatalf("GET /api/overview failed: %d", st)
		}
		_ = env.startService(t, "redis", nil)
		// Wait briefly so at least one periodic scrape (1s) also captures redis service metrics.
		time.Sleep(1200 * time.Millisecond)
		env.stopService(t, "redis")

		// Verify service.name="midbox" traces (meaningful HTTP lifecycle requests, not GET polling).
		tracesRes := env.inspect(t, "otlp", "traces", map[string]any{"service": "midbox", "limit": 100})
		traces := tracesRes["traces"].([]any)
		if len(traces) < 2 {
			t.Fatalf("expected midbox self-monitoring traces, got %+v", tracesRes)
		}
		foundHTTPStart := false
		foundHTTPStop := false
		for _, item := range traces {
			tr := item.(map[string]any)
			root := tr["root_span"].(string)
			if strings.Contains(root, "HTTP GET /api/overview") {
				t.Fatalf("read-only polling GET /api/overview must not be traced, got %+v", tr)
			}
			if strings.Contains(root, "/api/services/redis/start") || strings.Contains(root, "midbox.lifecycle.start_service") {
				foundHTTPStart = true
			}
			if strings.Contains(root, "/api/services/redis/stop") || strings.Contains(root, "midbox.lifecycle.stop_service") {
				foundHTTPStop = true
			}
		}
		if !foundHTTPStart || !foundHTTPStop {
			t.Fatalf("expected redis start and stop traces in midbox traces, got %+v", traces)
		}

		// Verify service.name="midbox" metrics (host + service metrics).
		metricsRes := env.inspect(t, "otlp", "metrics", map[string]any{"service": "midbox"})
		series := metricsRes["series"].([]any)
		names := make(map[string]bool)
		for _, item := range series {
			names[item.(map[string]any)["name"].(string)] = true
		}
		for _, want := range []string{
			"midbox.process.memory_mb",
			"midbox.process.goroutines",
			"midbox.services.running",
			"midbox.service.ops_total",
		} {
			if !names[want] {
				t.Fatalf("missing self-monitoring metric %q in %+v", want, names)
			}
		}

		// Verify service.name="midbox" lifecycle logs.
		logsRes := env.inspect(t, "otlp", "logs", map[string]any{"service": "midbox", "limit": 100})
		logs := logsRes["logs"].([]any)
		if len(logs) < 2 {
			t.Fatalf("expected midbox lifecycle logs, got %+v", logsRes)
		}

		// CRITICAL: verify read-only console polling and workbench inspect calls do NOT flood midbox traces.
		before := env.inspect(t, "otlp", "traces", map[string]any{"service": "midbox", "limit": 200})
		beforeCount := int(before["total"].(float64))
		for i := 0; i < 6; i++ {
			_ = env.inspect(t, "otlp", "summary", nil)
			_ = env.inspect(t, "otlp", "traces", map[string]any{"service": "midbox"})
			_, _ = env.apiGet(t, "/api/health")
			_, _ = env.apiGet(t, "/api/overview")
			_, _ = env.apiGet(t, "/api/services")
			_, _ = env.apiGet(t, "/api/projects")
			_, _ = env.apiGet(t, "/api/catalog")
		}
		after := env.inspect(t, "otlp", "traces", map[string]any{"service": "midbox", "limit": 200})
		afterCount := int(after["total"].(float64))
		if afterCount != beforeCount {
			t.Fatalf("console polling or otlp inspect must not generate spans: before=%d after=%d", beforeCount, afterCount)
		}
	})

	t.Run("self_monitor/middleware_operational_logs", func(t *testing.T) {
		_ = env.startService(t, "s3", nil)
		defer env.stopService(t, "s3")

		redisAddr := env.startService(t, "redis", map[string]any{
			"aof":   true,
			"fsync": "always",
		})
		defer env.stopService(t, "redis")

		// 1. Trigger S3 bucket creation operational event.
		res := env.inspect(t, "s3", "create_bucket", map[string]any{"bucket": "smoke-op-logs"})
		if res["status"] != "created" {
			t.Fatalf("s3 create_bucket unexpected: %+v", res)
		}

		// 2. Trigger Redis FLUSHDB and BGREWRITEAOF operational events.
		rc := dialRESP(t, redisAddr)
		defer rc.close()
		if v := rc.cmd("SET", "op_log_k1", "v1"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("redis SET unexpected: %+v", v)
		}
		if v := rc.cmd("FLUSHDB"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("redis FLUSHDB unexpected: %+v", v)
		}
		if v := rc.cmd("SET", "op_log_k2", "v2"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("redis SET after flush unexpected: %+v", v)
		}
		if v := rc.cmd("BGREWRITEAOF"); v.kind != '+' {
			t.Fatalf("redis BGREWRITEAOF unexpected: %+v", v)
		}

		// Poll briefly because BGREWRITEAOF completes asynchronously in a goroutine.
		type wantEvent struct {
			svc   string
			event string
		}
		wants := []wantEvent{
			{svc: "s3", event: "bucket.created"},
			{svc: "redis", event: "flush"},
			{svc: "redis", event: "aof.rewrite.completed"},
		}
		found := make(map[wantEvent]map[string]any, len(wants))

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			logsRes := env.inspect(t, "otlp", "logs", map[string]any{"service": "midbox", "limit": 200})
			logs, _ := logsRes["logs"].([]any)
			for _, item := range logs {
				rec, ok := item.(map[string]any)
				if !ok || rec["service"] != "midbox" {
					continue
				}
				attrs, _ := rec["attributes"].(map[string]any)
				if attrs == nil {
					continue
				}
				svc, _ := attrs["midbox.service"].(string)
				ev, _ := attrs["midbox.event"].(string)
				key := wantEvent{svc: svc, event: ev}
				for _, w := range wants {
					if key == w {
						found[key] = rec
					}
				}
			}
			if len(found) == len(wants) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}

		for _, w := range wants {
			rec, ok := found[w]
			if !ok {
				logsRes := env.inspect(t, "otlp", "logs", map[string]any{"service": "midbox", "limit": 200})
				t.Fatalf("missing middleware operational log midbox.service=%q midbox.event=%q; got logs=%+v", w.svc, w.event, logsRes["logs"])
			}
			attrs := rec["attributes"].(map[string]any)
			if w.event == "bucket.created" && attrs["bucket"] != "smoke-op-logs" {
				t.Fatalf("bucket.created unexpected attrs: %+v", attrs)
			}
			if w.event == "flush" && attrs["command"] != "FLUSHDB" {
				t.Fatalf("redis flush unexpected attrs: %+v", attrs)
			}
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "otlp", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["spans_seeded"].(float64)) < 5 {
			t.Fatalf("seed_demo unexpected: %+v", seed)
		}

		summary := env.inspect(t, "otlp", "summary", nil)
		if summary["self_monitor"] != true || int(summary["traces"].(float64)) < 4 || int(summary["error_spans"].(float64)) < 1 {
			t.Fatalf("summary unexpected: %+v", summary)
		}

		// Waterfall trace lookup for our 2-span JSON trace
		detail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": jsonTraceID})
		spans := detail["spans"].([]any)
		if len(spans) != 2 || detail["has_error"] != true {
			t.Fatalf("trace detail unexpected: %+v", detail)
		}
		if int(spans[0].(map[string]any)["depth"].(float64)) != 0 || int(spans[1].(map[string]any)["depth"].(float64)) != 1 {
			t.Fatalf("expected waterfall depths [0, 1], got %+v", spans)
		}

		// Metric points query for specific metric name
		mPts := env.inspect(t, "otlp", "metrics", map[string]any{"name": "smoke.pb.latency"})
		pts := mPts["points"].([]any)
		if len(pts) != 1 || pts[0].(map[string]any)["value"].(float64) != 14.5 {
			t.Fatalf("metric points unexpected: %+v", mPts)
		}

		// Logs filtered by trace_id
		lRes := env.inspect(t, "otlp", "logs", map[string]any{"trace_id": pbTraceID})
		logs := lRes["logs"].([]any)
		if len(logs) != 1 || logs[0].(map[string]any)["body"] != "protobuf inventory warning" {
			t.Fatalf("logs by trace_id unexpected: %+v", lRes)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		addr = env.restartService(t, "otlp")
		base = "http://" + addr

		// Previously ingested JSON & Protobuf traces, metrics, and logs must survive restart.
		detail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": jsonTraceID})
		if int(detail["span_count"].(float64)) != 2 {
			t.Fatalf("json trace lost after restart: %+v", detail)
		}
		pbDetail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": pbTraceID})
		if int(pbDetail["span_count"].(float64)) != 1 {
			t.Fatalf("protobuf trace lost after restart: %+v", pbDetail)
		}
		mPts := env.inspect(t, "otlp", "metrics", map[string]any{"name": "smoke.queue.depth"})
		if len(mPts["points"].([]any)) != 1 {
			t.Fatalf("gzip metric lost after restart: %+v", mPts)
		}
		lRes := env.inspect(t, "otlp", "logs", map[string]any{"trace_id": jsonTraceID})
		if len(lRes["logs"].([]any)) != 1 {
			t.Fatalf("gzip log lost after restart: %+v", lRes)
		}
		grpcDetail := env.inspect(t, "otlp", "trace", map[string]any{"trace_id": grpcTraceID})
		if int(grpcDetail["span_count"].(float64)) != 1 {
			t.Fatalf("grpc trace lost after restart: %+v", grpcDetail)
		}
		promPts := env.inspect(t, "otlp", "metrics", map[string]any{"name": "smoke_prom_requests_total"})
		if len(promPts["points"].([]any)) != 1 {
			t.Fatalf("prometheus remote write metric lost after restart: %+v", promPts)
		}
		lokiLogs := env.inspect(t, "otlp", "logs", map[string]any{"service": "smoke-loki-pb"})
		if len(lokiLogs["logs"].([]any)) != 1 {
			t.Fatalf("loki push log lost after restart: %+v", lokiLogs)
		}

		// Verify health endpoint responds cleanly after restart and reports grpc_port
		resp, err := client.Get(base + "/health")
		if err != nil {
			t.Fatalf("post-restart GET /health: %v", err)
		}
		var health map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&health)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || int(health["grpc_port"].(float64)) != grpcPort {
			t.Fatalf("post-restart health unexpected: status=%d body=%+v", resp.StatusCode, health)
		}
	})
}
