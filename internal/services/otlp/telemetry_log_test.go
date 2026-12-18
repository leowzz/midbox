package otlp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

type mockTelemetrySink struct {
	mu   sync.Mutex
	logs []core.TelemetryLog
}

func (m *mockTelemetrySink) IngestInternalSpans([]core.TelemetrySpan)     {}
func (m *mockTelemetrySink) IngestInternalMetrics([]core.TelemetryMetric) {}
func (m *mockTelemetrySink) SelfMonitorConfig() (bool, time.Duration)     { return true, time.Minute }

func (m *mockTelemetrySink) IngestInternalLogs(logs []core.TelemetryLog) {
	m.mu.Lock()
	m.logs = append(m.logs, logs...)
	m.mu.Unlock()
}

func (m *mockTelemetrySink) snapshot() []core.TelemetryLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.TelemetryLog, len(m.logs))
	copy(out, m.logs)
	return out
}

func (m *mockTelemetrySink) eventsByName(name string) []core.TelemetryLog {
	all := m.snapshot()
	var out []core.TelemetryLog
	for _, rec := range all {
		if rec.Attributes["midbox.event"] == name {
			out = append(out, rec)
		}
	}
	return out
}

func TestOperationalTelemetryLogsMockSink(t *testing.T) {
	sink := &mockTelemetrySink{}
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	hub.Attach("mock", sink)

	logger := core.NewServiceLogger(hub, "default", "otlp", "test")

	svc := New().(*Service)
	ctx := context.Background()
	if err := svc.Start(ctx, core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":       0,
			"self_monitor":    true,
			"persist":         true,
			"max_spans":       100,
			"max_metrics":     100,
			"max_logs":        100,
			"retention_hours": 24,
		},
		Logger: logger,
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(ctx) }()

	baseURL := "http://" + svc.listener.Addr().String()
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	// 1. Valid OTLP ingest must NOT emit operational logs (hot-path silence).
	validBody := []byte(`{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"app"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"ok"}}]}]}]}`)
	resp, err := httpClient.Post(baseURL+"/v1/logs", "application/json", bytes.NewReader(validBody))
	if err != nil {
		t.Fatalf("POST /v1/logs: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if got := len(sink.snapshot()); got != 0 {
		t.Fatalf("valid OTLP ingest emitted %d unexpected logs: %#v", got, sink.snapshot())
	}

	// 2. Malformed payloads emit ingest.error (WarnLimited) with signal, status, err.
	badReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/traces", bytes.NewReader([]byte("{not-json")))
	badReq.Header.Set("Content-Type", "application/json")
	badResp, err := httpClient.Do(badReq)
	if err != nil {
		t.Fatalf("POST malformed traces: %v", err)
	}
	_, _ = io.Copy(io.Discard, badResp.Body)
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", badResp.StatusCode)
	}

	gzReq, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/metrics", bytes.NewReader([]byte("not-gzip")))
	gzReq.Header.Set("Content-Encoding", "gzip")
	gzResp, err := httpClient.Do(gzReq)
	if err != nil {
		t.Fatalf("POST bad gzip metrics: %v", err)
	}
	_, _ = io.Copy(io.Discard, gzResp.Body)
	_ = gzResp.Body.Close()
	if gzResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", gzResp.StatusCode)
	}

	ingestErrs := sink.eventsByName("ingest.error")
	if len(ingestErrs) != 2 {
		t.Fatalf("expected 2 ingest.error events, got %d: %#v", len(ingestErrs), ingestErrs)
	}
	if ingestErrs[0].Attributes["signal"] != "traces" || ingestErrs[0].Attributes["status"] != http.StatusBadRequest || ingestErrs[0].Attributes["err"] == "" {
		t.Fatalf("unexpected first ingest.error attrs: %#v", ingestErrs[0].Attributes)
	}
	if ingestErrs[1].Attributes["signal"] != "metrics" || ingestErrs[1].Attributes["status"] != http.StatusBadRequest {
		t.Fatalf("unexpected second ingest.error attrs: %#v", ingestErrs[1].Attributes)
	}

	// 3. retention.expired emits when expired > 0, and stays silent when 0 expired.
	oldNs := time.Now().Add(-48 * time.Hour).UnixNano()
	svc.store.AppendSpans([]SpanRecord{{TraceID: "t-old", SpanID: "s1", Name: "old", Service: "app", StartTimeUnixNano: oldNs, EndTimeUnixNano: oldNs + 1000}})
	svc.store.AppendMetrics([]MetricRecord{{Name: "m.old", Service: "app", Type: "gauge", TimeUnixNano: oldNs, Value: 1}})
	svc.store.AppendLogs([]LogRecord{{Body: "old-log", Service: "app", TimeUnixNano: oldNs}})

	es, em, el := svc.store.ExpireNow()
	if es != 1 || em != 1 || el != 1 {
		t.Fatalf("ExpireNow() = (%d,%d,%d), want (1,1,1)", es, em, el)
	}
	svc.store.WaitCompaction()
	// Second ExpireNow expires 0 -> must not emit another event.
	svc.store.ExpireNow()
	retEvs := sink.eventsByName("retention.expired")
	if len(retEvs) != 1 {
		t.Fatalf("expected 1 retention.expired event, got %d", len(retEvs))
	}
	if retEvs[0].Attributes["expired_spans"] != 1 || retEvs[0].Attributes["expired_metrics"] != 1 || retEvs[0].Attributes["expired_logs"] != 1 || retEvs[0].Attributes["retention_hours"] != 24 {
		t.Fatalf("unexpected retention.expired attrs: %#v", retEvs[0].Attributes)
	}

	// 4. wal.compacted emits for traces & metrics, NEVER for logs.
	nowNs := time.Now().UnixNano()
	spans := make([]SpanRecord, 210)
	for i := range spans {
		spans[i] = SpanRecord{
			TraceID: fmt.Sprintf("trace-%03d", i), SpanID: fmt.Sprintf("span-%03d", i),
			Name: "op", Service: "app", StartTimeUnixNano: nowNs + int64(i), EndTimeUnixNano: nowNs + int64(i) + 10,
		}
	}
	svc.store.AppendSpans(spans)
	svc.store.WaitCompaction()

	logs := make([]LogRecord, 210)
	for i := range logs {
		logs[i] = LogRecord{Body: fmt.Sprintf("log-%d", i), Service: "app", TimeUnixNano: nowNs + int64(i)}
	}
	svc.store.AppendLogs(logs)
	svc.store.WaitCompaction()

	walEvs := sink.eventsByName("wal.compacted")
	if len(walEvs) == 0 {
		t.Fatalf("expected wal.compacted event for traces compaction")
	}
	sawPopulatedTraces := false
	for _, ev := range walEvs {
		if ev.Attributes["signal"] == "logs" {
			t.Fatalf("wal.compacted must NEVER emit for logs signal: %#v", ev.Attributes)
		}
		if ev.Attributes["signal"] == "traces" {
			lines, okL := ev.Attributes["lines"].(int)
			nbytes, okB := ev.Attributes["bytes"].(int64)
			if !okL || !okB {
				t.Fatalf("missing lines/bytes in wal.compacted: %#v", ev.Attributes)
			}
			if lines == 100 && nbytes > 0 {
				sawPopulatedTraces = true
			}
		}
	}
	if !sawPopulatedTraces {
		t.Fatalf("expected traces wal.compacted event with lines=100 and bytes>0, got %#v", walEvs)
	}

	// 5. telemetry.cleared: emits for single signal ("traces"), stays silent for "all".
	if _, err := svc.Inspect(ctx, "clear", map[string]any{"signal": "traces"}); err != nil {
		t.Fatalf("clear traces: %v", err)
	}
	if _, err := svc.Inspect(ctx, "clear", map[string]any{"signal": "all"}); err != nil {
		t.Fatalf("clear all: %v", err)
	}
	clearEvs := sink.eventsByName("telemetry.cleared")
	if len(clearEvs) != 1 || clearEvs[0].Attributes["signal"] != "traces" {
		t.Fatalf("expected exactly 1 telemetry.cleared (traces), got %#v", clearEvs)
	}
}

func TestOTLPSelfMonitoringNonRecursionAndCleanClearAll(t *testing.T) {
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	logger := core.NewServiceLogger(hub, "default", "otlp", "test")

	svc := New().(*Service)
	ctx := context.Background()
	if err := svc.Start(ctx, core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"grpc_port":       0,
			"self_monitor":    true,
			"persist":         true,
			"max_spans":       100,
			"max_metrics":     100,
			"max_logs":        100,
			"retention_hours": 1,
		},
		Logger: logger,
	}); err != nil {
		t.Fatalf("start otlp: %v", err)
	}
	defer func() { _ = svc.Stop(ctx) }()

	// Attach OTLP service directly to the same hub that backs its own opts.Logger!
	hub.Attach("otlp", svc)
	defer hub.Detach("otlp")

	// 1. IngestInternalLogs past compaction threshold must NEVER recurse or deadlock.
	nowNs := time.Now().UnixNano()
	internalLogs := make([]core.TelemetryLog, 220)
	for i := range internalLogs {
		internalLogs[i] = core.TelemetryLog{
			TimeUnixNano:   nowNs + int64(i),
			SeverityNumber: 9,
			SeverityText:   "INFO",
			Body:           fmt.Sprintf("internal-%d", i),
			Service:        "midbox",
		}
	}
	svc.IngestInternalLogs(internalLogs)
	svc.store.WaitCompaction()
	_, _, _, logCount := svc.store.Counts()
	if logCount != 100 {
		t.Fatalf("expected ring capped at 100 logs with zero recursive logs, got %d", logCount)
	}

	// 2. Expire old span & trigger traces compaction while self-attached: zero deadlock, logs recorded cleanly.
	oldNs := time.Now().Add(-2 * time.Hour).UnixNano()
	svc.store.AppendSpans([]SpanRecord{{TraceID: "old-t", SpanID: "old-s", Name: "old", Service: "app", StartTimeUnixNano: oldNs, EndTimeUnixNano: oldNs + 1}})
	svc.store.ExpireNow()
	svc.store.WaitCompaction()

	if res := svc.store.QueryLogs("midbox", "", "", "", "retention.expired", 10, 0); res.Total == 0 {
		// Check by attribute since Body has "expired 1 telemetry records"
		all := svc.store.QueryLogs("midbox", "", "", "", "", 20, 0)
		found := false
		for _, l := range all.Logs {
			if l.Attributes["midbox.event"] == "retention.expired" {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected retention.expired log in self-monitored OTLP store, got %#v", all.Logs)
		}
	}

	// 3. Clear single signal ("traces") emits telemetry.cleared into logs.
	if _, err := svc.Inspect(ctx, "clear", map[string]any{"signal": "traces"}); err != nil {
		t.Fatalf("clear traces: %v", err)
	}
	allLogs := svc.store.QueryLogs("midbox", "", "", "", "", 20, 0)
	foundCleared := false
	for _, l := range allLogs.Logs {
		if l.Attributes["midbox.event"] == "telemetry.cleared" && l.Attributes["signal"] == "traces" {
			foundCleared = true
			break
		}
	}
	if !foundCleared {
		t.Fatalf("expected telemetry.cleared (traces) log in OTLP store")
	}

	// 4. Clear "all" must leave the store truly empty (0 spans, 0 metrics, 0 logs)!
	if _, err := svc.Inspect(ctx, "clear", map[string]any{"signal": "all"}); err != nil {
		t.Fatalf("clear all: %v", err)
	}
	spans, traces, metrics, logs := svc.store.Counts()
	if spans != 0 || traces != 0 || metrics != 0 || logs != 0 {
		t.Fatalf("after clear all, expected (0,0,0,0), got (%d,%d,%d,%d)", spans, traces, metrics, logs)
	}
}
