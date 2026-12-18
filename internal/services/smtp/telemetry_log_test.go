package smtp

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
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
func (m *mockTelemetrySink) IngestInternalLogs(logs []core.TelemetryLog) {
	m.mu.Lock()
	m.logs = append(m.logs, logs...)
	m.mu.Unlock()
}
func (m *mockTelemetrySink) SelfMonitorConfig() (bool, time.Duration) {
	return true, time.Hour
}

func (m *mockTelemetrySink) snapshot() []core.TelemetryLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.TelemetryLog, len(m.logs))
	copy(out, m.logs)
	return out
}

func (m *mockTelemetrySink) findEvent(event string) (core.TelemetryLog, bool) {
	for _, rec := range m.snapshot() {
		if rec.Attributes["midbox.event"] == event {
			return rec, true
		}
	}
	return core.TelemetryLog{}, false
}

func TestServiceTelemetryLogs(t *testing.T) {
	sink := &mockTelemetrySink{}
	hub := core.NewTelemetryHub(nil)
	hub.Attach("test-sink", sink)
	t.Cleanup(hub.Close)

	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "demo",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"max_messages": 10,
			"max_size_mb":  1,
			"persist":      true,
		},
		Logger: core.NewServiceLogger(hub, "demo", "smtp", "0.1.0"),
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = svc.Stop(ctx)
	})

	c := dialRaw(t, svc.Addr())
	defer c.close()
	if code, _ := c.readResp(); code != 220 {
		t.Fatalf("expected 220 banner, got %d", code)
	}
	if code, _ := c.cmd("EHLO client.local"); code != 250 {
		t.Fatalf("expected 250 EHLO, got %d", code)
	}

	// 1) auth.failed (client cancels AUTH LOGIN at password prompt; never logs secrets)
	if code, _ := c.cmd("AUTH LOGIN"); code != 334 {
		t.Fatalf("expected 334 username prompt, got %d", code)
	}
	if code, _ := c.cmd(base64.StdEncoding.EncodeToString([]byte("alice"))); code != 334 {
		t.Fatalf("expected 334 password prompt, got %d", code)
	}
	if code, _ := c.cmd("*"); code != 501 {
		t.Fatalf("expected 501 canceled, got %d", code)
	}
	rec, ok := sink.findEvent("auth.failed")
	if !ok {
		t.Fatalf("expected auth.failed log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "smtp" || rec.SeverityText != "WARN" ||
		rec.Attributes["mechanism"] != "LOGIN" || rec.Attributes["username"] != "alice" || rec.Attributes["remote_addr"] == "" {
		t.Fatalf("unexpected auth.failed log: %+v", rec)
	}

	// 2) message.rejected_size (declared ESMTP SIZE > 1 MiB)
	const oversized = 2 * 1024 * 1024
	if code, _ := c.cmd(fmt.Sprintf("MAIL FROM:<big@example.com> SIZE=%d", oversized)); code != 552 {
		t.Fatalf("expected 552 oversized MAIL, got %d", code)
	}
	rec, ok = sink.findEvent("message.rejected_size")
	if !ok {
		t.Fatalf("expected message.rejected_size log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "smtp" || rec.SeverityText != "WARN" ||
		rec.Attributes["from"] != "big@example.com" || rec.Attributes["size_bytes"] != int64(oversized) ||
		rec.Attributes["max_bytes"] != int64(1024*1024) || rec.Attributes["remote_addr"] == "" {
		t.Fatalf("unexpected message.rejected_size log: %+v", rec)
	}

	// Normal single message receipt below max_messages must NOT emit store/operational logs.
	beforeNormal := len(sink.snapshot())
	rawMsg := BuildEML(ComposeOptions{
		From:     "sender@example.com",
		To:       []string{"dev@midbox.local"},
		Subject:  "normal",
		TextBody: "hello",
	})
	if _, err := svc.store.Add("sender@example.com", []string{"dev@midbox.local"}, "127.0.0.1:9999", "client.local", rawMsg); err != nil {
		t.Fatalf("store.Add normal: %v", err)
	}
	if got := len(sink.snapshot()); got != beforeNormal {
		t.Fatalf("expected normal message receipt not to emit logs, before=%d after=%d", beforeNormal, got)
	}

	// 3) store.evicted & 4) store.compacted (push past max_messages=10 and compactThreshold=32 evictions)
	for i := 0; i < 42; i++ {
		body := BuildEML(ComposeOptions{
			From:     "batch@example.com",
			To:       []string{"dev@midbox.local"},
			Subject:  fmt.Sprintf("msg-%d", i),
			TextBody: strings.Repeat("x", 32),
		})
		if _, err := svc.store.Add("batch@example.com", []string{"dev@midbox.local"}, "127.0.0.1:9999", "client.local", body); err != nil {
			t.Fatalf("store.Add #%d: %v", i, err)
		}
	}
	rec, ok = sink.findEvent("store.evicted")
	if !ok {
		t.Fatalf("expected store.evicted log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "smtp" || rec.SeverityText != "INFO" ||
		rec.Attributes["evicted"] != 1 || rec.Attributes["retained"] != 10 {
		t.Fatalf("unexpected store.evicted log: %+v", rec)
	}

	rec, ok = sink.findEvent("store.compacted")
	if !ok {
		t.Fatalf("expected store.compacted log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "smtp" || rec.SeverityText != "INFO" ||
		rec.Attributes["messages"] != 10 || rec.Attributes["bytes"].(int64) <= 0 {
		t.Fatalf("unexpected store.compacted log: %+v", rec)
	}

	// 5) inbox.cleared
	if _, err := svc.Inspect(context.Background(), "clear", nil); err != nil {
		t.Fatalf("Inspect clear: %v", err)
	}
	rec, ok = sink.findEvent("inbox.cleared")
	if !ok {
		t.Fatalf("expected inbox.cleared log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "smtp" || rec.SeverityText != "INFO" || rec.Attributes["deleted"] != 10 {
		t.Fatalf("unexpected inbox.cleared log: %+v", rec)
	}
}
