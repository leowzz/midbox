package nats

import (
	"context"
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

func TestOperationalTelemetryLogs(t *testing.T) {
	sink := &mockTelemetrySink{}
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	hub.Attach("mock", sink)

	logger := core.NewServiceLogger(hub, "default", "nats", "test")

	svc := New().(*Service)
	ctx := context.Background()
	if err := svc.Start(ctx, core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"max_payload_kb":  64,
			"persist_history": false,
		},
		Logger: logger,
	}); err != nil {
		t.Fatalf("start nats: %v", err)
	}
	defer func() { _ = svc.Stop(ctx) }()

	// 1. Regular PUB/SUB/MSG must emit ZERO logs.
	c1 := dialTestClient(t, svc.Addr())
	defer c1.close()
	c1.writeRaw("CONNECT {\"verbose\":true,\"headers\":true,\"no_responders\":true,\"name\":\"worker-1\"}\r\n")
	if got := c1.readLine(2 * time.Second); got != "+OK" {
		t.Fatalf("expected +OK, got %q", got)
	}
	c1.writeRaw("SUB orders.created 1\r\n")
	if got := c1.readLine(2 * time.Second); got != "+OK" {
		t.Fatalf("expected +OK for SUB, got %q", got)
	}
	c1.writeRaw("PUB orders.created 5\r\nhello\r\n")
	if got := c1.readLine(2 * time.Second); got != "+OK" {
		t.Fatalf("expected +OK for PUB, got %q", got)
	}
	_ = c1.readMsg(2 * time.Second)
	if got := len(sink.snapshot()); got != 0 {
		t.Fatalf("hot-path PUB/SUB/MSG emitted %d unexpected logs: %#v", got, sink.snapshot())
	}

	// 2. no_responders via wire client request (503).
	c1.writeRaw("SUB _INBOX.req1 2\r\n")
	_ = c1.readLine(2 * time.Second)
	c1.writeRaw("PUB rpc.missing _INBOX.req1 2\r\nhi\r\n")
	_ = c1.readLine(2 * time.Second) // +OK
	msg503 := c1.readMsg(2 * time.Second)
	if !msg503.isHMsg {
		t.Fatalf("expected HMSG 503 no responders, got %+v", msg503)
	}
	noResp := sink.eventsByName("no_responders")
	if len(noResp) != 1 || noResp[0].Attributes["subject"] != "rpc.missing" || noResp[0].Attributes["client_name"] != "worker-1" {
		t.Fatalf("unexpected no_responders events: %#v", noResp)
	}

	// 3. client.kicked via Inspector.
	clients := svc.broker.ListClients()
	if len(clients) != 1 {
		t.Fatalf("expected 1 client, got %d", len(clients))
	}
	if _, err := svc.Inspect(ctx, "kick_client", map[string]any{"client_id": clients[0].ID}); err != nil {
		t.Fatalf("kick_client: %v", err)
	}
	kicked := sink.eventsByName("client.kicked")
	if len(kicked) != 1 || kicked[0].Attributes["client_id"] != clients[0].ID || kicked[0].Attributes["client_name"] != "worker-1" {
		t.Fatalf("unexpected client.kicked events: %#v", kicked)
	}

	// 4. payload.exceeded via wire client PUB > 64 KiB.
	c2 := dialTestClient(t, svc.Addr())
	defer c2.close()
	c2.writeRaw("CONNECT {\"verbose\":true,\"name\":\"big-pub\"}\r\n")
	_ = c2.readLine(2 * time.Second)
	oversize := 64*1024 + 10
	c2.writeRaw(fmt.Sprintf("PUB huge.msg %d\r\n", oversize))
	if line := c2.readLine(2 * time.Second); !strings.Contains(line, "Maximum Payload Violation") {
		t.Fatalf("expected Maximum Payload Violation, got %q", line)
	}
	payEvs := sink.eventsByName("payload.exceeded")
	if len(payEvs) != 1 || payEvs[0].Attributes["size_bytes"] != int64(oversize) || payEvs[0].Attributes["max_bytes"] != int64(64*1024) || payEvs[0].Attributes["client_name"] != "big-pub" {
		t.Fatalf("unexpected payload.exceeded events: %#v", payEvs)
	}

	// 5. auth.failed (must NOT leak auth_token or password).
	secretToken := "nats-secret-tok-999"
	svc.broker.setAuthCheck(func(opts ConnectOpts) bool { return false })
	c3 := dialTestClient(t, svc.Addr())
	defer c3.close()
	c3.writeRaw(fmt.Sprintf("CONNECT {\"name\":\"bad-client\",\"auth_token\":\"%s\"}\r\n", secretToken))
	if line := c3.readLine(2 * time.Second); !strings.Contains(line, "Authorization Violation") {
		t.Fatalf("expected Authorization Violation, got %q", line)
	}
	svc.broker.setAuthCheck(nil)

	authEvs := sink.eventsByName("auth.failed")
	if len(authEvs) != 1 || authEvs[0].Attributes["client_name"] != "bad-client" || authEvs[0].Attributes["remote_addr"] == "" {
		t.Fatalf("unexpected auth.failed events: %#v", authEvs)
	}
	if strings.Contains(authEvs[0].Body, secretToken) {
		t.Fatalf("auth.failed body leaked secret token: %q", authEvs[0].Body)
	}
	for k, v := range authEvs[0].Attributes {
		if s, ok := v.(string); ok && strings.Contains(s, secretToken) {
			t.Fatalf("auth.failed attr %q leaked secret token", k)
		}
	}

	// 6. history.cleared via Inspector.
	if _, err := svc.Inspect(ctx, "clear_history", nil); err != nil {
		t.Fatalf("clear_history: %v", err)
	}
	clearedEvs := sink.eventsByName("history.cleared")
	if len(clearedEvs) != 1 {
		t.Fatalf("expected 1 history.cleared event, got %d", len(clearedEvs))
	}
	if clearedCount, ok := clearedEvs[0].Attributes["cleared"].(int); !ok || clearedCount < 1 {
		t.Fatalf("expected cleared >= 1, got %#v", clearedEvs[0].Attributes["cleared"])
	}
}
