package mqtt

import (
	"context"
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

func (m *mockTelemetrySink) waitEvent(t *testing.T, event string, timeout time.Duration) core.TelemetryLog {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, rec := range m.snapshot() {
			if rec.Attributes["midbox.event"] == event {
				return rec
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for mqtt telemetry event %q; logs=%+v", event, m.snapshot())
	return core.TelemetryLog{}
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
		Options: map[string]any{"sys_interval_sec": 0},
		Logger:  core.NewServiceLogger(hub, "demo", "mqtt", "0.1.0"),
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(func() { _ = svc.Stop(context.Background()) })

	addr := svc.Addr()

	// Hot-path regular QoS 0 PUBLISH must NOT emit operational logs.
	pub := dialMQTT(t, addr, Proto311)
	if ack := pub.connect(&ConnectPacket{ClientID: "pub-qos0", CleanStart: true}); ack.ReasonCode != V3ConnAccepted {
		t.Fatalf("connect pub-qos0: %d", ack.ReasonCode)
	}
	pub.send(&PublishPacket{Topic: "sensors/temp", Payload: []byte("21.5"), QoS: 0})
	pub.send(&PingReqPacket{})
	if _, ok := pub.mustRead(2 * time.Second).(*PingRespPacket); !ok {
		t.Fatalf("expected PINGRESP")
	}
	pub.send(&DisconnectPacket{})
	pub.close()
	if got := len(sink.snapshot()); got != 0 {
		t.Fatalf("expected no logs on hot-path QoS 0 publish, got %+v", sink.snapshot())
	}

	// 1) client.taken_over
	c1 := dialMQTT(t, addr, Proto5)
	defer c1.close()
	if ack := c1.connect(&ConnectPacket{ClientID: "dup-client", CleanStart: true}); ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect dup-client #1: %d", ack.ReasonCode)
	}
	c2 := dialMQTT(t, addr, Proto5)
	defer c2.close()
	if ack := c2.connect(&ConnectPacket{ClientID: "dup-client", CleanStart: true}); ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect dup-client #2: %d", ack.ReasonCode)
	}
	rec := sink.waitEvent(t, "client.taken_over", 2*time.Second)
	if rec.Attributes["midbox.service"] != "mqtt" || rec.SeverityText != "WARN" ||
		rec.Attributes["client_id"] != "dup-client" || rec.Attributes["remote_addr"] == "" {
		t.Fatalf("unexpected client.taken_over log: %+v", rec)
	}

	// 2) lwt.published
	willClient := dialMQTT(t, addr, Proto311)
	if ack := willClient.connect(&ConnectPacket{
		ClientID:    "will-client",
		CleanStart:  true,
		WillFlag:    true,
		WillTopic:   "devices/will-client/state",
		WillPayload: []byte("offline"),
		WillQoS:     1,
		WillRetain:  true,
	}); ack.ReasonCode != V3ConnAccepted {
		t.Fatalf("connect will-client: %d", ack.ReasonCode)
	}
	willClient.close() // ungraceful close triggers LWT
	rec = sink.waitEvent(t, "lwt.published", 2*time.Second)
	if rec.Attributes["midbox.service"] != "mqtt" || rec.SeverityText != "INFO" ||
		rec.Attributes["client_id"] != "will-client" || rec.Attributes["topic"] != "devices/will-client/state" ||
		rec.Attributes["qos"] != 1 || rec.Attributes["retain"] != true {
		t.Fatalf("unexpected lwt.published log: %+v", rec)
	}

	// 3) client.kicked
	kickClient := dialMQTT(t, addr, Proto5)
	defer kickClient.close()
	if ack := kickClient.connect(&ConnectPacket{ClientID: "kick-me", CleanStart: true}); ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect kick-me: %d", ack.ReasonCode)
	}
	if _, err := svc.Inspect(context.Background(), "disconnect_client", map[string]any{"client_id": "kick-me"}); err != nil {
		t.Fatalf("Inspect disconnect_client: %v", err)
	}
	rec = sink.waitEvent(t, "client.kicked", 2*time.Second)
	if rec.Attributes["midbox.service"] != "mqtt" || rec.SeverityText != "WARN" || rec.Attributes["client_id"] != "kick-me" {
		t.Fatalf("unexpected client.kicked log: %+v", rec)
	}

	// 4) session.expired
	expirySec := uint32(1)
	expClient := dialMQTT(t, addr, Proto5)
	if ack := expClient.connect(&ConnectPacket{
		ClientID:   "expiring-client",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &expirySec},
	}); ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect expiring-client: %d", ack.ReasonCode)
	}
	expClient.send(&DisconnectPacket{ReasonCode: ReasonSuccess})
	expClient.close()

	// Wait briefly until session detaches, then force reaper check past expiry.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if svc.broker.reapExpiredSessions(time.Now().Add(5*time.Second)) > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	rec = sink.waitEvent(t, "session.expired", 2*time.Second)
	if rec.Attributes["midbox.service"] != "mqtt" || rec.SeverityText != "INFO" || rec.Attributes["client_id"] != "expiring-client" {
		t.Fatalf("unexpected session.expired log: %+v", rec)
	}

	// 5) protocol.error
	bad := dialMQTT(t, addr, Proto5)
	defer bad.close()
	if ack := bad.connect(&ConnectPacket{ClientID: "proto-err-client", CleanStart: true}); ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect proto-err-client: %d", ack.ReasonCode)
	}
	// Wildcard in PUBLISH topic is a protocol error.
	bad.send(&PublishPacket{Topic: "bad/+/topic", Payload: []byte("x"), QoS: 0})
	rec = sink.waitEvent(t, "protocol.error", 2*time.Second)
	if rec.Attributes["midbox.service"] != "mqtt" || rec.SeverityText != "WARN" ||
		rec.Attributes["client_id"] != "proto-err-client" || rec.Attributes["remote_addr"] == "" || rec.Attributes["err"] == "" {
		t.Fatalf("unexpected protocol.error log: %+v", rec)
	}
}
