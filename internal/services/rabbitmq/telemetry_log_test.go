package rabbitmq

import (
	"context"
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

	logger := core.NewServiceLogger(hub, "default", "rabbitmq", "test")

	svc := New().(*Service)
	ctx := context.Background()
	if err := svc.Start(ctx, core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Logger:  logger,
	}); err != nil {
		t.Fatalf("start rabbitmq: %v", err)
	}
	defer func() { _ = svc.Stop(ctx) }()

	// 1. Exchange & Queue lifecycle logs (only newly created / deleted / non-empty purged).
	if err := svc.broker.DeclareExchange("orders.ex", ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatalf("declare exchange: %v", err)
	}
	// Redeclaring same exchange or built-in exchange must NOT emit another exchange.declared.
	if err := svc.broker.DeclareExchange("orders.ex", ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatalf("redeclare exchange: %v", err)
	}
	if err := svc.broker.DeclareExchange("amq.direct", ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatalf("redeclare builtin exchange: %v", err)
	}
	if got := len(sink.eventsByName("exchange.declared")); got != 1 {
		t.Fatalf("exchange.declared count = %d, want 1", got)
	}
	exRec := sink.eventsByName("exchange.declared")[0]
	if exRec.Attributes["exchange"] != "orders.ex" || exRec.Attributes["type"] != ExchangeDirect || exRec.Attributes["durable"] != true {
		t.Fatalf("unexpected exchange.declared attrs: %#v", exRec.Attributes)
	}

	// Declare DLX + DLQ + main queue with DLX & short TTL.
	if err := svc.broker.DeclareExchange("dlx.ex", ExchangeDirect, false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	if _, _, _, err := svc.broker.DeclareQueue(0, "orders.dlq", false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	if _, _, _, err := svc.broker.DeclareQueue(0, "orders.q", false, true, false, false, FieldTable{
		"x-dead-letter-exchange":    "dlx.ex",
		"x-dead-letter-routing-key": "dead.key",
	}); err != nil {
		t.Fatalf("declare queue: %v", err)
	}
	// Redeclaring existing queue must NOT emit another queue.declared.
	if _, _, _, err := svc.broker.DeclareQueue(0, "orders.q", false, true, false, false, FieldTable{
		"x-dead-letter-exchange":    "dlx.ex",
		"x-dead-letter-routing-key": "dead.key",
	}); err != nil {
		t.Fatalf("redeclare queue: %v", err)
	}
	if got := len(sink.eventsByName("queue.declared")); got != 2 {
		t.Fatalf("queue.declared count = %d, want 2", got)
	}
	if err := svc.broker.BindQueue(0, "orders.dlq", "dlx.ex", "dead.key", nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}
	if err := svc.broker.BindQueue(0, "orders.q", "orders.ex", "rk", nil); err != nil {
		t.Fatalf("bind queue: %v", err)
	}

	// Regular publish must NOT emit operational logs.
	beforePub := len(sink.snapshot())
	if _, err := svc.broker.Publish("orders.ex", "rk", []byte("hello"), BasicProperties{DeliveryMode: 2}, "test"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if afterPub := len(sink.snapshot()); afterPub != beforePub {
		t.Fatalf("regular publish emitted %d unexpected logs", afterPub-beforePub)
	}

	// Purge non-empty queue -> queue.purged; purging again when empty emits nothing extra.
	if purged, err := svc.broker.PurgeQueue(0, "orders.q"); err != nil || purged != 1 {
		t.Fatalf("purge queue = (%d, %v), want (1, nil)", purged, err)
	}
	if purged, err := svc.broker.PurgeQueue(0, "orders.q"); err != nil || purged != 0 {
		t.Fatalf("second purge = (%d, %v), want (0, nil)", purged, err)
	}
	if evs := sink.eventsByName("queue.purged"); len(evs) != 1 || evs[0].Attributes["purged"] != 1 || evs[0].Attributes["queue"] != "orders.q" {
		t.Fatalf("unexpected queue.purged events: %#v", evs)
	}

	// 2. TTL expiration + DLX routing.
	if _, err := svc.broker.Publish("orders.ex", "rk", []byte("expiring"), BasicProperties{Expiration: "10"}, "test"); err != nil {
		t.Fatalf("publish expiring: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	svc.broker.SweepExpired()

	if evs := sink.eventsByName("ttl.expired"); len(evs) != 1 || evs[0].Attributes["queue"] != "orders.q" || evs[0].Attributes["expired"] != 1 {
		t.Fatalf("unexpected ttl.expired events: %#v", evs)
	}
	if evs := sink.eventsByName("dlx.routed"); len(evs) != 1 || evs[0].Attributes["dlx"] != "dlx.ex" || evs[0].Attributes["reason"] != "expired" || evs[0].Attributes["routing_key"] != "dead.key" {
		t.Fatalf("unexpected dlx.routed events: %#v", evs)
	}

	// 3. Channel error & Connection error via wire client.
	cli, err := dialAMQPRaw(svc.Addr())
	if err != nil {
		t.Fatalf("dial amqp: %v", err)
	}
	if code, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil || code != ReplySuccess {
		cli.close()
		t.Fatalf("handshake failed: code=%d err=%v", code, err)
	}
	if err := cli.openChannel(1); err != nil {
		cli.close()
		t.Fatalf("openChannel: %v", err)
	}
	// Passive declare of nonexistent queue triggers channel.error (404 NOT_FOUND).
	var qW Writer
	qW.MethodHeader(ClassQueue, MethodQueueDeclare)
	qW.U16(0)
	qW.ShortStr("does.not.exist")
	qW.U8(1 << 0) // passive=true
	_ = qW.Table(nil)
	if err := cli.writeFrame(FrameMethod, 1, qW.Bytes()); err != nil {
		cli.close()
		t.Fatalf("write passive declare: %v", err)
	}
	if ch, cls, meth, _, err := cli.readMethod(2 * time.Second); err != nil || ch != 1 || cls != ClassChannel || meth != MethodChannelClose {
		cli.close()
		t.Fatalf("expected Channel.Close, got ch=%d cls=%d meth=%d err=%v", ch, cls, meth, err)
	}
	if evs := sink.eventsByName("channel.error"); len(evs) != 1 || evs[0].Attributes["reply_code"] != int(ReplyNotFound) || evs[0].Attributes["channel"] != 1 {
		cli.close()
		t.Fatalf("unexpected channel.error events: %#v", evs)
	}

	// Send method on unopened channel 9 -> connection.error (504 CHANNEL_ERROR).
	var badW Writer
	badW.MethodHeader(ClassQueue, MethodQueuePurge)
	badW.U16(0)
	badW.ShortStr("orders.q")
	badW.Bool(false)
	_ = cli.writeFrame(FrameMethod, 9, badW.Bytes())
	if ch, cls, meth, _, err := cli.readMethod(2 * time.Second); err != nil || ch != 0 || cls != ClassConnection || meth != MethodConnectionClose {
		cli.close()
		t.Fatalf("expected Connection.Close, got ch=%d cls=%d meth=%d err=%v", ch, cls, meth, err)
	}
	cli.close()
	if evs := sink.eventsByName("connection.error"); len(evs) != 1 || evs[0].Attributes["reply_code"] != int(ReplyChannelError) || evs[0].Attributes["channel"] != 0 {
		t.Fatalf("unexpected connection.error events: %#v", evs)
	}

	// 4. Auth failed (must NOT leak password).
	secretPass := "super-secret-rabbit-pw"
	svc.broker.setAuthCheck(func(_, _, _ string) bool { return false })
	authCli, err := dialAMQPRaw(svc.Addr())
	if err != nil {
		t.Fatalf("dial amqp for auth: %v", err)
	}
	if code, err := authCli.handshake("PLAIN", "alice", secretPass, "/", 0, 0); code != ReplyAccessRefused {
		authCli.close()
		t.Fatalf("expected ReplyAccessRefused, got code=%d err=%v", code, err)
	}
	authCli.close()
	svc.broker.setAuthCheck(nil)

	authEvs := sink.eventsByName("auth.failed")
	if len(authEvs) != 1 || authEvs[0].Attributes["username"] != "alice" || authEvs[0].Attributes["mechanism"] != "PLAIN" || authEvs[0].Attributes["remote_addr"] == "" {
		t.Fatalf("unexpected auth.failed events: %#v", authEvs)
	}
	if strings.Contains(authEvs[0].Body, secretPass) {
		t.Fatalf("auth.failed log body leaked password: %q", authEvs[0].Body)
	}
	for k, v := range authEvs[0].Attributes {
		if s, ok := v.(string); ok && strings.Contains(s, secretPass) {
			t.Fatalf("auth.failed attr %q leaked password", k)
		}
	}

	// 5. Delete queue & exchange + WAL compaction.
	if _, err := svc.broker.DeleteQueue(0, "orders.q", false, false); err != nil {
		t.Fatalf("delete queue: %v", err)
	}
	if _, err := svc.broker.DeleteQueue(0, "orders.q", false, false); err != nil {
		t.Fatalf("second delete queue: %v", err)
	}
	if evs := sink.eventsByName("queue.deleted"); len(evs) != 1 || evs[0].Attributes["queue"] != "orders.q" {
		t.Fatalf("unexpected queue.deleted events: %#v", evs)
	}

	if err := svc.broker.DeleteExchange("orders.ex", false); err != nil {
		t.Fatalf("delete exchange: %v", err)
	}
	if err := svc.broker.DeleteExchange("orders.ex", false); err != nil {
		t.Fatalf("second delete exchange: %v", err)
	}
	if evs := sink.eventsByName("exchange.deleted"); len(evs) != 1 || evs[0].Attributes["exchange"] != "orders.ex" {
		t.Fatalf("unexpected exchange.deleted events: %#v", evs)
	}

	svc.broker.mu.Lock()
	err = svc.broker.compactLocked()
	svc.broker.mu.Unlock()
	if err != nil {
		t.Fatalf("compactLocked: %v", err)
	}
	if evs := sink.eventsByName("wal.compacted"); len(evs) != 1 || evs[0].Attributes["messages"] != 1 {
		t.Fatalf("unexpected wal.compacted events: %#v", evs)
	}
}
