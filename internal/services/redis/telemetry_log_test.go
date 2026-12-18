package redis

import (
	"bufio"
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

type mockLogSink struct {
	mu   sync.Mutex
	logs []core.TelemetryLog
}

func (m *mockLogSink) IngestInternalSpans([]core.TelemetrySpan)     {}
func (m *mockLogSink) IngestInternalMetrics([]core.TelemetryMetric) {}
func (m *mockLogSink) IngestInternalLogs(logs []core.TelemetryLog) {
	m.mu.Lock()
	m.logs = append(m.logs, logs...)
	m.mu.Unlock()
}
func (m *mockLogSink) SelfMonitorConfig() (bool, time.Duration) { return true, time.Minute }

func (m *mockLogSink) snapshot() []core.TelemetryLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]core.TelemetryLog, len(m.logs))
	copy(out, m.logs)
	return out
}

func (m *mockLogSink) reset() {
	m.mu.Lock()
	m.logs = nil
	m.mu.Unlock()
}

func (m *mockLogSink) find(event string) (core.TelemetryLog, bool) {
	for _, rec := range m.snapshot() {
		if rec.Attributes["midbox.event"] == event {
			return rec, true
		}
	}
	return core.TelemetryLog{}, false
}

func TestRedisOperationalLogs(t *testing.T) {
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	sink := &mockLogSink{}
	hub.Attach("test", sink)
	logger := core.NewServiceLogger(hub, "proj-1", "redis", "test")

	dataDir := t.TempDir()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
		Options: map[string]any{
			"aof":               true,
			"fsync":             "always",
			"lua_time_limit_ms": 80,
		},
	}); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	addr := svc.listener.Addr().String()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial redis: %v", err)
	}
	defer conn.Close()
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	send := func(args ...string) string {
		t.Helper()
		if _, err := rw.Write(EncodeCommand(args)); err != nil {
			t.Fatalf("write cmd: %v", err)
		}
		if err := rw.Flush(); err != nil {
			t.Fatalf("flush cmd: %v", err)
		}
		line, err := rw.ReadString('\n')
		if err != nil {
			t.Fatalf("read reply: %v", err)
		}
		return strings.TrimSpace(line)
	}

	// Hot-path SET/GET must not emit operational logs.
	if got := send("SET", "k1", "v1"); got != "+OK" {
		t.Fatalf("SET got %q", got)
	}
	if got := send("GET", "k1"); !strings.HasPrefix(got, "$2") {
		t.Fatalf("GET got %q", got)
	}
	_, _ = rw.ReadString('\n') // consume bulk payload line
	if n := len(sink.snapshot()); n != 0 {
		t.Fatalf("expected 0 logs for hot-path SET/GET, got %d", n)
	}

	// auth.failed (wrong number of args)
	if got := send("AUTH"); !strings.HasPrefix(got, "-ERR") {
		t.Fatalf("AUTH wrong args got %q", got)
	}
	if rec, ok := sink.find("auth.failed"); !ok {
		t.Fatalf("expected auth.failed log")
	} else {
		if rec.Attributes["midbox.service"] != "redis" || rec.SeverityText != "WARN" {
			t.Fatalf("unexpected auth.failed record: %+v", rec)
		}
		if rec.Attributes["remote_addr"] == "" {
			t.Fatalf("expected non-empty remote_addr in auth.failed")
		}
	}

	// lua.error & lua.timeout
	if got := send("EVAL", "return redis.call('NONEXISTENT')", "0"); !strings.HasPrefix(got, "-ERR") {
		t.Fatalf("EVAL error got %q", got)
	}
	if rec, ok := sink.find("lua.error"); !ok {
		t.Fatalf("expected lua.error log")
	} else if rec.Attributes["script_sha"] == "" || rec.Attributes["err"] == "" {
		t.Fatalf("unexpected lua.error attrs: %+v", rec.Attributes)
	}

	if got := send("EVAL", "while true do end", "0"); !strings.HasPrefix(got, "-ERR") {
		t.Fatalf("EVAL timeout got %q", got)
	}
	if rec, ok := sink.find("lua.timeout"); !ok {
		t.Fatalf("expected lua.timeout log")
	} else if rec.Attributes["script_sha"] == "" || rec.SeverityText != "WARN" {
		t.Fatalf("unexpected lua.timeout record: %+v", rec)
	}

	// flush (FLUSHDB + FLUSHALL)
	if got := send("FLUSHDB"); got != "+OK" {
		t.Fatalf("FLUSHDB got %q", got)
	}
	if rec, ok := sink.find("flush"); !ok {
		t.Fatalf("expected flush log")
	} else if rec.Attributes["command"] != "FLUSHDB" || rec.Attributes["db"] != 0 {
		t.Fatalf("unexpected flush attrs: %+v", rec.Attributes)
	}

	// Re-seed one key so rewrite and restart replay have content.
	if got := send("SET", "persist_key", "persist_val"); got != "+OK" {
		t.Fatalf("SET persist_key got %q", got)
	}

	// AOF rewrite started + completed
	if err := svc.store.RewriteAOFSync(context.Background()); err != nil {
		t.Fatalf("RewriteAOFSync: %v", err)
	}
	if rec, ok := sink.find("aof.rewrite.started"); !ok {
		t.Fatalf("expected aof.rewrite.started log")
	} else if rec.Attributes["trigger"] != "manual" {
		t.Fatalf("unexpected aof.rewrite.started attrs: %+v", rec.Attributes)
	}
	if rec, ok := sink.find("aof.rewrite.completed"); !ok {
		t.Fatalf("expected aof.rewrite.completed log")
	} else if rec.Attributes["trigger"] != "manual" || rec.Attributes["keys"].(int64) != 1 {
		t.Fatalf("unexpected aof.rewrite.completed attrs: %+v", rec.Attributes)
	}

	// AOF rewrite failed (create blocking dir at .rewrite.tmp path)
	tmpBlock := svc.aofPath + ".rewrite.tmp"
	if err := os.Mkdir(tmpBlock, 0o755); err != nil {
		t.Fatalf("mkdir block: %v", err)
	}
	if err := svc.store.RewriteAOFSync(context.Background()); err == nil {
		t.Fatalf("expected RewriteAOFSync failure when tmpPath is a dir")
	}
	_ = os.Remove(tmpBlock)
	if rec, ok := sink.find("aof.rewrite.failed"); !ok {
		t.Fatalf("expected aof.rewrite.failed log")
	} else if rec.SeverityText != "ERROR" || rec.Attributes["trigger"] != "manual" {
		t.Fatalf("unexpected aof.rewrite.failed record: %+v", rec)
	}

	// Restart on same DataDir -> aof.replayed
	_ = conn.Close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop redis: %v", err)
	}
	sink.reset()

	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
		Options: map[string]any{"aof": true, "fsync": "everysec"},
	}); err != nil {
		t.Fatalf("restart redis: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	if rec, ok := sink.find("aof.replayed"); !ok {
		t.Fatalf("expected aof.replayed log on restart")
	} else {
		if rec.Attributes["midbox.service"] != "redis" || rec.SeverityText != "INFO" {
			t.Fatalf("unexpected aof.replayed record: %+v", rec)
		}
		if cmds, ok := rec.Attributes["commands"].(int); !ok || cmds <= 0 {
			t.Fatalf("expected positive commands in aof.replayed, got %+v", rec.Attributes)
		}
	}
}
