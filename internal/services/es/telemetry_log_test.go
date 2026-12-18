package es

import (
	"context"
	"net/http"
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

func TestESOperationalLogs(t *testing.T) {
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	sink := &mockLogSink{}
	hub.Attach("test", sink)
	logger := core.NewServiceLogger(hub, "proj-1", "es", "test")

	dataDir := t.TempDir()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
		Options: map[string]any{
			"auto_create_index": true,
			"fsync":             "always",
		},
	}); err != nil {
		t.Fatalf("start es: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	base := "http://" + svc.ListenAddr()
	doReq := func(method, path, body string) int {
		t.Helper()
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do %s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	// index.created (manual)
	if st := doReq(http.MethodPut, "/books", `{}`); st != http.StatusOK {
		t.Fatalf("create index status=%d", st)
	}
	if rec, ok := sink.find("index.created"); !ok {
		t.Fatalf("expected index.created log")
	} else if rec.Attributes["midbox.service"] != "es" || rec.Attributes["index"] != "books" || rec.Attributes["auto_created"] != false {
		t.Fatalf("unexpected index.created attrs: %+v", rec.Attributes)
	}

	// Hot-path doc index + valid search on existing index must not emit logs.
	sink.reset()
	if st := doReq(http.MethodPut, "/books/_doc/1", `{"title":"go concurrency"}`); st != http.StatusCreated {
		t.Fatalf("index doc status=%d", st)
	}
	if st := doReq(http.MethodPost, "/books/_search", `{"query":{"match":{"title":"go"}}}`); st != http.StatusOK {
		t.Fatalf("search status=%d", st)
	}
	if n := len(sink.snapshot()); n != 0 {
		t.Fatalf("expected 0 logs for hot-path index+search, got %d", n)
	}

	// index.created (auto-created)
	if st := doReq(http.MethodPut, "/auto-idx/_doc/1", `{"msg":"hello"}`); st != http.StatusCreated {
		t.Fatalf("auto-create doc status=%d", st)
	}
	if rec, ok := sink.find("index.created"); !ok {
		t.Fatalf("expected auto index.created log")
	} else if rec.Attributes["index"] != "auto-idx" || rec.Attributes["auto_created"] != true {
		t.Fatalf("unexpected auto index.created attrs: %+v", rec.Attributes)
	}

	// query.error (malformed search JSON)
	sink.reset()
	if st := doReq(http.MethodPost, "/books/_search", `{bad-json`); st != http.StatusBadRequest {
		t.Fatalf("bad search status=%d", st)
	}
	if rec, ok := sink.find("query.error"); !ok {
		t.Fatalf("expected query.error log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["index"] != "books" || rec.Attributes["status"] != http.StatusBadRequest {
		t.Fatalf("unexpected query.error record: %+v", rec)
	}

	// wal.compacted
	sink.reset()
	if err := svc.engine.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if rec, ok := sink.find("wal.compacted"); !ok {
		t.Fatalf("expected wal.compacted log")
	} else {
		if rec.Attributes["indices"].(int) != 2 || rec.Attributes["docs"].(int64) != 2 || rec.Attributes["bytes"].(int64) <= 0 {
			t.Fatalf("unexpected wal.compacted attrs: %+v", rec.Attributes)
		}
	}

	// index.deleted
	sink.reset()
	if st := doReq(http.MethodDelete, "/auto-idx", ""); st != http.StatusOK {
		t.Fatalf("delete index status=%d", st)
	}
	if rec, ok := sink.find("index.deleted"); !ok {
		t.Fatalf("expected index.deleted log")
	} else if rec.Attributes["index"] != "auto-idx" {
		t.Fatalf("unexpected index.deleted attrs: %+v", rec.Attributes)
	}

	// Restart on same DataDir -> wal.replayed
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop es: %v", err)
	}
	sink.reset()

	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
	}); err != nil {
		t.Fatalf("restart es: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	if rec, ok := sink.find("wal.replayed"); !ok {
		t.Fatalf("expected wal.replayed log on restart")
	} else {
		if rec.Attributes["midbox.service"] != "es" || rec.SeverityText != "INFO" {
			t.Fatalf("unexpected wal.replayed record: %+v", rec)
		}
		if rec.Attributes["indices"].(int) != 1 || rec.Attributes["docs"].(int64) != 1 {
			t.Fatalf("unexpected wal.replayed attrs: %+v", rec.Attributes)
		}
	}
}
