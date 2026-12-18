package mongo

import (
	"context"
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

func TestMongoOperationalLogs(t *testing.T) {
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	sink := &mockLogSink{}
	hub.Attach("test", sink)
	logger := core.NewServiceLogger(hub, "proj-1", "mongo", "test")

	dataDir := t.TempDir()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
		Options: map[string]any{
			"default_db": "appdb",
			"fsync":      "always",
		},
	}); err != nil {
		t.Fatalf("start mongo: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	// collection.created
	if _, ok := svc.ExecuteCommand("appdb", Doc{{Key: "create", Value: "users"}}, "127.0.0.1:1234"); !ok {
		t.Fatalf("create collection failed")
	}
	if rec, ok := sink.find("collection.created"); !ok {
		t.Fatalf("expected collection.created log")
	} else if rec.Attributes["midbox.service"] != "mongo" || rec.Attributes["db"] != "appdb" || rec.Attributes["collection"] != "users" {
		t.Fatalf("unexpected collection.created attrs: %+v", rec.Attributes)
	}

	// index.created (unique)
	sink.reset()
	_, ok := svc.ExecuteCommand("appdb", Doc{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: []any{
			Doc{
				{Key: "name", Value: "email_unique"},
				{Key: "key", Value: Doc{{Key: "email", Value: int32(1)}}},
				{Key: "unique", Value: true},
			},
		}},
	}, "127.0.0.1:1234")
	if !ok {
		t.Fatalf("createIndexes failed")
	}
	if rec, ok := sink.find("index.created"); !ok {
		t.Fatalf("expected index.created log")
	} else if rec.Attributes["index"] != "email_unique" || rec.Attributes["unique"] != true {
		t.Fatalf("unexpected index.created attrs: %+v", rec.Attributes)
	}

	// Hot-path insert + find on existing collection must not emit logs.
	sink.reset()
	if _, ok := svc.ExecuteCommand("appdb", Doc{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: []any{Doc{{Key: "email", Value: "a@example.com"}}}},
	}, "127.0.0.1:1234"); !ok {
		t.Fatalf("insert failed")
	}
	if _, ok := svc.ExecuteCommand("appdb", Doc{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: Doc{{Key: "email", Value: "a@example.com"}}},
	}, "127.0.0.1:1234"); !ok {
		t.Fatalf("find failed")
	}
	if n := len(sink.snapshot()); n != 0 {
		t.Fatalf("expected 0 logs for hot-path insert+find, got %d", n)
	}

	// duplicate_key
	svc.ExecuteCommand("appdb", Doc{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: []any{Doc{{Key: "email", Value: "a@example.com"}}}},
	}, "127.0.0.1:1234")
	if rec, ok := sink.find("duplicate_key"); !ok {
		t.Fatalf("expected duplicate_key log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["db"] != "appdb" ||
		rec.Attributes["collection"] != "users" || rec.Attributes["command"] != "insert" || rec.Attributes["code"] != 11000 {
		t.Fatalf("unexpected duplicate_key record: %+v", rec)
	}

	// command.error
	sink.reset()
	if _, ok := svc.ExecuteCommand("appdb", Doc{{Key: "noSuchCmd", Value: int32(1)}}, "127.0.0.1:1234"); ok {
		t.Fatalf("expected error for unknown command")
	}
	if rec, ok := sink.find("command.error"); !ok {
		t.Fatalf("expected command.error log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["command"] != "noSuchCmd" || rec.Attributes["code"] != 59 {
		t.Fatalf("unexpected command.error record: %+v", rec)
	}

	// ttl.expired
	sink.reset()
	ttlSec := int64(1)
	if _, _, _, err := svc.store.CreateIndex("appdb", "sessions", IndexDef{
		Name:               "created_ttl",
		Key:                Doc{{Key: "createdAt", Value: int32(1)}},
		ExpireAfterSeconds: &ttlSec,
	}); err != nil {
		t.Fatalf("create TTL index: %v", err)
	}
	if _, err := svc.store.InsertOne("appdb", "sessions", Doc{
		{Key: "createdAt", Value: time.Now().UTC().Add(-time.Minute)},
	}); err != nil {
		t.Fatalf("insert expired session: %v", err)
	}
	sink.reset()
	if n := svc.store.ReapExpired(time.Now().UTC()); n != 1 {
		t.Fatalf("expected 1 expired doc, got %d", n)
	}
	if rec, ok := sink.find("ttl.expired"); !ok {
		t.Fatalf("expected ttl.expired log")
	} else if rec.Attributes["db"] != "appdb" || rec.Attributes["collection"] != "sessions" || rec.Attributes["deleted"].(int64) != 1 {
		t.Fatalf("unexpected ttl.expired attrs: %+v", rec.Attributes)
	}

	// wal.compacted
	sink.reset()
	if err := svc.store.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if rec, ok := sink.find("wal.compacted"); !ok {
		t.Fatalf("expected wal.compacted log")
	} else if rec.Attributes["docs"].(int64) != 1 || rec.Attributes["bytes"].(int64) <= 0 {
		t.Fatalf("unexpected wal.compacted attrs: %+v", rec.Attributes)
	}

	// index.dropped, collection.dropped, database.dropped
	sink.reset()
	if _, err := svc.store.DropIndex("appdb", "users", "email_unique"); err != nil {
		t.Fatalf("DropIndex: %v", err)
	}
	if rec, ok := sink.find("index.dropped"); !ok {
		t.Fatalf("expected index.dropped log")
	} else if rec.Attributes["index"] != "email_unique" || rec.Attributes["unique"] != true {
		t.Fatalf("unexpected index.dropped attrs: %+v", rec.Attributes)
	}

	if _, err := svc.store.DropCollection("appdb", "sessions"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if rec, ok := sink.find("collection.dropped"); !ok {
		t.Fatalf("expected collection.dropped log")
	} else if rec.Attributes["db"] != "appdb" || rec.Attributes["collection"] != "sessions" {
		t.Fatalf("unexpected collection.dropped attrs: %+v", rec.Attributes)
	}

	if err := svc.store.DropDatabase("tempdb"); err != nil {
		t.Fatalf("DropDatabase: %v", err)
	}
	if rec, ok := sink.find("database.dropped"); !ok {
		t.Fatalf("expected database.dropped log")
	} else if rec.Attributes["db"] != "tempdb" {
		t.Fatalf("unexpected database.dropped attrs: %+v", rec.Attributes)
	}

	// Restart on same DataDir -> wal.replayed
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop mongo: %v", err)
	}
	sink.reset()

	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Logger:  logger,
	}); err != nil {
		t.Fatalf("restart mongo: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	if rec, ok := sink.find("wal.replayed"); !ok {
		t.Fatalf("expected wal.replayed log on restart")
	} else if rec.Attributes["midbox.service"] != "mongo" || rec.SeverityText != "INFO" || rec.Attributes["docs"].(int64) != 1 {
		t.Fatalf("unexpected wal.replayed record: %+v", rec)
	}
}
