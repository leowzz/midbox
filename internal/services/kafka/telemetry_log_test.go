package kafka

import (
	"context"
	"encoding/binary"
	"hash/crc32"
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

func TestKafkaOperationalLogs(t *testing.T) {
	hub := core.NewTelemetryHub(nil)
	defer hub.Close()
	sink := &mockLogSink{}
	hub.Attach("test", sink)
	logger := core.NewServiceLogger(hub, "proj-1", "kafka", "test")

	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
		Logger:  logger,
		Options: map[string]any{
			"num_partitions":     2,
			"auto_create_topics": true,
			"fsync":              "none",
		},
	}); err != nil {
		t.Fatalf("start kafka: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	// topic.created (manual)
	if _, code, err := svc.logs.CreateTopic("orders", 2); err != nil || code != ErrNone {
		t.Fatalf("CreateTopic orders: code=%d err=%v", code, err)
	}
	if rec, ok := sink.find("topic.created"); !ok {
		t.Fatalf("expected topic.created log")
	} else {
		if rec.Attributes["midbox.service"] != "kafka" || rec.Attributes["topic"] != "orders" ||
			rec.Attributes["partitions"] != 2 || rec.Attributes["auto_created"] != false {
			t.Fatalf("unexpected topic.created attrs: %+v", rec.Attributes)
		}
	}

	// Hot-path Append on existing topic must not emit logs.
	sink.reset()
	if _, _, code, err := svc.logs.Append("orders", 0, []Record{{Key: []byte("k"), Value: []byte("v")}}); err != nil || code != ErrNone {
		t.Fatalf("Append orders: code=%d err=%v", code, err)
	}
	if n := len(sink.snapshot()); n != 0 {
		t.Fatalf("expected 0 logs for hot-path Append, got %d", n)
	}

	// topic.created (auto-created)
	if _, code := svc.logs.GetOrAutoCreateTopic("auto-events", true); code != ErrNone {
		t.Fatalf("GetOrAutoCreateTopic: code=%d", code)
	}
	if rec, ok := sink.find("topic.created"); !ok {
		t.Fatalf("expected auto topic.created log")
	} else if rec.Attributes["topic"] != "auto-events" || rec.Attributes["auto_created"] != true {
		t.Fatalf("unexpected auto topic.created attrs: %+v", rec.Attributes)
	}

	// retention.evicted (per-topic segment roll + time retention)
	sink.reset()
	oldTs := time.Now().Add(-10 * time.Minute).UnixMilli()
	if _, code, err := svc.logs.CreateTopicWithConfigs("ret-topic", 1, map[string]string{
		"segment.bytes": "64",
		"retention.ms":  "1000",
	}); err != nil || code != ErrNone {
		t.Fatalf("CreateTopicWithConfigs: code=%d err=%v", code, err)
	}
	payload := make([]byte, 96)
	for i := 0; i < 3; i++ {
		if _, _, code, err := svc.logs.Append("ret-topic", 0, []Record{{Timestamp: oldTs, Value: payload}}); err != nil || code != ErrNone {
			t.Fatalf("Append ret-topic %d: code=%d err=%v", i, code, err)
		}
	}
	svc.logs.EnforceTimeRetention(time.Now())
	if rec, ok := sink.find("retention.evicted"); !ok {
		t.Fatalf("expected retention.evicted log")
	} else {
		if rec.Attributes["topic"] != "ret-topic" || rec.Attributes["partition"] != 0 ||
			rec.Attributes["segments_deleted"].(int) <= 0 || rec.Attributes["bytes_freed"].(int64) <= 0 {
			t.Fatalf("unexpected retention.evicted attrs: %+v", rec.Attributes)
		}
	}

	// group.rebalance + group.member_expired
	sink.reset()
	jres := svc.groups.JoinGroup("cg-1", "", nil, "cli-1", "127.0.0.1", "consumer", 10000, []JoinProtocol{{Name: "range"}})
	if jres.ErrorCode != ErrNone {
		t.Fatalf("JoinGroup code=%d", jres.ErrorCode)
	}
	if rec, ok := sink.find("group.rebalance"); !ok {
		t.Fatalf("expected group.rebalance log")
	} else if rec.Attributes["group_id"] != "cg-1" || rec.Attributes["generation"] != 1 || rec.Attributes["members"] != 1 {
		t.Fatalf("unexpected group.rebalance attrs: %+v", rec.Attributes)
	}

	svc.groups.mu.Lock()
	svc.groups.groups["cg-1"].Members[jres.MemberID].LastHeartbeat = time.Now().Add(-time.Minute)
	svc.groups.mu.Unlock()
	svc.groups.ReapExpired()
	if rec, ok := sink.find("group.member_expired"); !ok {
		t.Fatalf("expected group.member_expired log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["group_id"] != "cg-1" || rec.Attributes["member_id"] != jres.MemberID {
		t.Fatalf("unexpected group.member_expired record: %+v", rec)
	}

	// protocol.error (unsupported API key)
	sink.reset()
	badReq := newWireWriter(32)
	badReq.writeInt16(999) // unsupported apiKey
	badReq.writeInt16(0)   // apiVersion
	badReq.writeInt32(1)   // correlationID
	badReq.writeNullableString(strPtr("test-cli"))
	if _, _, err := svc.dispatchRequest(badReq.bytes(), "127.0.0.1"); err == nil {
		t.Fatalf("expected error for unsupported api key")
	}
	if rec, ok := sink.find("protocol.error"); !ok {
		t.Fatalf("expected protocol.error log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["api_key"] != 999 {
		t.Fatalf("unexpected protocol.error record: %+v", rec)
	}

	// compression.unsupported via Produce request with codec=5
	sink.reset()
	badBatch := encodeRecordBatchV2([]Record{{Offset: 0, Timestamp: time.Now().UnixMilli(), Value: []byte("hi")}})
	binary.BigEndian.PutUint16(badBatch[21:23], 5) // unsupported codec 5
	crc := crc32.Checksum(badBatch[21:], crc32cTable)
	binary.BigEndian.PutUint32(badBatch[17:21], crc)

	prodReq := newWireWriter(128)
	prodReq.writeInt16(APIProduce)
	prodReq.writeInt16(3) // Produce v3
	prodReq.writeInt32(2)
	prodReq.writeNullableString(strPtr("test-cli"))
	prodReq.writeNullableString(nil) // transactional_id
	prodReq.writeInt16(1)            // acks
	prodReq.writeInt32(1000)         // timeout_ms
	prodReq.writeInt32(1)            // 1 topic
	prodReq.writeString("orders")
	prodReq.writeInt32(1) // 1 partition
	prodReq.writeInt32(0) // partition 0
	prodReq.writeBytes(badBatch)
	if _, _, err := svc.dispatchRequest(prodReq.bytes(), "127.0.0.1"); err != nil {
		t.Fatalf("Produce dispatch unexpected wire err: %v", err)
	}
	if rec, ok := sink.find("compression.unsupported"); !ok {
		t.Fatalf("expected compression.unsupported log")
	} else if rec.SeverityText != "WARN" || rec.Attributes["codec"] != 5 || rec.Attributes["topic"] != "orders" {
		t.Fatalf("unexpected compression.unsupported record: %+v", rec)
	}

	// topic.deleted
	sink.reset()
	if code := svc.logs.DeleteTopic("orders"); code != ErrNone {
		t.Fatalf("DeleteTopic orders code=%d", code)
	}
	if rec, ok := sink.find("topic.deleted"); !ok {
		t.Fatalf("expected topic.deleted log")
	} else if rec.Attributes["topic"] != "orders" {
		t.Fatalf("unexpected topic.deleted attrs: %+v", rec.Attributes)
	}
}
