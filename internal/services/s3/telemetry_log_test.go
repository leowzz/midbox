package s3

import (
	"bytes"
	"context"
	"encoding/xml"
	"net/http"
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
		Logger:  core.NewServiceLogger(hub, "demo", "s3", "0.1.0"),
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(func() { _ = svc.Stop(context.Background()) })

	baseURL := "http://" + svc.endpointHost()
	client := &http.Client{Timeout: 5 * time.Second}

	// 1) bucket.created
	resp, _ := doReq(t, client, http.MethodPut, baseURL+"/assets", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create bucket: got %d", resp.StatusCode)
	}
	rec, ok := sink.findEvent("bucket.created")
	if !ok {
		t.Fatalf("expected bucket.created log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "s3" || rec.Attributes["bucket"] != "assets" || rec.SeverityText != "INFO" {
		t.Fatalf("unexpected bucket.created log: %+v", rec)
	}

	// Hot-path PutObject / GetObject must NOT emit operational logs.
	beforeHot := len(sink.snapshot())
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/assets/hello.txt", strings.NewReader("hello"), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put object: got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, client, http.MethodGet, baseURL+"/assets/hello.txt", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get object: got %d", resp.StatusCode)
	}
	if got := len(sink.snapshot()); got != beforeHot {
		t.Fatalf("expected hot-path PutObject/GetObject not to emit logs, before=%d after=%d", beforeHot, got)
	}

	// 2) multipart.completed
	resp, data := doReq(t, client, http.MethodPost, baseURL+"/assets/bundle.bin?uploads", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("init multipart: got %d %s", resp.StatusCode, data)
	}
	var initRes xmlInitiateMultipartUploadResult
	if err := xml.Unmarshal(data, &initRes); err != nil {
		t.Fatalf("unmarshal init multipart: %v", err)
	}
	r1, _ := doReq(t, client, http.MethodPut, baseURL+"/assets/bundle.bin?partNumber=1&uploadId="+initRes.UploadID, strings.NewReader("part-one-"), nil)
	r2, _ := doReq(t, client, http.MethodPut, baseURL+"/assets/bundle.bin?partNumber=2&uploadId="+initRes.UploadID, strings.NewReader("part-two"), nil)
	compXML := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + r1.Header.Get("ETag") + `</ETag></Part><Part><PartNumber>2</PartNumber><ETag>` + r2.Header.Get("ETag") + `</ETag></Part></CompleteMultipartUpload>`
	resp, data = doReq(t, client, http.MethodPost, baseURL+"/assets/bundle.bin?uploadId="+initRes.UploadID, bytes.NewBufferString(compXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("complete multipart: got %d %s", resp.StatusCode, data)
	}
	rec, ok = sink.findEvent("multipart.completed")
	if !ok {
		t.Fatalf("expected multipart.completed log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "s3" || rec.Attributes["bucket"] != "assets" || rec.Attributes["key"] != "bundle.bin" ||
		rec.Attributes["parts"] != 2 || rec.Attributes["size_bytes"] != int64(len("part-one-part-two")) {
		t.Fatalf("unexpected multipart.completed log: %+v", rec)
	}

	// 3) multipart.aborted
	resp, data = doReq(t, client, http.MethodPost, baseURL+"/assets/aborted.bin?uploads", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("init abort multipart: got %d %s", resp.StatusCode, data)
	}
	var abortInit xmlInitiateMultipartUploadResult
	if err := xml.Unmarshal(data, &abortInit); err != nil {
		t.Fatalf("unmarshal abort init: %v", err)
	}
	resp, _ = doReq(t, client, http.MethodDelete, baseURL+"/assets/aborted.bin?uploadId="+abortInit.UploadID, nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("abort multipart: got %d", resp.StatusCode)
	}
	rec, ok = sink.findEvent("multipart.aborted")
	if !ok {
		t.Fatalf("expected multipart.aborted log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "s3" || rec.Attributes["bucket"] != "assets" ||
		rec.Attributes["key"] != "aborted.bin" || rec.Attributes["upload_id"] != abortInit.UploadID {
		t.Fatalf("unexpected multipart.aborted log: %+v", rec)
	}

	// 4) meta.compacted
	svc.runMu.RLock()
	bs := svc.rt.store.buckets["assets"]
	bs.mu.Lock()
	svc.rt.store.compactJournalLocked(bs)
	bs.mu.Unlock()
	svc.runMu.RUnlock()

	rec, ok = sink.findEvent("meta.compacted")
	if !ok {
		t.Fatalf("expected meta.compacted log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "s3" || rec.Attributes["bucket"] != "assets" ||
		rec.Attributes["entries"].(int) < 2 || rec.Attributes["bytes"].(int64) <= 0 {
		t.Fatalf("unexpected meta.compacted log: %+v", rec)
	}

	// 5) bucket.deleted (force=true via Inspect)
	if _, err := svc.Inspect(context.Background(), "delete_bucket", map[string]any{
		"bucket": "assets",
		"force":  true,
	}); err != nil {
		t.Fatalf("Inspect delete_bucket: %v", err)
	}
	rec, ok = sink.findEvent("bucket.deleted")
	if !ok {
		t.Fatalf("expected bucket.deleted log, got %+v", sink.snapshot())
	}
	if rec.Attributes["midbox.service"] != "s3" || rec.Attributes["bucket"] != "assets" || rec.Attributes["force"] != true {
		t.Fatalf("unexpected bucket.deleted log: %+v", rec)
	}
}
