package otlp

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

func measureLiveHeap(fn func()) (deltaBytes int64, keep func()) {
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	fn()

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > before.HeapAlloc {
		deltaBytes = int64(after.HeapAlloc - before.HeapAlloc)
	}
	return deltaBytes, func() {}
}

func TestCompactStoreHighVolumeMemoryProfile(t *testing.T) {
	const count = 100_000
	baseTs := time.Now().UnixNano()
	resAttrs := map[string]any{
		"service.name":    "order-service",
		"service.version": "1.2.3",
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}

	// 1. 100k Spans (5 spans/trace = 20k traces, with realistic HTTP/DB attributes).
	var spanStore *Store
	spanDelta, _ := measureLiveHeap(func() {
		var err error
		spanStore, err = OpenStoreWithRetention("", false, count, 100, 100, DefaultRetention)
		if err != nil {
			t.Fatalf("open span store: %v", err)
		}
		batch := make([]SpanRecord, 0, 500)
		for i := 0; i < count; i++ {
			traceIdx := i/5 + 1
			spanIdx := i%5 + 1
			parentID := ""
			if spanIdx > 1 {
				parentID = fmt.Sprintf("%016x", (traceIdx-1)*5+1)
			}
			ts := baseTs + int64(i)*int64(time.Millisecond)
			batch = append(batch, SpanRecord{
				TraceID:           fmt.Sprintf("%032x", traceIdx),
				SpanID:            fmt.Sprintf("%016x", i+1),
				ParentSpanID:      parentID,
				Name:              fmt.Sprintf("HTTP GET /api/v1/orders/%d", i%20),
				Kind:              "SERVER",
				Service:           "order-service",
				ScopeName:         "otelhttp",
				StartTimeUnixNano: ts,
				EndTimeUnixNano:   ts + int64(12*time.Millisecond),
				StatusCode:        "OK",
				Attributes: map[string]any{
					"http.method":      "GET",
					"http.status_code": 200,
					"http.route":       "/api/v1/orders/:id",
					"db.system":        "postgresql",
				},
				ResourceAttributes: resAttrs,
			})
			if len(batch) == 500 {
				spanStore.AppendSpans(batch)
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			spanStore.AppendSpans(batch)
		}
	})
	spCnt, trCnt, _, _ := spanStore.Counts()
	if spCnt != count || trCnt != count/5 {
		t.Fatalf("unexpected span/trace counts: spans=%d traces=%d", spCnt, trCnt)
	}
	bytesPerSpan := float64(spanDelta) / float64(count)
	t.Logf("100k spans (20k traces, w/ attrs): live heap = %.2f MiB (%.1f B/span)",
		float64(spanDelta)/(1024*1024), bytesPerSpan)
	runtime.KeepAlive(spanStore)
	_ = spanStore.Close()
	spanStore = nil

	// 2. 100k Metrics (75 series: 3 process + 12 services * 6 metrics).
	var metricStore *Store
	metricDelta, _ := measureLiveHeap(func() {
		var err error
		metricStore, err = OpenStoreWithRetention("", false, 100, count, 100, DefaultRetention)
		if err != nil {
			t.Fatalf("open metric store: %v", err)
		}
		svcs := []string{"redis", "postgres", "kafka", "es", "mongo", "s3", "mqtt", "smtp", "webhook", "rabbitmq", "nats", "otlp"}
		tick := 0
		for total := 0; total < count; {
			recs := buildSelfMonitorMetricBatch(svcs, resAttrs, baseTs+int64(tick)*int64(20*time.Second), tick)
			if total+len(recs) > count {
				recs = recs[:count-total]
			}
			metricStore.AppendMetrics(recs)
			total += len(recs)
			tick++
		}
	})
	_, _, meCnt, _ := metricStore.Counts()
	if meCnt != count {
		t.Fatalf("unexpected metrics count: %d", meCnt)
	}
	bytesPerMetric := float64(metricDelta) / float64(count)
	t.Logf("100k metrics (75 series): live heap = %.2f MiB (%.1f B/point)",
		float64(metricDelta)/(1024*1024), bytesPerMetric)
	runtime.KeepAlive(metricStore)
	_ = metricStore.Close()
	metricStore = nil

	// 3. 100k Logs (realistic ~70-byte message + attributes).
	var logStore *Store
	logDelta, _ := measureLiveHeap(func() {
		var err error
		logStore, err = OpenStoreWithRetention("", false, 100, 100, count, DefaultRetention)
		if err != nil {
			t.Fatalf("open log store: %v", err)
		}
		batch := make([]LogRecord, 0, 500)
		for i := 0; i < count; i++ {
			batch = append(batch, LogRecord{
				TimeUnixNano:   baseTs + int64(i)*int64(time.Millisecond),
				SeverityNumber: 9,
				SeverityText:   "INFO",
				Body:           fmt.Sprintf("processed order checkout request id=%08d latency=12.4ms status=ok", i),
				Service:        "order-service",
				ScopeName:      "checkout",
				Attributes: map[string]any{
					"component": "checkout",
					"order.id":  i,
				},
				ResourceAttributes: resAttrs,
			})
			if len(batch) == 500 {
				logStore.AppendLogs(batch)
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			logStore.AppendLogs(batch)
		}
	})
	_, _, _, loCnt := logStore.Counts()
	if loCnt != count {
		t.Fatalf("unexpected logs count: %d", loCnt)
	}
	bytesPerLog := float64(logDelta) / float64(count)
	t.Logf("100k logs (w/ body+attrs): live heap = %.2f MiB (%.1f B/log)",
		float64(logDelta)/(1024*1024), bytesPerLog)
	runtime.KeepAlive(logStore)
	_ = logStore.Close()

	// Regression guardrails: compact encoding must keep memory dramatically below legacy map-per-record layout.
	if bytesPerSpan > 320 {
		t.Fatalf("span heap footprint regressed: %.1f B/span (want <= 320 B/span)", bytesPerSpan)
	}
	if bytesPerMetric > 45 {
		t.Fatalf("metric heap footprint regressed: %.1f B/point (want <= 45 B/point)", bytesPerMetric)
	}
	if bytesPerLog > 240 {
		t.Fatalf("log heap footprint regressed: %.1f B/log (want <= 240 B/log)", bytesPerLog)
	}
}

func TestCompactRecordsLosslessRoundtripAndOutOfOrderExpiry(t *testing.T) {
	st, err := OpenStoreWithRetention("", false, 500, 500, 500, 0)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now().UnixNano()
	oldTs := now - int64(2*time.Hour)

	// Custom / edge-case Span fields: non-hex TraceID, uppercase SpanID, custom Kind/Status/Duration, Events, StatusMessage.
	st.AppendSpans([]SpanRecord{
		{
			TraceID:            "custom-trace-XYZ",
			SpanID:             "SPAN-ROOT-01",
			Name:               "root.op",
			Kind:               "CUSTOM_KIND",
			Service:            "svc-a",
			ScopeName:          "scope-a",
			StartTimeUnixNano:  now,
			EndTimeUnixNano:    now + 5_000_000,
			DurationMs:         42.5,
			StatusCode:         "WARN_CUSTOM",
			StatusMessage:      "something custom",
			Attributes:         map[string]any{"k": "v", "num": float64(7)},
			ResourceAttributes: map[string]any{"service.name": "svc-a"},
			Events:             []SpanEvent{{TimeUnixNano: now + 1000, Name: "evt1", Attributes: map[string]any{"e": true}}},
		},
		{
			TraceID:            "000000000000000000000000000000aa",
			SpanID:             "0000000000000001",
			Name:               "old.out-of-order.span",
			Kind:               "SERVER",
			Service:            "svc-old",
			StartTimeUnixNano:  oldTs,
			EndTimeUnixNano:    oldTs + 1000,
			StatusCode:         "ERROR",
			ResourceAttributes: map[string]any{"service.name": "svc-old"},
		},
		{
			TraceID:            "000000000000000000000000000000aa",
			SpanID:             "0000000000000002",
			ParentSpanID:       "0000000000000001",
			Name:               "new.child.span",
			Kind:               "CLIENT",
			Service:            "svc-new",
			StartTimeUnixNano:  now + 10_000_000,
			EndTimeUnixNano:    now + 20_000_000,
			StatusCode:         "OK",
			ResourceAttributes: map[string]any{"service.name": "svc-new"},
		},
	})

	// Out-of-order metrics including histogram + gauge.
	st.AppendMetrics([]MetricRecord{
		{Name: "m.hist", Type: "histogram", Service: "svc-a", TimeUnixNano: now, Value: 10, Count: 2, Sum: 20, BucketCounts: []uint64{1, 1}, ExplicitBounds: []float64{15}},
		{Name: "m.hist", Type: "histogram", Service: "svc-a", TimeUnixNano: oldTs, Value: 5, Count: 1, Sum: 5, BucketCounts: []uint64{1, 0}, ExplicitBounds: []float64{15}},
		{Name: "m.hist", Type: "histogram", Service: "svc-a", TimeUnixNano: now + 1000, Value: 30, Count: 3, Sum: 90, BucketCounts: []uint64{0, 3}, ExplicitBounds: []float64{15}},
	})

	// Custom / edge-case Log fields: ObservedTimeUnixNano, custom SeverityText, large SeverityNumber, TraceID/SpanID.
	st.AppendLogs([]LogRecord{
		{
			TimeUnixNano:         now,
			ObservedTimeUnixNano: now + 500,
			SeverityNumber:       300,
			SeverityText:         "NOTICE",
			Body:                 "custom log entry",
			Service:              "svc-a",
			ScopeName:            "scope-log",
			TraceID:              "000000000000000000000000000000aa",
			SpanID:               "0000000000000002",
			Attributes:           map[string]any{"midbox.service": "redis", "subsystem": "aof"},
			ResourceAttributes:   map[string]any{"service.name": "svc-a"},
		},
		{
			TimeUnixNano:   oldTs,
			SeverityNumber: 17,
			SeverityText:   "ERROR",
			Body:           "expired out-of-order log",
			Service:        "svc-old",
			Attributes:     map[string]any{"component": "old-comp"},
		},
	})

	// Verify edge-case Span roundtrip before expiry.
	td, ok := st.GetTrace("custom-trace-XYZ")
	if !ok || len(td.Spans) != 1 {
		t.Fatalf("expected custom trace, ok=%v detail=%+v", ok, td)
	}
	sp := td.Spans[0].SpanRecord
	if sp.SpanID != "SPAN-ROOT-01" || sp.Kind != "CUSTOM_KIND" || sp.StatusCode != "WARN_CUSTOM" ||
		sp.StatusMessage != "something custom" || sp.DurationMs != 42.5 ||
		len(sp.Events) != 1 || sp.Events[0].Name != "evt1" || sp.Attributes["k"] != "v" {
		t.Fatalf("custom span mismatch: %+v", sp)
	}

	// Verify secondary component match ("subsystem": "aof") and custom Log roundtrip.
	lr := st.QueryLogs("", "aof", "NOTICE", "000000000000000000000000000000aa", "", 10, 0)
	if lr.Total != 1 || len(lr.Logs) != 1 {
		t.Fatalf("expected 1 log matching secondary subsystem component, got %+v", lr)
	}
	lg := lr.Logs[0]
	if lg.ObservedTimeUnixNano != now+500 || lg.SeverityNumber != 300 || lg.SeverityText != "NOTICE" || lg.SpanID != "0000000000000002" {
		t.Fatalf("custom log mismatch: %+v", lg)
	}

	// Expire oldTs records (out-of-order middle elements) and verify indexes + histograms stay consistent.
	expSp, expMe, expLo := st.ExpireBefore(now - int64(time.Minute))
	if expSp != 1 || expMe != 1 || expLo != 1 {
		t.Fatalf("expected (1,1,1) out-of-order expired, got (%d,%d,%d)", expSp, expMe, expLo)
	}
	if td2, ok := st.GetTrace("000000000000000000000000000000aa"); !ok || len(td2.Spans) != 1 || td2.Spans[0].SpanID != "0000000000000002" {
		t.Fatalf("trace index inconsistent after OOO expiry: ok=%v detail=%+v", ok, td2)
	}
	mh := st.QueryMetrics("m.hist", "svc-a", "", 10, 0)
	if len(mh.Points) != 2 || mh.Points[0].Count != 2 || mh.Points[1].Count != 3 || mh.Points[1].Sum != 90 {
		t.Fatalf("histogram points inconsistent after OOO expiry: %+v", mh.Points)
	}

	// Expire everything remaining and verify all interning pools drain to zero.
	st.ExpireBefore(now + int64(time.Hour))
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.spans.Len() != 0 || len(st.spansByTrace) != 0 || len(st.customTraces) != 0 ||
		st.metrics.Len() != 0 || len(st.seriesByID) != 0 || st.logs.Len() != 0 ||
		st.resources.len() != 0 || len(st.scopes.byKey) != 0 || st.spanNames.len() != 0 || st.logComponents.len() != 0 {
		t.Fatalf("pools did not drain to zero: spans=%d traces=%d+%d metrics=%d series=%d logs=%d res=%d scopes=%d names=%d comps=%d",
			st.spans.Len(), len(st.spansByTrace), len(st.customTraces), st.metrics.Len(), len(st.seriesByID),
			st.logs.Len(), st.resources.len(), len(st.scopes.byKey), st.spanNames.len(), st.logComponents.len())
	}
}
