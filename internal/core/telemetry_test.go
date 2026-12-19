package core

import (
	"context"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
)

type stubMetricsService struct {
	mu      sync.RWMutex
	svcType string
	metrics ServiceMetrics
}

func (s *stubMetricsService) Meta() ServiceMeta {
	return ServiceMeta{Type: s.svcType}
}

func (s *stubMetricsService) Start(context.Context, StartOptions) error { return nil }
func (s *stubMetricsService) Stop(context.Context) error                { return nil }

func (s *stubMetricsService) Metrics() ServiceMetrics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metrics
}

func (s *stubMetricsService) setMetrics(m ServiceMetrics) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metrics = m
}

func findServiceMetric(t *testing.T, metrics []TelemetryMetric, name, project, service string) (float64, bool) {
	t.Helper()
	for _, m := range metrics {
		if m.Name != name {
			continue
		}
		if m.Attributes["midbox.project"] == project && m.Attributes["midbox.service"] == service {
			return m.Value, true
		}
	}
	return 0, false
}

func TestCollectSelfMonitorMetricsIntervalOpsRate(t *testing.T) {
	redisSvc := &stubMetricsService{
		svcType: "redis",
		metrics: ServiceMetrics{
			TotalOps:  10,
			OpsPerSec: 2.5,
		},
	}
	kafkaSvc := &stubMetricsService{
		svcType: "kafka",
		metrics: ServiceMetrics{
			TotalOps:  500,
			OpsPerSec: 12,
		},
	}

	sup := &Supervisor{
		version: "test",
		instances: map[instanceKey]*managedInstance{
			{project: "default", service: "redis"}: {
				service: redisSvc,
				state:   StateRunning,
			},
			{project: "default", service: "kafka"}: {
				service: kafkaSvc,
				state:   StateRunning,
			},
		},
	}

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// 1. First scrape has no prior sample, so it falls back to instantaneous OpsPerSec.
	m0 := sup.collectSelfMonitorMetricsAt(t0)
	if got, ok := findServiceMetric(t, m0, "midbox.service.ops_per_sec", "default", "redis"); !ok || got != 2.5 {
		t.Fatalf("first scrape redis ops_per_sec = (%v, %v), want (2.5, true)", got, ok)
	}
	if got, ok := findServiceMetric(t, m0, "midbox.service.ops_per_sec", "default", "kafka"); !ok || got != 12 {
		t.Fatalf("first scrape kafka ops_per_sec = (%v, %v), want (12, true)", got, ok)
	}

	// 2. Short high-throughput burst on redis finishes between scrapes (instantaneous OpsPerSec back to 0),
	//    while kafka restarts between scrapes and resets TotalOps from 500 -> 100.
	redisSvc.setMetrics(ServiceMetrics{
		TotalOps:  200010,
		OpsPerSec: 0,
	})
	kafkaSvc.setMetrics(ServiceMetrics{
		TotalOps:  100,
		OpsPerSec: 0,
	})

	t1 := t0.Add(5 * time.Second)
	m1 := sup.collectSelfMonitorMetricsAt(t1)

	// delta = 200010 - 10 = 200000 over 5s => 40000 ops/s.
	if got, ok := findServiceMetric(t, m1, "midbox.service.ops_per_sec", "default", "redis"); !ok || got != 40000 {
		t.Fatalf("burst scrape redis ops_per_sec = (%v, %v), want (40000, true)", got, ok)
	}
	// Counter reset (500 -> 100): delta = 100 over 5s => 20 ops/s.
	if got, ok := findServiceMetric(t, m1, "midbox.service.ops_per_sec", "default", "kafka"); !ok || got != 20 {
		t.Fatalf("reset scrape kafka ops_per_sec = (%v, %v), want (20, true)", got, ok)
	}

	// 3. Fractional rate rounds to 2 decimal places (10 ops over 3s => 3.33).
	redisSvc.setMetrics(ServiceMetrics{
		TotalOps:  200020,
		OpsPerSec: 0,
	})
	// Stop kafka so its cached sample must be pruned.
	sup.mu.Lock()
	sup.instances[instanceKey{project: "default", service: "kafka"}].state = StateStopped
	sup.mu.Unlock()

	t2 := t1.Add(3 * time.Second)
	m2 := sup.collectSelfMonitorMetricsAt(t2)

	if got, ok := findServiceMetric(t, m2, "midbox.service.ops_per_sec", "default", "redis"); !ok || got != 3.33 {
		t.Fatalf("fractional scrape redis ops_per_sec = (%v, %v), want (3.33, true)", got, ok)
	}
	if _, ok := findServiceMetric(t, m2, "midbox.service.ops_per_sec", "default", "kafka"); ok {
		t.Fatalf("stopped kafka should not emit ops_per_sec")
	}

	sup.opsSampleMu.Lock()
	_, kafkaPresent := sup.opsSamples[instanceKey{project: "default", service: "kafka"}]
	sampleCount := len(sup.opsSamples)
	sup.opsSampleMu.Unlock()
	if kafkaPresent || sampleCount != 1 {
		t.Fatalf("expected stopped kafka sample pruned (kafkaPresent=%v, len=%d)", kafkaPresent, sampleCount)
	}
}

type recordingTelemetrySink struct {
	mu       sync.Mutex
	enabled  bool
	interval time.Duration
	logs     []TelemetryLog
}

func (s *recordingTelemetrySink) IngestInternalSpans([]TelemetrySpan)     {}
func (s *recordingTelemetrySink) IngestInternalMetrics([]TelemetryMetric) {}
func (s *recordingTelemetrySink) IngestInternalLogs(logs []TelemetryLog) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = append(s.logs, logs...)
}
func (s *recordingTelemetrySink) SelfMonitorConfig() (bool, time.Duration) {
	return s.enabled, s.interval
}
func (s *recordingTelemetrySink) snapshotLogs() []TelemetryLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]TelemetryLog, len(s.logs))
	copy(out, s.logs)
	return out
}

type stubSinkService struct {
	recordingTelemetrySink
}

func (s *stubSinkService) Meta() ServiceMeta {
	return ServiceMeta{
		Type:        "otlp-stub",
		DefaultHost: "127.0.0.1",
		DefaultPort: 43180,
	}
}
func (s *stubSinkService) Start(context.Context, StartOptions) error { return nil }
func (s *stubSinkService) Stop(context.Context) error                { return nil }
func (s *stubSinkService) Metrics() ServiceMetrics                   { return ServiceMetrics{} }

type stubLoggingService struct {
	mu     sync.Mutex
	logger *ServiceLogger
}

func (s *stubLoggingService) Meta() ServiceMeta {
	return ServiceMeta{
		Type:        "redis-stub",
		DefaultHost: "127.0.0.1",
		DefaultPort: 43181,
	}
}
func (s *stubLoggingService) Start(_ context.Context, opts StartOptions) error {
	s.mu.Lock()
	s.logger = opts.Logger
	s.mu.Unlock()
	return nil
}
func (s *stubLoggingService) Stop(context.Context) error { return nil }
func (s *stubLoggingService) Metrics() ServiceMetrics    { return ServiceMetrics{} }
func (s *stubLoggingService) capturedLogger() *ServiceLogger {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logger
}

func TestServiceLoggerNilAndInactiveFastPath(t *testing.T) {
	// 1. Nil receiver must be completely nil-safe.
	var nilLogger *ServiceLogger
	if nilLogger.Active() {
		t.Fatalf("nil ServiceLogger.Active() = true, want false")
	}
	nilLogger.Info("ev", "msg", map[string]any{"k": "v"})
	nilLogger.Warn("ev", "msg", nil)
	nilLogger.Error("ev", "msg", nil)
	nilLogger.WarnLimited("ev", "msg", nil)
	nilLogger.ErrorLimited("ev", "msg", nil)

	// 2. Nil hub must be completely safe.
	noHubLogger := NewServiceLogger(nil, "default", "redis", "dev")
	if noHubLogger.Active() {
		t.Fatalf("nil-hub ServiceLogger.Active() = true, want false")
	}
	noHubLogger.Info("ev", "msg", nil)
	noHubLogger.WarnLimited("ev", "msg", nil)

	// 3. Inactive hub (no attached sinks) must short-circuit without emitting or creating buckets.
	hub := NewTelemetryHub(nil)
	defer hub.Close()
	logger := NewServiceLogger(hub, "default", "redis", "dev")
	if logger.Active() {
		t.Fatalf("inactive-hub ServiceLogger.Active() = true, want false")
	}
	logger.Info("ev", "msg", map[string]any{"a": 1})
	logger.Warn("ev", "msg", nil)
	logger.Error("ev", "msg", nil)
	logger.WarnLimited("noisy", "msg", nil)
	logger.ErrorLimited("noisy_err", "msg", nil)

	logger.mu.Lock()
	bucketCount := len(logger.limiters)
	logger.mu.Unlock()
	if bucketCount != 0 {
		t.Fatalf("expected zero rate-limiter buckets when hub is inactive, got %d", bucketCount)
	}

	// 4. Detaching the sink disables emission again.
	sink := &recordingTelemetrySink{enabled: true, interval: time.Hour}
	hub.Attach("default/otlp", sink)
	if !logger.Active() {
		t.Fatalf("expected logger.Active() = true after Attach")
	}
	hub.Detach("default/otlp")
	if logger.Active() {
		t.Fatalf("expected logger.Active() = false after Detach")
	}
	logger.Error("after_detach", "should not emit", nil)
	if got := len(sink.snapshotLogs()); got != 0 {
		t.Fatalf("expected 0 logs after Detach, got %d", got)
	}
}

func TestServiceLoggerEnrichmentAndImmutability(t *testing.T) {
	hub := NewTelemetryHub(nil)
	defer hub.Close()
	sink := &recordingTelemetrySink{enabled: true, interval: time.Hour}
	hub.Attach("default/otlp", sink)

	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.UTC)
	logger := NewServiceLogger(hub, "payments", "postgres", "0.9.0")
	logger.nowFn = func() time.Time { return fixedNow }

	callerAttrs := map[string]any{
		"client.addr": "127.0.0.1:54321",
		"db.name":     "orders",
	}
	logger.Info("conn_open", "client connected", callerAttrs)
	logger.Warn("slow_query", "query exceeded threshold", nil)
	logger.Error("wal_write", "wal fsync failed", map[string]any{"midbox.project": "spoofed", "err": "disk full"})

	// Caller map must never be mutated.
	if len(callerAttrs) != 2 {
		t.Fatalf("callerAttrs was mutated: %v", callerAttrs)
	}
	if _, exists := callerAttrs["midbox.project"]; exists {
		t.Fatalf("callerAttrs unexpectedly contains midbox.project")
	}

	logs := sink.snapshotLogs()
	if len(logs) != 3 {
		t.Fatalf("got %d logs, want 3", len(logs))
	}

	want := []struct {
		sevNum  int
		sevText string
		event   string
		body    string
	}{
		{9, "INFO", "conn_open", "client connected"},
		{13, "WARN", "slow_query", "query exceeded threshold"},
		{17, "ERROR", "wal_write", "wal fsync failed"},
	}

	for i, w := range want {
		rec := logs[i]
		if rec.Service != "midbox" {
			t.Fatalf("log[%d].Service = %q, want %q", i, rec.Service, "midbox")
		}
		if rec.TimeUnixNano != fixedNow.UnixNano() || rec.ObservedTimeUnixNano != fixedNow.UnixNano() {
			t.Fatalf("log[%d] timestamps = (%d, %d), want %d", i, rec.TimeUnixNano, rec.ObservedTimeUnixNano, fixedNow.UnixNano())
		}
		if rec.SeverityNumber != w.sevNum || rec.SeverityText != w.sevText {
			t.Fatalf("log[%d] severity = (%d, %q), want (%d, %q)", i, rec.SeverityNumber, rec.SeverityText, w.sevNum, w.sevText)
		}
		if rec.Body != w.body {
			t.Fatalf("log[%d].Body = %q, want %q", i, rec.Body, w.body)
		}
		if rec.Attributes["midbox.project"] != "payments" {
			t.Fatalf("log[%d] midbox.project = %v, want %q", i, rec.Attributes["midbox.project"], "payments")
		}
		if rec.Attributes["midbox.service"] != "postgres" {
			t.Fatalf("log[%d] midbox.service = %v, want %q", i, rec.Attributes["midbox.service"], "postgres")
		}
		if rec.Attributes["midbox.event"] != w.event {
			t.Fatalf("log[%d] midbox.event = %v, want %q", i, rec.Attributes["midbox.event"], w.event)
		}
		if _, hasSup := rec.Attributes["midbox.suppressed_count"]; hasSup {
			t.Fatalf("log[%d] unexpectedly has midbox.suppressed_count", i)
		}
		if rec.ResourceAttributes["service.name"] != "midbox" {
			t.Fatalf("log[%d] resource service.name = %v, want %q", i, rec.ResourceAttributes["service.name"], "midbox")
		}
		if rec.ResourceAttributes["service.version"] != "0.9.0" {
			t.Fatalf("log[%d] resource service.version = %v, want %q", i, rec.ResourceAttributes["service.version"], "0.9.0")
		}
	}
	if logs[0].Attributes["client.addr"] != "127.0.0.1:54321" || logs[0].Attributes["db.name"] != "orders" {
		t.Fatalf("log[0] missing caller attrs: %v", logs[0].Attributes)
	}
	if logs[2].Attributes["err"] != "disk full" {
		t.Fatalf("log[2] missing err attr: %v", logs[2].Attributes)
	}
}

func TestServiceLoggerRateLimitingAndSuppressedCount(t *testing.T) {
	hub := NewTelemetryHub(nil)
	defer hub.Close()
	sink := &recordingTelemetrySink{enabled: true, interval: time.Hour}
	hub.Attach("default/otlp", sink)

	curTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	logger := NewServiceLogger(hub, "default", "redis", "1.0.0")
	logger.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	// Burst of 5 passes immediately without suppressed_count.
	for i := 0; i < serviceLogRateBurst; i++ {
		logger.WarnLimited("auth_failed", "bad password", map[string]any{"attempt": i})
	}
	// Next 3 are throttled.
	for i := 0; i < 3; i++ {
		logger.WarnLimited("auth_failed", "bad password", nil)
	}
	// Different event key has its own independent bucket.
	logger.ErrorLimited("proto_error", "invalid RESP frame", nil)

	logs := sink.snapshotLogs()
	if len(logs) != serviceLogRateBurst+1 {
		t.Fatalf("got %d logs after initial burst+throttle, want %d", len(logs), serviceLogRateBurst+1)
	}
	for i := 0; i < serviceLogRateBurst; i++ {
		if _, ok := logs[i].Attributes["midbox.suppressed_count"]; ok {
			t.Fatalf("burst log[%d] unexpectedly reported suppressed_count", i)
		}
	}
	if logs[serviceLogRateBurst].SeverityNumber != 17 || logs[serviceLogRateBurst].Attributes["midbox.event"] != "proto_error" {
		t.Fatalf("independent event log mismatch: %+v", logs[serviceLogRateBurst])
	}

	// Half a refill interval is not enough: still throttled (4th suppressed).
	advance(serviceLogRateRefill / 2)
	logger.WarnLimited("auth_failed", "still throttled", nil)
	if len(sink.snapshotLogs()) != serviceLogRateBurst+1 {
		t.Fatalf("expected log to remain throttled before refill interval elapsed")
	}

	// Complete the refill interval: next log passes and reports suppressed_count = 4.
	advance(serviceLogRateRefill - serviceLogRateRefill/2)
	logger.WarnLimited("auth_failed", "resumed after throttle", nil)

	logs = sink.snapshotLogs()
	if len(logs) != serviceLogRateBurst+2 {
		t.Fatalf("got %d logs after refill, want %d", len(logs), serviceLogRateBurst+2)
	}
	resumed := logs[len(logs)-1]
	if got := resumed.Attributes["midbox.suppressed_count"]; got != int64(4) {
		t.Fatalf("resumed midbox.suppressed_count = %v (%T), want int64(4)", got, got)
	}

	// Immediately calling again is throttled (1 suppressed), then full refill allows a full burst.
	logger.WarnLimited("auth_failed", "dropped again", nil)
	advance(serviceLogRateRefill * time.Duration(serviceLogRateBurst))
	logger.WarnLimited("auth_failed", "after full refill", nil)
	for i := 0; i < serviceLogRateBurst-1; i++ {
		logger.WarnLimited("auth_failed", "burst after full refill", nil)
	}
	logger.WarnLimited("auth_failed", "dropped after full refill burst", nil)

	logs = sink.snapshotLogs()
	wantTotal := serviceLogRateBurst + 2 + serviceLogRateBurst
	if len(logs) != wantTotal {
		t.Fatalf("got %d logs after full refill burst, want %d", len(logs), wantTotal)
	}
	afterFullRefill := logs[serviceLogRateBurst+2]
	if got := afterFullRefill.Attributes["midbox.suppressed_count"]; got != int64(1) {
		t.Fatalf("after full refill midbox.suppressed_count = %v, want int64(1)", got)
	}
	if _, hasSup := logs[len(logs)-1].Attributes["midbox.suppressed_count"]; hasSup {
		t.Fatalf("subsequent burst log should not carry midbox.suppressed_count")
	}
}

func TestServiceLoggerConcurrentRace(t *testing.T) {
	hub := NewTelemetryHub(nil)
	defer hub.Close()
	sink := &recordingTelemetrySink{enabled: true, interval: time.Hour}
	hub.Attach("default/otlp", sink)

	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	logger := NewServiceLogger(hub, "default", "kafka", "1.0.0")
	logger.nowFn = func() time.Time { return fixedNow }

	const goroutines = 12
	const perG = 20
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				if id%2 == 0 {
					logger.WarnLimited("hot_warn", "throttled warning", map[string]any{"g": id, "i": i})
				} else {
					logger.ErrorLimited("hot_error", "throttled error", map[string]any{"g": id, "i": i})
				}
			}
		}(g)
	}
	wg.Wait()

	// At fixed timestamp, each of the 2 keys can emit at most serviceLogRateBurst logs.
	logs := sink.snapshotLogs()
	if len(logs) != 2*serviceLogRateBurst {
		t.Fatalf("got %d concurrent limited logs, want %d", len(logs), 2*serviceLogRateBurst)
	}
}

func TestSupervisorStartServiceInjectsLogger(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	sinkSvc := &stubSinkService{
		recordingTelemetrySink: recordingTelemetrySink{
			enabled:  true,
			interval: time.Hour,
		},
	}
	workerSvc := &stubLoggingService{}

	reg := NewRegistry()
	reg.MustRegister(func() Service { return sinkSvc })
	reg.MustRegister(func() Service { return workerSvc })

	sup := NewSupervisor(cfgMgr, reg, nil, "1.2.3")
	defer sup.Shutdown(context.Background())

	ctx := context.Background()
	if err := sup.StartService(ctx, "default", "otlp-stub"); err != nil {
		t.Fatalf("start otlp-stub: %v", err)
	}
	if err := sup.StartService(ctx, "default", "redis-stub"); err != nil {
		t.Fatalf("start redis-stub: %v", err)
	}

	svcLogger := workerSvc.capturedLogger()
	if svcLogger == nil {
		t.Fatalf("Supervisor.StartService did not inject StartOptions.Logger")
	}
	if !svcLogger.Active() {
		t.Fatalf("injected StartOptions.Logger.Active() = false, want true")
	}

	svcLogger.Warn("eviction", "evicted expired keys", map[string]any{"count": 3})

	var found *TelemetryLog
	for _, rec := range sinkSvc.snapshotLogs() {
		if rec.Attributes["midbox.event"] == "eviction" {
			r := rec
			found = &r
			break
		}
	}
	if found == nil {
		t.Fatalf("expected eviction log emitted through injected StartOptions.Logger to reach attached TelemetrySink")
	}
	if found.Service != "midbox" || found.SeverityNumber != 13 || found.SeverityText != "WARN" {
		t.Fatalf("unexpected log header: %+v", *found)
	}
	if found.Body != "evicted expired keys" {
		t.Fatalf("unexpected log body: %q", found.Body)
	}
	if found.Attributes["midbox.project"] != "default" || found.Attributes["midbox.service"] != "redis-stub" || found.Attributes["count"] != 3 {
		t.Fatalf("unexpected log attrs: %v", found.Attributes)
	}
	if found.ResourceAttributes["service.name"] != "midbox" || found.ResourceAttributes["service.version"] != "1.2.3" {
		t.Fatalf("unexpected resource attrs: %v", found.ResourceAttributes)
	}
}

func TestProcessLiveHeapMB(t *testing.T) {
	if mb := processLiveHeapMB(); mb <= 0 {
		t.Fatalf("expected processLiveHeapMB() > 0 before GC, got %v", mb)
	}
	runtime.GC()
	if mb := processLiveHeapMB(); mb <= 0 {
		t.Fatalf("expected processLiveHeapMB() > 0 after GC, got %v", mb)
	}
}
