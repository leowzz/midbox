package core

import (
	"context"
	"sync"
	"testing"
	"time"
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
