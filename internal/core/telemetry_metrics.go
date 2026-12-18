package core

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sort"
	"time"
)

// TelemetryActive reports whether MidBox self-monitoring telemetry collection is currently active.
func (s *Supervisor) TelemetryActive() bool {
	if s == nil || s.telemetry == nil {
		return false
	}
	return s.telemetry.Active()
}

// EmitTelemetrySpan emits an internal MidBox span to active self-monitoring sinks.
func (s *Supervisor) EmitTelemetrySpan(span TelemetrySpan) {
	if s == nil || s.telemetry == nil || !s.telemetry.Active() {
		return
	}
	if span.Service == "" {
		span.Service = "midbox"
	}
	if span.ResourceAttributes == nil {
		span.ResourceAttributes = s.selfResourceAttrs()
	}
	s.telemetry.EmitSpans(span)
}

// EmitTelemetryLog emits an internal MidBox structured log to active self-monitoring sinks.
func (s *Supervisor) EmitTelemetryLog(rec TelemetryLog) {
	if s == nil || s.telemetry == nil || !s.telemetry.Active() {
		return
	}
	if rec.Service == "" {
		rec.Service = "midbox"
	}
	if rec.ResourceAttributes == nil {
		rec.ResourceAttributes = s.selfResourceAttrs()
	}
	s.telemetry.EmitLogs(rec)
}

func (s *Supervisor) selfResourceAttrs() map[string]any {
	s.selfResAttrsOnce.Do(func() {
		s.selfResAttrs = midboxResourceAttrs(s.version)
	})
	return s.selfResAttrs
}

type opsRateSample struct {
	totalOps int64
	at       time.Time
}

type serviceMetricSample struct {
	key instanceKey
	m   ServiceMetrics
}

func (s *Supervisor) computeIntervalOpsRates(samples []serviceMetricSample, nowTime time.Time) ([]float64, []map[string]any) {
	s.opsSampleMu.Lock()
	defer s.opsSampleMu.Unlock()

	if s.opsSamples == nil {
		s.opsSamples = make(map[instanceKey]opsRateSample, len(samples))
	}
	if s.serviceMetricAttrs == nil {
		s.serviceMetricAttrs = make(map[instanceKey]map[string]any, len(samples))
	}

	activeKeys := make(map[instanceKey]struct{}, len(samples))
	rates := make([]float64, len(samples))
	attrsList := make([]map[string]any, len(samples))

	for i, sample := range samples {
		activeKeys[sample.key] = struct{}{}
		attrs, ok := s.serviceMetricAttrs[sample.key]
		if !ok {
			attrs = map[string]any{
				"midbox.project": sample.key.project,
				"midbox.service": sample.key.service,
			}
			s.serviceMetricAttrs[sample.key] = attrs
		}
		attrsList[i] = attrs

		rate := sample.m.OpsPerSec
		if prev, ok := s.opsSamples[sample.key]; ok {
			if dt := nowTime.Sub(prev.at).Seconds(); dt > 0 {
				delta := sample.m.TotalOps - prev.totalOps
				if delta < 0 {
					// Service restarted and its monotonic counter reset; treat TotalOps as the delta since restart.
					delta = sample.m.TotalOps
				}
				if delta < 0 {
					delta = 0
				}
				rate = math.Round((float64(delta)/dt)*100) / 100
				s.opsSamples[sample.key] = opsRateSample{
					totalOps: sample.m.TotalOps,
					at:       nowTime,
				}
			}
		} else {
			s.opsSamples[sample.key] = opsRateSample{
				totalOps: sample.m.TotalOps,
				at:       nowTime,
			}
		}
		rates[i] = rate
	}

	for key := range s.opsSamples {
		if _, ok := activeKeys[key]; !ok {
			delete(s.opsSamples, key)
			delete(s.serviceMetricAttrs, key)
		}
	}

	return rates, attrsList
}

func (s *Supervisor) collectSelfMonitorMetrics() []TelemetryMetric {
	return s.collectSelfMonitorMetricsAt(time.Now())
}

func (s *Supervisor) collectSelfMonitorMetricsAt(nowTime time.Time) []TelemetryMetric {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	type runningEntry struct {
		project string
		service string
		inst    Service
	}

	s.mu.RLock()
	running := make([]runningEntry, 0, len(s.instances))
	for k, inst := range s.instances {
		if inst.state == StateRunning && inst.service != nil {
			running = append(running, runningEntry{
				project: k.project,
				service: k.service,
				inst:    inst.service,
			})
		}
	}
	s.mu.RUnlock()

	sort.Slice(running, func(i, j int) bool {
		if running[i].project != running[j].project {
			return running[i].project < running[j].project
		}
		return running[i].service < running[j].service
	})

	samples := make([]serviceMetricSample, len(running))
	for i, entry := range running {
		samples[i] = serviceMetricSample{
			key: instanceKey{project: entry.project, service: entry.service},
			m:   entry.inst.Metrics(),
		}
	}
	rates, attrsList := s.computeIntervalOpsRates(samples, nowTime)

	now := nowTime.UnixNano()
	resAttrs := s.selfResourceAttrs()
	metrics := make([]TelemetryMetric, 0, 3+len(running)*6)

	metrics = append(metrics,
		TelemetryMetric{
			Name:               "midbox.process.memory_mb",
			Description:        "MidBox Go heap allocation in megabytes",
			Unit:               "MB",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       now,
			Value:              float64(mem.Alloc) / (1024 * 1024),
			ResourceAttributes: resAttrs,
		},
		TelemetryMetric{
			Name:               "midbox.process.goroutines",
			Description:        "Active goroutines in MidBox process",
			Unit:               "1",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       now,
			Value:              float64(runtime.NumGoroutine()),
			ResourceAttributes: resAttrs,
		},
		TelemetryMetric{
			Name:               "midbox.services.running",
			Description:        "Number of running middleware instances across MidBox namespaces",
			Unit:               "1",
			Type:               "gauge",
			Service:            "midbox",
			TimeUnixNano:       now,
			Value:              float64(len(running)),
			ResourceAttributes: resAttrs,
		},
	)

	for i := range running {
		m := samples[i].m
		attrs := attrsList[i]
		metrics = append(metrics,
			TelemetryMetric{
				Name:               "midbox.service.ops_total",
				Description:        "Total operations processed by middleware instance",
				Unit:               "1",
				Type:               "sum",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              float64(m.TotalOps),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			TelemetryMetric{
				Name:               "midbox.service.ops_per_sec",
				Description:        "Operations per second of middleware instance across the scrape interval",
				Unit:               "ops/s",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              rates[i],
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			TelemetryMetric{
				Name:               "midbox.service.connections",
				Description:        "Active client connections to middleware instance",
				Unit:               "1",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              float64(m.Connections),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			TelemetryMetric{
				Name:               "midbox.service.errors_total",
				Description:        "Total error count recorded by middleware instance",
				Unit:               "1",
				Type:               "sum",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              float64(m.ErrorCount),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			TelemetryMetric{
				Name:               "midbox.service.storage_bytes",
				Description:        "Disk or memory storage footprint in bytes",
				Unit:               "By",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              float64(m.StorageBytes),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
			TelemetryMetric{
				Name:               "midbox.service.items",
				Description:        "Stored item/key/record count in middleware instance",
				Unit:               "1",
				Type:               "gauge",
				Service:            "midbox",
				TimeUnixNano:       now,
				Value:              float64(m.ItemCount),
				Attributes:         attrs,
				ResourceAttributes: resAttrs,
			},
		)
	}
	return metrics
}

func (s *Supervisor) emitLifecycleTelemetry(ctx context.Context, op string, start time.Time, attrs map[string]any, err error) {
	if !s.TelemetryActive() {
		return
	}
	end := time.Now()
	traceID, parentSpanID, ok := SpanFromContext(ctx)
	if !ok {
		traceID = NewTraceID()
	}
	spanID := NewSpanID()

	statusCode := "OK"
	statusMsg := ""
	sevNum := 9
	sevText := "INFO"
	body := fmt.Sprintf("midbox lifecycle %s succeeded", op)
	if err != nil {
		statusCode = "ERROR"
		statusMsg = err.Error()
		sevNum = 17
		sevText = "ERROR"
		body = fmt.Sprintf("midbox lifecycle %s failed: %v", op, err)
	}

	spanAttrs := make(map[string]any, len(attrs)+1)
	spanAttrs["midbox.lifecycle.op"] = op
	for k, v := range attrs {
		spanAttrs[k] = v
	}
	if err != nil {
		spanAttrs["error.message"] = err.Error()
	}

	s.EmitTelemetrySpan(TelemetrySpan{
		TraceID:           traceID,
		SpanID:            spanID,
		ParentSpanID:      parentSpanID,
		Name:              "midbox.lifecycle." + op,
		Kind:              "INTERNAL",
		Service:           "midbox",
		StartTimeUnixNano: start.UnixNano(),
		EndTimeUnixNano:   end.UnixNano(),
		StatusCode:        statusCode,
		StatusMessage:     statusMsg,
		Attributes:        spanAttrs,
	})

	s.EmitTelemetryLog(TelemetryLog{
		TimeUnixNano:         end.UnixNano(),
		ObservedTimeUnixNano: end.UnixNano(),
		SeverityNumber:       sevNum,
		SeverityText:         sevText,
		Body:                 body,
		Service:              "midbox",
		TraceID:              traceID,
		SpanID:               spanID,
		Attributes:           spanAttrs,
	})
}
