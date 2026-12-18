package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// TelemetrySpanEvent represents an event recorded on an internal telemetry span.
type TelemetrySpanEvent struct {
	TimeUnixNano int64          `json:"time_unix_nano"`
	Name         string         `json:"name"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

// TelemetrySpan represents a lightweight span emitted by MidBox self-monitoring.
type TelemetrySpan struct {
	TraceID            string               `json:"trace_id"`
	SpanID             string               `json:"span_id"`
	ParentSpanID       string               `json:"parent_span_id,omitempty"`
	Name               string               `json:"name"`
	Kind               string               `json:"kind,omitempty"`
	Service            string               `json:"service"`
	StartTimeUnixNano  int64                `json:"start_time_unix_nano"`
	EndTimeUnixNano    int64                `json:"end_time_unix_nano"`
	StatusCode         string               `json:"status_code,omitempty"`
	StatusMessage      string               `json:"status_message,omitempty"`
	Attributes         map[string]any       `json:"attributes,omitempty"`
	ResourceAttributes map[string]any       `json:"resource_attributes,omitempty"`
	Events             []TelemetrySpanEvent `json:"events,omitempty"`
}

// TelemetryMetric represents a lightweight metric data point emitted by MidBox self-monitoring.
type TelemetryMetric struct {
	Name               string         `json:"name"`
	Description        string         `json:"description,omitempty"`
	Unit               string         `json:"unit,omitempty"`
	Type               string         `json:"type"` // gauge | sum | histogram
	Service            string         `json:"service"`
	TimeUnixNano       int64          `json:"time_unix_nano"`
	Value              float64        `json:"value"`
	Count              uint64         `json:"count,omitempty"`
	Sum                float64        `json:"sum,omitempty"`
	BucketCounts       []uint64       `json:"bucket_counts,omitempty"`
	ExplicitBounds     []float64      `json:"explicit_bounds,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
	ResourceAttributes map[string]any `json:"resource_attributes,omitempty"`
}

// TelemetryLog represents a lightweight structured log record emitted by MidBox self-monitoring.
type TelemetryLog struct {
	TimeUnixNano         int64          `json:"time_unix_nano"`
	ObservedTimeUnixNano int64          `json:"observed_time_unix_nano,omitempty"`
	SeverityNumber       int            `json:"severity_number"`
	SeverityText         string         `json:"severity_text"`
	Body                 string         `json:"body"`
	Service              string         `json:"service"`
	TraceID              string         `json:"trace_id,omitempty"`
	SpanID               string         `json:"span_id,omitempty"`
	Attributes           map[string]any `json:"attributes,omitempty"`
	ResourceAttributes   map[string]any `json:"resource_attributes,omitempty"`
}

// TelemetrySink is implemented by an observability service (e.g. otlp) to receive
// MidBox self-monitoring telemetry without introducing circular imports into core.
type TelemetrySink interface {
	IngestInternalSpans(spans []TelemetrySpan)
	IngestInternalMetrics(metrics []TelemetryMetric)
	IngestInternalLogs(logs []TelemetryLog)
	SelfMonitorConfig() (enabled bool, interval time.Duration)
}

type spanContextKey struct{}
type skipTelemetryLogKey struct{}

type spanContextValue struct {
	traceID string
	spanID  string
}

// ContextWithSpan attaches a trace and span ID to ctx for parent-child correlation.
func ContextWithSpan(ctx context.Context, traceID, spanID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, spanContextKey{}, spanContextValue{
		traceID: traceID,
		spanID:  spanID,
	})
}

// SpanFromContext returns the active trace and span IDs carried in ctx, if any.
func SpanFromContext(ctx context.Context) (traceID, spanID string, ok bool) {
	if ctx == nil {
		return "", "", false
	}
	v, ok := ctx.Value(spanContextKey{}).(spanContextValue)
	if !ok || v.traceID == "" {
		return "", "", false
	}
	return v.traceID, v.spanID, true
}

func contextWithSkipTelemetryLog(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipTelemetryLogKey{}, true)
}

func shouldSkipTelemetryLog(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	skip, _ := ctx.Value(skipTelemetryLogKey{}).(bool)
	return skip
}

// NewTraceID generates a random 16-byte OpenTelemetry trace ID encoded as 32 lowercase hex characters.
func NewTraceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// NewSpanID generates a random 8-byte OpenTelemetry span ID encoded as 16 lowercase hex characters.
func NewSpanID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// TelemetryHub fans out MidBox self-monitoring signals to zero or more active TelemetrySinks
// and drives the periodic self-monitoring metrics scraper.
type TelemetryHub struct {
	active atomic.Bool

	mu        sync.RWMutex
	sinks     map[string]TelemetrySink
	collectFn func() []TelemetryMetric

	scrapeMu     sync.Mutex
	scrapeCancel context.CancelFunc
	scrapeDone   chan struct{}
	scrapeEvery  time.Duration
}

// NewTelemetryHub constructs a TelemetryHub wired to a metrics collector callback.
func NewTelemetryHub(collectFn func() []TelemetryMetric) *TelemetryHub {
	return &TelemetryHub{
		sinks:     make(map[string]TelemetrySink),
		collectFn: collectFn,
	}
}

// Active reports whether at least one self-monitoring telemetry sink is attached.
// It uses a single atomic load for a zero-cost fast path when self-monitoring is idle.
func (h *TelemetryHub) Active() bool {
	if h == nil {
		return false
	}
	return h.active.Load()
}

// Attach registers sink under id when its SelfMonitorConfig reports enabled=true.
// It immediately runs one metrics scrape and ensures the periodic scraper is running.
func (h *TelemetryHub) Attach(id string, sink TelemetrySink) {
	if h == nil || sink == nil {
		return
	}
	enabled, interval := sink.SelfMonitorConfig()
	if !enabled {
		h.Detach(id)
		return
	}
	if interval < time.Second {
		interval = time.Second
	}

	h.mu.Lock()
	h.sinks[id] = sink
	h.active.Store(true)
	h.mu.Unlock()

	// Emit an initial scrape immediately so newly started OTLP sinks have MidBox metrics right away.
	if h.collectFn != nil {
		if metrics := h.collectFn(); len(metrics) > 0 {
			sink.IngestInternalMetrics(metrics)
		}
	}

	h.reconcileScraper()
}

// Detach unregisters sink id and stops the background scraper when no sinks remain.
func (h *TelemetryHub) Detach(id string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	delete(h.sinks, id)
	if len(h.sinks) == 0 {
		h.active.Store(false)
	}
	h.mu.Unlock()

	h.reconcileScraper()
}

// Close detaches all sinks and stops the background scraper.
func (h *TelemetryHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.sinks = make(map[string]TelemetrySink)
	h.active.Store(false)
	h.mu.Unlock()
	h.stopScraper()
}

func (h *TelemetryHub) minIntervalLocked() time.Duration {
	var minInterval time.Duration
	for _, s := range h.sinks {
		enabled, iv := s.SelfMonitorConfig()
		if !enabled {
			continue
		}
		if iv < time.Second {
			iv = time.Second
		}
		if minInterval == 0 || iv < minInterval {
			minInterval = iv
		}
	}
	return minInterval
}

func (h *TelemetryHub) currentMinInterval() time.Duration {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.sinks) == 0 || !h.active.Load() {
		return 0
	}
	return h.minIntervalLocked()
}

func (h *TelemetryHub) reconcileScraper() {
	for {
		h.scrapeMu.Lock()
		interval := h.currentMinInterval()
		if interval <= 0 {
			oldCancel := h.scrapeCancel
			oldDone := h.scrapeDone
			h.scrapeCancel = nil
			h.scrapeDone = nil
			h.scrapeEvery = 0
			h.scrapeMu.Unlock()
			if oldCancel != nil {
				oldCancel()
				if oldDone != nil {
					<-oldDone
				}
			}
			// Re-check in case a sink attached concurrently while stopping.
			if h.currentMinInterval() <= 0 {
				return
			}
			continue
		}

		if h.scrapeCancel != nil && h.scrapeEvery == interval {
			h.scrapeMu.Unlock()
			return
		}

		oldCancel := h.scrapeCancel
		oldDone := h.scrapeDone
		h.scrapeCancel = nil
		h.scrapeDone = nil
		h.scrapeEvery = 0
		if oldCancel != nil {
			h.scrapeMu.Unlock()
			oldCancel()
			if oldDone != nil {
				<-oldDone
			}
			// Loop and re-read currentMinInterval under scrapeMu so we converge to the true latest minimum.
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		h.scrapeCancel = cancel
		h.scrapeDone = done
		h.scrapeEvery = interval
		h.scrapeMu.Unlock()

		go func(every time.Duration) {
			defer close(done)
			ticker := time.NewTicker(every)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if !h.active.Load() || h.collectFn == nil {
						continue
					}
					if metrics := h.collectFn(); len(metrics) > 0 {
						h.EmitMetrics(metrics...)
					}
				}
			}
		}(interval)
		return
	}
}

func (h *TelemetryHub) stopScraper() {
	h.scrapeMu.Lock()
	cancel := h.scrapeCancel
	done := h.scrapeDone
	h.scrapeCancel = nil
	h.scrapeDone = nil
	h.scrapeEvery = 0
	h.scrapeMu.Unlock()

	if cancel != nil {
		cancel()
		if done != nil {
			<-done
		}
	}
}

func (h *TelemetryHub) snapshotSinks() []TelemetrySink {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.sinks) == 0 {
		return nil
	}
	out := make([]TelemetrySink, 0, len(h.sinks))
	for _, s := range h.sinks {
		out = append(out, s)
	}
	return out
}

// EmitSpans fans out spans to all active telemetry sinks.
func (h *TelemetryHub) EmitSpans(spans ...TelemetrySpan) {
	if h == nil || !h.active.Load() || len(spans) == 0 {
		return
	}
	for _, sink := range h.snapshotSinks() {
		sink.IngestInternalSpans(spans)
	}
}

// EmitMetrics fans out metrics to all active telemetry sinks.
func (h *TelemetryHub) EmitMetrics(metrics ...TelemetryMetric) {
	if h == nil || !h.active.Load() || len(metrics) == 0 {
		return
	}
	for _, sink := range h.snapshotSinks() {
		sink.IngestInternalMetrics(metrics)
	}
}

// EmitLogs fans out logs to all active telemetry sinks.
func (h *TelemetryHub) EmitLogs(logs ...TelemetryLog) {
	if h == nil || !h.active.Load() || len(logs) == 0 {
		return
	}
	for _, sink := range h.snapshotSinks() {
		sink.IngestInternalLogs(logs)
	}
}

const (
	serviceLogRateBurst  = 5
	serviceLogRateRefill = 2 * time.Second
)

type logRateBucket struct {
	tokens     int
	lastRefill time.Time
	suppressed int64
}

// ServiceLogger bridges structured middleware operational events into MidBox's
// self-monitoring TelemetryHub with a nil-safe, zero-allocation fast path when
// self-monitoring is inactive and per-event token-bucket rate limiting for noisy events.
type ServiceLogger struct {
	hub     *TelemetryHub
	project string
	service string
	version string
	nowFn   func() time.Time

	mu       sync.Mutex
	limiters map[string]*logRateBucket
}

// NewServiceLogger constructs a middleware-scoped event logger backed by hub.
func NewServiceLogger(hub *TelemetryHub, project, service, version string) *ServiceLogger {
	return &ServiceLogger{
		hub:      hub,
		project:  project,
		service:  service,
		version:  version,
		limiters: make(map[string]*logRateBucket),
	}
}

// Active reports whether this logger is attached to an active self-monitoring TelemetryHub.
func (l *ServiceLogger) Active() bool {
	return l != nil && l.hub != nil && l.hub.Active()
}

// Info emits an INFO-level structured middleware event log (OTLP severity 9).
func (l *ServiceLogger) Info(event, body string, attrs map[string]any) {
	l.emit(9, "INFO", event, body, attrs, false)
}

// Warn emits a WARN-level structured middleware event log (OTLP severity 13).
func (l *ServiceLogger) Warn(event, body string, attrs map[string]any) {
	l.emit(13, "WARN", event, body, attrs, false)
}

// Error emits an ERROR-level structured middleware event log (OTLP severity 17).
func (l *ServiceLogger) Error(event, body string, attrs map[string]any) {
	l.emit(17, "ERROR", event, body, attrs, false)
}

// WarnLimited emits a rate-limited WARN-level middleware event log keyed by event.
// When prior events were dropped due to throttling, the next emitted record includes
// "midbox.suppressed_count".
func (l *ServiceLogger) WarnLimited(event, body string, attrs map[string]any) {
	l.emit(13, "WARN", event, body, attrs, true)
}

// ErrorLimited emits a rate-limited ERROR-level middleware event log keyed by event.
// When prior events were dropped due to throttling, the next emitted record includes
// "midbox.suppressed_count".
func (l *ServiceLogger) ErrorLimited(event, body string, attrs map[string]any) {
	l.emit(17, "ERROR", event, body, attrs, true)
}

func (l *ServiceLogger) nowTime() time.Time {
	if l.nowFn != nil {
		return l.nowFn()
	}
	return time.Now()
}

func (l *ServiceLogger) allowLimited(event string, now time.Time) (bool, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.limiters == nil {
		l.limiters = make(map[string]*logRateBucket)
	}
	b, ok := l.limiters[event]
	if !ok {
		l.limiters[event] = &logRateBucket{
			tokens:     serviceLogRateBurst - 1,
			lastRefill: now,
		}
		return true, 0
	}

	if now.After(b.lastRefill) {
		if added := int(now.Sub(b.lastRefill) / serviceLogRateRefill); added > 0 {
			b.tokens += added
			if b.tokens >= serviceLogRateBurst {
				b.tokens = serviceLogRateBurst
				b.lastRefill = now
			} else {
				b.lastRefill = b.lastRefill.Add(time.Duration(added) * serviceLogRateRefill)
			}
		}
	}

	if b.tokens <= 0 {
		b.suppressed++
		return false, 0
	}
	if b.tokens == serviceLogRateBurst {
		b.lastRefill = now
	}
	b.tokens--
	sup := b.suppressed
	b.suppressed = 0
	return true, sup
}

func (l *ServiceLogger) emit(sevNum int, sevText, event, body string, attrs map[string]any, limited bool) {
	if l == nil || l.hub == nil || !l.hub.Active() {
		return
	}
	now := l.nowTime()
	var suppressed int64
	if limited {
		var allowed bool
		allowed, suppressed = l.allowLimited(event, now)
		if !allowed {
			return
		}
	}

	extra := 3
	if suppressed > 0 {
		extra = 4
	}
	merged := make(map[string]any, len(attrs)+extra)
	for k, v := range attrs {
		merged[k] = v
	}
	merged["midbox.project"] = l.project
	merged["midbox.service"] = l.service
	merged["midbox.event"] = event
	if suppressed > 0 {
		merged["midbox.suppressed_count"] = suppressed
	}

	ts := now.UnixNano()
	l.hub.EmitLogs(TelemetryLog{
		TimeUnixNano:         ts,
		ObservedTimeUnixNano: ts,
		SeverityNumber:       sevNum,
		SeverityText:         sevText,
		Body:                 body,
		Service:              "midbox",
		Attributes:           merged,
		ResourceAttributes:   midboxResourceAttrs(l.version),
	})
}

func midboxResourceAttrs(version string) map[string]any {
	return map[string]any{
		"service.name":    "midbox",
		"service.version": version,
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}
}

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
	return midboxResourceAttrs(s.version)
}

type opsRateSample struct {
	totalOps int64
	at       time.Time
}

type serviceMetricSample struct {
	key instanceKey
	m   ServiceMetrics
}

func (s *Supervisor) computeIntervalOpsRates(samples []serviceMetricSample, nowTime time.Time) []float64 {
	s.opsSampleMu.Lock()
	defer s.opsSampleMu.Unlock()

	if s.opsSamples == nil {
		s.opsSamples = make(map[instanceKey]opsRateSample, len(samples))
	}

	activeKeys := make(map[instanceKey]struct{}, len(samples))
	rates := make([]float64, len(samples))

	for i, sample := range samples {
		activeKeys[sample.key] = struct{}{}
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
		}
	}

	return rates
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
	rates := s.computeIntervalOpsRates(samples, nowTime)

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

	for i, entry := range running {
		m := samples[i].m
		attrs := map[string]any{
			"midbox.project": entry.project,
			"midbox.service": entry.service,
		}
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

// WrapLoggerWithTelemetry returns a slog.Logger that tees log records to MidBox's
// self-monitoring telemetry hub whenever an OTLP service with self_monitor=true is active.
func WrapLoggerWithTelemetry(base *slog.Logger, sup *Supervisor) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	if sup == nil {
		return base
	}
	if existing, ok := base.Handler().(*telemetrySlogHandler); ok && existing.sup == sup {
		return base
	}
	return slog.New(&telemetrySlogHandler{
		next: base.Handler(),
		sup:  sup,
	})
}

type telemetrySlogHandler struct {
	next   slog.Handler
	sup    *Supervisor
	attrs  []slog.Attr
	groups []string
}

func (h *telemetrySlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *telemetrySlogHandler) Handle(ctx context.Context, rec slog.Record) error {
	err := h.next.Handle(ctx, rec)
	if h.sup == nil || !h.sup.TelemetryActive() || shouldSkipTelemetryLog(ctx) {
		return err
	}

	attrs := make(map[string]any, len(h.attrs)+rec.NumAttrs())
	skip := false
	addAttr := func(prefix string, a slog.Attr) {
		a.Value = a.Value.Resolve()
		if a.Equal(slog.Attr{}) {
			return
		}
		key := a.Key
		if prefix != "" && key != "" {
			key = prefix + "." + key
		}
		if key == "telemetry.internal" || key == "otlp.internal" {
			if a.Value.Kind() == slog.KindBool && a.Value.Bool() {
				skip = true
			}
			return
		}
		if a.Value.Kind() == slog.KindGroup {
			for _, ga := range a.Value.Group() {
				ga.Value = ga.Value.Resolve()
				if ga.Key != "" {
					k := ga.Key
					if key != "" {
						k = key + "." + k
					}
					attrs[k] = slogValueToAny(ga.Value)
				}
			}
			return
		}
		if key != "" {
			attrs[key] = slogValueToAny(a.Value)
		}
	}

	prefix := ""
	for i, g := range h.groups {
		if i == 0 {
			prefix = g
		} else {
			prefix += "." + g
		}
	}
	for _, a := range h.attrs {
		addAttr(prefix, a)
	}
	rec.Attrs(func(a slog.Attr) bool {
		addAttr(prefix, a)
		return true
	})
	if skip {
		return err
	}

	ts := rec.Time
	if ts.IsZero() {
		ts = time.Now()
	}
	sevNum, sevText := slogLevelToOTLP(rec.Level)
	traceID, spanID, _ := SpanFromContext(ctx)

	h.sup.EmitTelemetryLog(TelemetryLog{
		TimeUnixNano:         ts.UnixNano(),
		ObservedTimeUnixNano: time.Now().UnixNano(),
		SeverityNumber:       sevNum,
		SeverityText:         sevText,
		Body:                 rec.Message,
		Service:              "midbox",
		TraceID:              traceID,
		SpanID:               spanID,
		Attributes:           attrs,
	})
	return err
}

func (h *telemetrySlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make([]slog.Attr, len(h.attrs)+len(attrs))
	copy(merged, h.attrs)
	copy(merged[len(h.attrs):], attrs)
	return &telemetrySlogHandler{
		next:   h.next.WithAttrs(attrs),
		sup:    h.sup,
		attrs:  merged,
		groups: h.groups,
	}
}

func (h *telemetrySlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groups := make([]string, len(h.groups)+1)
	copy(groups, h.groups)
	groups[len(h.groups)] = name
	return &telemetrySlogHandler{
		next:   h.next.WithGroup(name),
		sup:    h.sup,
		attrs:  h.attrs,
		groups: groups,
	}
}

func slogLevelToOTLP(lvl slog.Level) (int, string) {
	switch {
	case lvl >= slog.LevelError:
		return 17, "ERROR"
	case lvl >= slog.LevelWarn:
		return 13, "WARN"
	case lvl >= slog.LevelInfo:
		return 9, "INFO"
	default:
		return 5, "DEBUG"
	}
}

func slogValueToAny(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(v.Any())
	}
}
