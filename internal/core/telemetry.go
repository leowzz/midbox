package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"runtime"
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

func midboxResourceAttrs(version string) map[string]any {
	return map[string]any{
		"service.name":    "midbox",
		"service.version": version,
		"host.os":         runtime.GOOS,
		"host.arch":       runtime.GOARCH,
	}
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
