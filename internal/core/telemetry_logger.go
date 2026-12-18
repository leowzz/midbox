package core

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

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
	hub      *TelemetryHub
	project  string
	service  string
	version  string
	resAttrs map[string]any
	nowFn    func() time.Time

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
		resAttrs: midboxResourceAttrs(version),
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

	resAttrs := l.resAttrs
	if resAttrs == nil {
		resAttrs = midboxResourceAttrs(l.version)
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
		ResourceAttributes:   resAttrs,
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
