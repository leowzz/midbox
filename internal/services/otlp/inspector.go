package otlp

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

// --- core.Inspector implementation ---

func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	store, release := s.acquireStore()
	if store == nil {
		return nil, errors.New("otlp service is not running")
	}
	defer release()

	s.mu.Lock()
	selfMon := s.selfMonitor
	scrapeSec := s.scrapeIntervalSec
	host := s.opts.Host
	port := s.opts.Port
	grpcPort := s.grpcPort
	grpcAddr := s.grpcAddr
	logger := s.opts.Logger
	var listenerAddr string
	if s.listener != nil {
		listenerAddr = s.listener.Addr().String()
	}
	s.mu.Unlock()

	otlpAddr := ""
	if port > 0 {
		if host == "" {
			host = "127.0.0.1"
		}
		otlpAddr = fmt.Sprintf("%s:%d", host, port)
	} else if listenerAddr != "" {
		otlpAddr = listenerAddr
	}

	switch strings.ToLower(strings.TrimSpace(action)) {
	case "", "summary":
		sum := store.Summary(selfMon, scrapeSec)
		sum.GRPCPort = grpcPort
		sum.GRPCAddr = grpcAddr
		return sum, nil

	case "self_dashboard":
		limit := optInt(params, "limit", 120)
		recentLimit := optInt(params, "recent_limit", 15)
		project := optString(params, "project", "")
		seriesMetric := optString(params, "series_metric", "")
		sinceNs, window, err := resolveTimeWindow(params)
		if err != nil {
			return nil, err
		}
		dash := store.QuerySelfDashboardFiltered(selfMon, scrapeSec, otlpAddr, project, window, limit, recentLimit, sinceNs, seriesMetric)
		dash.GRPCAddr = grpcAddr
		return dash, nil

	case "traces":
		service := optString(params, "service", "")
		status := optString(params, "status", "")
		q := optString(params, "q", "")
		limit := optInt(params, "limit", 100)
		sinceNs, _, err := resolveTimeWindow(params)
		if err != nil {
			return nil, err
		}
		return store.QueryTraces(service, status, q, limit, sinceNs), nil

	case "trace":
		traceID := optString(params, "trace_id", "")
		if traceID == "" {
			return nil, errors.New("trace_id is required")
		}
		detail, ok := store.GetTrace(traceID)
		if !ok {
			return nil, fmt.Errorf("trace %q not found", traceID)
		}
		return detail, nil

	case "metrics":
		name := optString(params, "name", "")
		service := optString(params, "service", "")
		q := optString(params, "q", "")
		limit := optInt(params, "limit", 500)
		sinceNs, _, err := resolveTimeWindow(params)
		if err != nil {
			return nil, err
		}
		return store.QueryMetrics(name, service, q, limit, sinceNs), nil

	case "logs":
		service := optString(params, "service", "")
		component := optString(params, "component", "")
		severity := optString(params, "severity", "")
		traceID := optString(params, "trace_id", "")
		q := optString(params, "q", "")
		limit := optInt(params, "limit", 200)
		sinceNs, _, err := resolveTimeWindow(params)
		if err != nil {
			return nil, err
		}
		return store.QueryLogs(service, component, severity, traceID, q, limit, sinceNs), nil

	case "clear":
		signal := strings.ToLower(strings.TrimSpace(optString(params, "signal", "all")))
		if signal == "" {
			signal = "all"
		}
		if err := store.Clear(signal); err != nil {
			return nil, err
		}
		if signal != "all" && logger.Active() {
			logger.Info("telemetry.cleared", fmt.Sprintf("cleared %s telemetry", signal), map[string]any{
				"signal": signal,
			})
		}
		return map[string]any{
			"status": "cleared",
			"signal": signal,
		}, nil

	case "seed_demo":
		return s.seedDemo(store), nil

	default:
		return nil, fmt.Errorf("unknown otlp inspect action %q", action)
	}
}

func (s *Service) seedDemo(store *Store) map[string]any {
	now := time.Now()
	ms := func(d float64) int64 { return int64(d * 1e6) }

	// Trace 1: Successful distributed checkout trace (4 spans across 3 services)
	t1 := core.NewTraceID()
	t1Root := core.NewSpanID()
	t1Auth := core.NewSpanID()
	t1Order := core.NewSpanID()
	t1DB := core.NewSpanID()
	t1Start := now.Add(-12 * time.Second).UnixNano()

	// Trace 2: Failed payment trace with error span & exception event
	t2 := core.NewTraceID()
	t2Root := core.NewSpanID()
	t2Pay := core.NewSpanID()
	t2Gateway := core.NewSpanID()
	t2Start := now.Add(-4 * time.Second).UnixNano()

	spans := []SpanRecord{
		{
			TraceID: t1, SpanID: t1Root, Name: "POST /api/v1/checkout", Kind: "SERVER",
			Service: "api-gateway", ScopeName: "otelhttp",
			StartTimeUnixNano: t1Start, EndTimeUnixNano: t1Start + ms(142), DurationMs: 142,
			StatusCode:         "OK",
			Attributes:         map[string]any{"http.method": "POST", "http.route": "/api/v1/checkout", "http.status_code": 200, "user.id": "usr_42"},
			ResourceAttributes: map[string]any{"service.name": "api-gateway", "deployment.environment": "local"},
		},
		{
			TraceID: t1, SpanID: t1Auth, ParentSpanID: t1Root, Name: "redis.GET session:usr_42", Kind: "CLIENT",
			Service: "api-gateway", ScopeName: "otelredis",
			StartTimeUnixNano: t1Start + ms(4), EndTimeUnixNano: t1Start + ms(18), DurationMs: 14,
			StatusCode:         "OK",
			Attributes:         map[string]any{"db.system": "redis", "db.statement": "GET session:usr_42", "cache.hit": true},
			ResourceAttributes: map[string]any{"service.name": "api-gateway"},
		},
		{
			TraceID: t1, SpanID: t1Order, ParentSpanID: t1Root, Name: "order.CreateOrder", Kind: "SERVER",
			Service: "order-service", ScopeName: "otelgrpc",
			StartTimeUnixNano: t1Start + ms(22), EndTimeUnixNano: t1Start + ms(130), DurationMs: 108,
			StatusCode:         "OK",
			Attributes:         map[string]any{"rpc.system": "grpc", "order.items": 3, "order.total_usd": 149.50},
			ResourceAttributes: map[string]any{"service.name": "order-service"},
			Events: []SpanEvent{
				{TimeUnixNano: t1Start + ms(35), Name: "inventory.reserved", Attributes: map[string]any{"sku_count": 3}},
			},
		},
		{
			TraceID: t1, SpanID: t1DB, ParentSpanID: t1Order, Name: "INSERT INTO orders", Kind: "CLIENT",
			Service: "order-service", ScopeName: "otelsql",
			StartTimeUnixNano: t1Start + ms(48), EndTimeUnixNano: t1Start + ms(118), DurationMs: 70,
			StatusCode:         "OK",
			Attributes:         map[string]any{"db.system": "postgresql", "db.name": "orders", "db.operation": "INSERT"},
			ResourceAttributes: map[string]any{"service.name": "order-service"},
		},
		{
			TraceID: t2, SpanID: t2Root, Name: "POST /api/v1/payments/charge", Kind: "SERVER",
			Service: "api-gateway", ScopeName: "otelhttp",
			StartTimeUnixNano: t2Start, EndTimeUnixNano: t2Start + ms(235), DurationMs: 235,
			StatusCode: "ERROR", StatusMessage: "upstream payment provider timeout",
			Attributes:         map[string]any{"http.method": "POST", "http.route": "/api/v1/payments/charge", "http.status_code": 504},
			ResourceAttributes: map[string]any{"service.name": "api-gateway"},
		},
		{
			TraceID: t2, SpanID: t2Pay, ParentSpanID: t2Root, Name: "payment.ChargeCard", Kind: "SERVER",
			Service: "payment-service", ScopeName: "otelgrpc",
			StartTimeUnixNano: t2Start + ms(10), EndTimeUnixNano: t2Start + ms(228), DurationMs: 218,
			StatusCode: "ERROR", StatusMessage: "stripe gateway deadline exceeded",
			Attributes:         map[string]any{"payment.provider": "stripe", "payment.amount_cents": 14950},
			ResourceAttributes: map[string]any{"service.name": "payment-service"},
		},
		{
			TraceID: t2, SpanID: t2Gateway, ParentSpanID: t2Pay, Name: "HTTP POST api.stripe.com/v1/charges", Kind: "CLIENT",
			Service: "payment-service", ScopeName: "otelhttp",
			StartTimeUnixNano: t2Start + ms(20), EndTimeUnixNano: t2Start + ms(220), DurationMs: 200,
			StatusCode: "ERROR", StatusMessage: "context deadline exceeded",
			Attributes:         map[string]any{"http.method": "POST", "server.address": "api.stripe.com", "http.status_code": 504},
			ResourceAttributes: map[string]any{"service.name": "payment-service"},
			Events: []SpanEvent{
				{
					TimeUnixNano: t2Start + ms(219),
					Name:         "exception",
					Attributes: map[string]any{
						"exception.type":    "TimeoutError",
						"exception.message": "POST https://api.stripe.com/v1/charges exceeded 200ms budget",
					},
				},
			},
		},
	}

	// Demo time-series metrics (8 timestamps across 2 series + 1 histogram)
	metrics := make([]MetricRecord, 0, 20)
	for i := 7; i >= 0; i-- {
		ts := now.Add(-time.Duration(i*15) * time.Second).UnixNano()
		reqVal := 42.0 + math.Sin(float64(i))*12.0 + float64(7-i)*3.5
		latVal := 28.0 + math.Cos(float64(i))*9.0
		metrics = append(metrics,
			MetricRecord{
				Name: "http.server.request.rate", Description: "HTTP requests per second handled by api-gateway",
				Unit: "req/s", Type: "gauge", Service: "api-gateway", TimeUnixNano: ts, Value: math.Round(reqVal*10) / 10,
				Attributes:         map[string]any{"http.route": "/api/v1/checkout"},
				ResourceAttributes: map[string]any{"service.name": "api-gateway"},
			},
			MetricRecord{
				Name: "http.server.duration", Description: "HTTP request latency histogram",
				Unit: "ms", Type: "histogram", Service: "order-service", TimeUnixNano: ts,
				Value: math.Round(latVal*10) / 10, Count: 25, Sum: math.Round(latVal*25*10) / 10,
				BucketCounts:       []uint64{4, 12, 7, 2},
				ExplicitBounds:     []float64{10, 50, 100},
				Attributes:         map[string]any{"rpc.method": "CreateOrder"},
				ResourceAttributes: map[string]any{"service.name": "order-service"},
			},
		)
	}

	// Correlated logs referencing t1 and t2
	logs := []LogRecord{
		{
			TimeUnixNano: t1Start + ms(25), ObservedTimeUnixNano: t1Start + ms(26),
			SeverityNumber: 9, SeverityText: "INFO",
			Body:    "Created checkout order ord_9812 for usr_42 ($149.50)",
			Service: "order-service", TraceID: t1, SpanID: t1Order,
			Attributes:         map[string]any{"order.id": "ord_9812", "user.id": "usr_42"},
			ResourceAttributes: map[string]any{"service.name": "order-service"},
		},
		{
			TimeUnixNano: t2Start + ms(120), ObservedTimeUnixNano: t2Start + ms(121),
			SeverityNumber: 13, SeverityText: "WARN",
			Body:    "Payment provider latency above 100ms threshold, retrying connection pool",
			Service: "payment-service", TraceID: t2, SpanID: t2Pay,
			Attributes:         map[string]any{"payment.provider": "stripe", "attempt": 1},
			ResourceAttributes: map[string]any{"service.name": "payment-service"},
		},
		{
			TimeUnixNano: t2Start + ms(225), ObservedTimeUnixNano: t2Start + ms(226),
			SeverityNumber: 17, SeverityText: "ERROR",
			Body:    "Payment charge failed: context deadline exceeded after 200ms",
			Service: "payment-service", TraceID: t2, SpanID: t2Gateway,
			Attributes:         map[string]any{"http.status_code": 504, "payment.amount_cents": 14950},
			ResourceAttributes: map[string]any{"service.name": "payment-service"},
		},
	}

	store.AppendSpans(spans)
	store.AppendMetrics(metrics)
	store.AppendLogs(logs)
	s.totalOps.Add(3)

	return map[string]any{
		"status":         "seeded",
		"spans_seeded":   len(spans),
		"metrics_seeded": len(metrics),
		"logs_seeded":    len(logs),
		"trace_ids":      []string{t1, t2},
	}
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch tv := v.(type) {
	case bool:
		return tv
	case string:
		if b, err := strconv.ParseBool(tv); err == nil {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch tv := v.(type) {
	case int:
		return tv
	case int64:
		return int(tv)
	case float64:
		return int(tv)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(tv)); err == nil {
			return n
		}
	}
	return def
}

func optInt64(m map[string]any, key string, def int64) int64 {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch tv := v.(type) {
	case int64:
		return tv
	case int:
		return int64(tv)
	case uint64:
		return int64(tv)
	case float64:
		return int64(tv)
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(tv), 10, 64); err == nil {
			return n
		}
	}
	return def
}

func resolveTimeWindow(params map[string]any) (int64, string, error) {
	rawWindow := strings.ToLower(strings.TrimSpace(optString(params, "window", "")))
	if sinceNs := optInt64(params, "since_ns", 0); sinceNs > 0 {
		win := rawWindow
		if win == "" {
			win = "custom"
		}
		return sinceNs, win, nil
	}
	if rawWindow == "" || rawWindow == "all" {
		return 0, "all", nil
	}
	dur, err := parseTimeWindow(rawWindow)
	if err != nil {
		return 0, "", err
	}
	if dur <= 0 {
		return 0, "all", nil
	}
	sinceNs := time.Now().Add(-dur).UnixNano()
	if sinceNs < 1 {
		sinceNs = 1
	}
	return sinceNs, rawWindow, nil
}

func clampInt(v, minV, maxV int) int {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}
