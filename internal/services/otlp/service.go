package otlp

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded OTLP/HTTP telemetry receiver (traces, metrics, logs)
// with bounded ring stores, JSONL WAL persistence, and MidBox self-monitoring integration.
type Service struct {
	mu                sync.Mutex
	opts              core.StartOptions
	store             *Store
	handler           *httpHandler
	server            *http.Server
	listener          net.Listener
	selfMonitor       bool
	scrapeIntervalSec int
	maxSpans          int
	maxMetrics        int
	maxLogs           int
	retentionHours    int
	persist           bool
	running           atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64 // float64 * 100
	startedAt  time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Compile-time assertions for core interfaces.
var (
	_ core.Service       = (*Service)(nil)
	_ core.Inspector     = (*Service)(nil)
	_ core.TelemetrySink = (*Service)(nil)
)

// New constructs a new unstarted OTLP Telemetry middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "otlp",
		DisplayName: "OTLP Telemetry",
		Category:    "observability",
		Engine:      "Ring Store + JSONL WAL",
		Protocol:    "OTLP/HTTP",
		DefaultHost: "127.0.0.1",
		DefaultPort: 4318,
		Workbench:   "observability",
		Description: "Embedded OpenTelemetry OTLP/HTTP receiver (JSON & Protobuf) for traces, metrics, and logs with MidBox self-monitoring.",
		Options: []core.OptionSpec{
			{
				Key:         "self_monitor",
				Label:       "MidBox Self-Monitoring",
				Type:        "bool",
				Default:     true,
				Description: "Automatically collect MidBox host metrics, service metrics, console HTTP traces, and lifecycle logs",
			},
			{
				Key:         "scrape_interval_sec",
				Label:       "Scrape Interval (sec)",
				Type:        "int",
				Default:     5,
				Description: "Interval in seconds (1-300) for scraping MidBox host and middleware metrics.",
			},
			{
				Key:         "max_spans",
				Label:       "Max Spans",
				Type:        "int",
				Default:     50000,
				Description: "Maximum spans retained in memory and compacted WAL (100-500000).",
			},
			{
				Key:         "max_metrics",
				Label:       "Max Metric Points",
				Type:        "int",
				Default:     50000,
				Description: "Maximum metric data points retained in memory and compacted WAL (100-500000).",
			},
			{
				Key:         "max_logs",
				Label:       "Max Logs",
				Type:        "int",
				Default:     50000,
				Description: "Maximum log records retained in memory and compacted WAL (100-500000).",
			},
			{
				Key:         "retention_hours",
				Label:       "Retention (hours)",
				Type:        "int",
				Default:     DefaultRetentionHours,
				Description: "Rolling retention period in hours (0-8760; default 168 = 7d, 0 disables time-based expiry).",
			},
			{
				Key:         "persist",
				Label:       "Persist JSONL WAL",
				Type:        "bool",
				Default:     true,
				Description: "Persist ingested traces, metrics, and logs to JSONL files in DataDir across restarts.",
			},
		},
	}
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.selfMonitor = optBool(opts.Options, "self_monitor", true)
	s.scrapeIntervalSec = clampInt(optInt(opts.Options, "scrape_interval_sec", 5), 1, 300)
	s.maxSpans = clampInt(optInt(opts.Options, "max_spans", 50000), 100, 500000)
	s.maxMetrics = clampInt(optInt(opts.Options, "max_metrics", 50000), 100, 500000)
	s.maxLogs = clampInt(optInt(opts.Options, "max_logs", 50000), 100, 500000)
	s.retentionHours = clampInt(optInt(opts.Options, "retention_hours", DefaultRetentionHours), 0, 8760)
	s.persist = optBool(opts.Options, "persist", true)

	store, err := OpenStoreWithRetention(
		opts.DataDir,
		s.persist,
		s.maxSpans,
		s.maxMetrics,
		s.maxLogs,
		time.Duration(s.retentionHours)*time.Hour,
	)
	if err != nil {
		return fmt.Errorf("open otlp store: %w", err)
	}
	store.SetLogger(opts.Logger)

	handler := newHTTPHandler(
		store,
		s.selfMonitor,
		func() { s.totalOps.Add(1) },
		func() { s.errorCount.Add(1) },
	)
	handler.logger = opts.Logger

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig, "http/1.1"))

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ConnState: func(_ net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				s.conns.Add(1)
			case http.StateHijacked, http.StateClosed:
				s.conns.Add(-1)
			}
		},
	}

	s.store = store
	s.handler = handler
	s.listener = ln
	s.server = srv
	s.startedAt = time.Now()
	s.conns.Store(0)
	stopCh := make(chan struct{})
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(3)
	go func() {
		defer s.wg.Done()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			s.errorCount.Add(1)
		}
	}()
	go s.opsMeterLoop(stopCh)
	go s.retentionSweeperLoop(stopCh, store)

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running.Swap(false) {
		s.mu.Unlock()
		return nil
	}
	close(s.stopCh)
	srv := s.server
	store := s.store
	s.server = nil
	s.listener = nil
	s.handler = nil
	s.store = nil
	s.mu.Unlock()

	if srv != nil {
		shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = srv.Shutdown(shutCtx)
		cancel()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	if store != nil {
		return store.Close()
	}
	return nil
}

func (s *Service) opsMeterLoop(stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := s.totalOps.Load()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			cur := s.totalOps.Load()
			delta := cur - prev
			prev = cur
			if delta < 0 {
				delta = 0
			}
			s.opsPerSec.Store(uint64(delta) * 100)
		}
	}
}

func (s *Service) retentionSweeperLoop(stopCh <-chan struct{}, store *Store) {
	defer s.wg.Done()
	if store == nil || store.RetentionHours() <= 0 {
		return
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			store.ExpireNow()
		}
	}
}

func (s *Service) Metrics() core.ServiceMetrics {
	store, release := s.acquireStore()
	var spans, traces, metricsCount, logs int
	var storage int64
	if store != nil {
		spans, traces, metricsCount, logs = store.Counts()
		storage = store.StorageBytes()
		release()
	}

	s.mu.Lock()
	startedAt := s.startedAt
	selfMon := s.selfMonitor
	scrapeSec := s.scrapeIntervalSec
	retentionHours := s.retentionHours
	persist := s.persist
	running := s.running.Load()
	s.mu.Unlock()

	var uptime int64
	if !startedAt.IsZero() && running {
		uptime = int64(time.Since(startedAt).Seconds())
	}
	conns := s.conns.Load()
	if conns < 0 {
		conns = 0
	}

	return core.ServiceMetrics{
		Connections:   conns,
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storage,
		ItemCount:     int64(spans + metricsCount + logs),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"spans":               spans,
			"traces":              traces,
			"metrics":             metricsCount,
			"logs":                logs,
			"self_monitor":        selfMon,
			"scrape_interval_sec": scrapeSec,
			"retention_hours":     retentionHours,
			"persist":             persist,
		},
	}
}

func (s *Service) acquireStore() (*Store, func()) {
	s.mu.Lock()
	if !s.running.Load() || s.store == nil {
		s.mu.Unlock()
		return nil, func() {}
	}
	st := s.store
	s.wg.Add(1)
	s.mu.Unlock()
	return st, s.wg.Done
}

// --- core.TelemetrySink implementation ---

func (s *Service) SelfMonitorConfig() (bool, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sec := s.scrapeIntervalSec
	if sec < 1 {
		sec = 5
	}
	return s.selfMonitor, time.Duration(sec) * time.Second
}

func (s *Service) IngestInternalSpans(spans []core.TelemetrySpan) {
	if len(spans) == 0 {
		return
	}
	store, release := s.acquireStore()
	if store == nil {
		return
	}
	defer release()

	recs := make([]SpanRecord, 0, len(spans))
	for _, sp := range spans {
		recs = append(recs, spanFromInternal(sp))
	}
	store.AppendSpans(recs)
	s.totalOps.Add(1)
}

func (s *Service) IngestInternalMetrics(metrics []core.TelemetryMetric) {
	if len(metrics) == 0 {
		return
	}
	store, release := s.acquireStore()
	if store == nil {
		return
	}
	defer release()

	recs := make([]MetricRecord, 0, len(metrics))
	for _, m := range metrics {
		recs = append(recs, metricFromInternal(m))
	}
	store.AppendMetrics(recs)
	s.totalOps.Add(1)
}

func (s *Service) IngestInternalLogs(logs []core.TelemetryLog) {
	if len(logs) == 0 {
		return
	}
	store, release := s.acquireStore()
	if store == nil {
		return
	}
	defer release()

	recs := make([]LogRecord, 0, len(logs))
	for _, l := range logs {
		recs = append(recs, logFromInternal(l))
	}
	store.AppendLogs(recs)
	s.totalOps.Add(1)
}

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
		return store.Summary(selfMon, scrapeSec), nil

	case "self_dashboard":
		limit := optInt(params, "limit", 120)
		recentLimit := optInt(params, "recent_limit", 15)
		project := optString(params, "project", "")
		sinceNs, window, err := resolveTimeWindow(params)
		if err != nil {
			return nil, err
		}
		return store.QuerySelfDashboard(selfMon, scrapeSec, otlpAddr, project, window, limit, recentLimit, sinceNs), nil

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
