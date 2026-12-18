package otlp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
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
