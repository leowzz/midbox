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

// Service implements an embedded OTLP/HTTP & OTLP/gRPC telemetry receiver (traces, metrics, logs)
// with Prometheus Remote Write, Loki Push compatibility, bounded ring stores, JSONL WAL persistence,
// and MidBox self-monitoring integration.
type Service struct {
	mu                sync.Mutex
	opts              core.StartOptions
	store             *Store
	handler           *httpHandler
	server            *http.Server
	listener          net.Listener
	grpcHandler       *grpcHandler
	grpcServer        *http.Server
	grpcListener      net.Listener
	grpcPortOpt       int
	grpcPort          int
	grpcAddr          string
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

const (
	DefaultScrapeIntervalSec = 20
	DefaultMaxRecords        = 10000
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
		Protocol:    "OTLP/HTTP + gRPC",
		DefaultHost: "127.0.0.1",
		DefaultPort: 4318,
		Workbench:   "observability",
		Description: "Embedded OpenTelemetry OTLP/HTTP & OTLP/gRPC receiver (JSON & Protobuf) with Prometheus Remote Write, Loki Push, and MidBox self-monitoring.",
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
				Default:     DefaultScrapeIntervalSec,
				Description: "Interval in seconds (1-300; default 20) for scraping MidBox host and middleware metrics.",
			},
			{
				Key:         "max_records",
				Label:       "Max Records per Signal",
				Type:        "int",
				Default:     DefaultMaxRecords,
				Description: "Default maximum records retained per signal (spans, metric points, logs; 100-500000).",
			},
			{
				Key:         "max_spans",
				Label:       "Max Spans",
				Type:        "int",
				Default:     0,
				OverrideOf:  "max_records",
				Description: "Override max spans retained (100-500000; 0 follows Max Records per Signal).",
			},
			{
				Key:         "max_metrics",
				Label:       "Max Metric Points",
				Type:        "int",
				Default:     0,
				OverrideOf:  "max_records",
				Description: "Override max metric data points retained (100-500000; 0 follows Max Records per Signal).",
			},
			{
				Key:         "max_logs",
				Label:       "Max Logs",
				Type:        "int",
				Default:     0,
				OverrideOf:  "max_records",
				Description: "Override max log records retained (100-500000; 0 follows Max Records per Signal).",
			},
			{
				Key:         "retention_hours",
				Label:       "Retention (hours)",
				Type:        "int",
				Default:     DefaultRetentionHours,
				Description: "Rolling retention period in hours (0-8760; default 6h, 0 disables time-based expiry).",
			},
			{
				Key:         "persist",
				Label:       "Persist JSONL WAL",
				Type:        "bool",
				Default:     true,
				Description: "Persist ingested traces, metrics, and logs to JSONL files in DataDir across restarts.",
			},
			{
				Key:         "grpc_port",
				Label:       "OTLP/gRPC Port",
				Type:        "int",
				Default:     DefaultGRPCPort,
				Advanced:    true,
				Description: "TCP port for OTLP/gRPC (HTTP/2 h2c & TLS) receiver (default 4317; 0 disables gRPC).",
			},
		},
	}
}

func resolveSignalMax(opts map[string]any, key string, fallback int) int {
	v := optInt(opts, key, 0)
	if v <= 0 {
		return fallback
	}
	return clampInt(v, 100, 500000)
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.grpcPortOpt = clampInt(optInt(opts.Options, "grpc_port", DefaultGRPCPort), 0, 65535)
	s.selfMonitor = optBool(opts.Options, "self_monitor", true)
	s.scrapeIntervalSec = clampInt(optInt(opts.Options, "scrape_interval_sec", DefaultScrapeIntervalSec), 1, 300)
	defaultMax := clampInt(optInt(opts.Options, "max_records", DefaultMaxRecords), 100, 500000)
	s.maxSpans = resolveSignalMax(opts.Options, "max_spans", defaultMax)
	s.maxMetrics = resolveSignalMax(opts.Options, "max_metrics", defaultMax)
	s.maxLogs = resolveSignalMax(opts.Options, "max_logs", defaultMax)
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

	host := opts.Host
	if host == "" {
		host = "127.0.0.1"
	}
	addr := fmt.Sprintf("%s:%d", host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	actualHTTPPort := opts.Port
	if ta, ok := rawLn.Addr().(*net.TCPAddr); ok {
		actualHTTPPort = ta.Port
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig, "http/1.1"))

	connState := func(_ net.Conn, st http.ConnState) {
		switch st {
		case http.StateNew:
			s.conns.Add(1)
		case http.StateHijacked, http.StateClosed:
			s.conns.Add(-1)
		}
	}

	var (
		grpcH    *grpcHandler
		grpcLn   net.Listener
		grpcSrv  *http.Server
		grpcPort int
		grpcAddr string
	)
	if s.grpcPortOpt > 0 {
		rawGRPCLn, boundPort, err := listenGRPC(host, s.grpcPortOpt, actualHTTPPort, opts.Logger)
		if err != nil {
			_ = rawLn.Close()
			_ = store.Close()
			return err
		}
		grpcPort = boundPort
		grpcAddr = fmt.Sprintf("%s:%d", host, boundPort)
		grpcLn = core.WrapAutoTLSListener(rawGRPCLn, core.ResolveServerTLSConfig(opts.TLSConfig, "h2", "http/1.1"))
		grpcH = newGRPCHandler(
			store,
			opts.Logger,
			func() { s.totalOps.Add(1) },
			func() { s.errorCount.Add(1) },
		)
		grpcProtos := new(http.Protocols)
		grpcProtos.SetHTTP1(true)
		grpcProtos.SetHTTP2(true)
		grpcProtos.SetUnencryptedHTTP2(true)
		grpcSrv = &http.Server{
			Handler:           grpcH,
			Protocols:         grpcProtos,
			ReadHeaderTimeout: 10 * time.Second,
			ConnState:         connState,
		}
	}

	handler := newHTTPHandler(
		store,
		s.selfMonitor,
		func() { s.totalOps.Add(1) },
		func() { s.errorCount.Add(1) },
	)
	handler.logger = opts.Logger
	handler.grpcPort = grpcPort
	handler.grpcAddr = grpcAddr

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ConnState:         connState,
	}

	s.store = store
	s.handler = handler
	s.listener = ln
	s.server = srv
	s.grpcHandler = grpcH
	s.grpcListener = grpcLn
	s.grpcServer = grpcSrv
	s.grpcPort = grpcPort
	s.grpcAddr = grpcAddr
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
	if grpcSrv != nil && grpcLn != nil {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				s.errorCount.Add(1)
			}
		}()
	}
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
	grpcSrv := s.grpcServer
	store := s.store
	s.server = nil
	s.listener = nil
	s.handler = nil
	s.grpcServer = nil
	s.grpcListener = nil
	s.grpcHandler = nil
	s.grpcPort = 0
	s.grpcAddr = ""
	s.store = nil
	s.mu.Unlock()

	shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	var shutWG sync.WaitGroup
	if srv != nil {
		shutWG.Add(1)
		go func() {
			defer shutWG.Done()
			if err := srv.Shutdown(shutCtx); err != nil {
				_ = srv.Close()
			}
		}()
	}
	if grpcSrv != nil {
		shutWG.Add(1)
		go func() {
			defer shutWG.Done()
			if err := grpcSrv.Shutdown(shutCtx); err != nil {
				_ = grpcSrv.Close()
			}
		}()
	}
	shutWG.Wait()
	cancel()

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
			if delta > 0 {
				if store, release := s.acquireStore(); store != nil {
					store.SyncWAL()
					release()
				}
			}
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
	grpcPort := s.grpcPort
	grpcAddr := s.grpcAddr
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
			"grpc_port":           grpcPort,
			"grpc_addr":           grpcAddr,
			"self_monitor":        selfMon,
			"scrape_interval_sec": scrapeSec,
			"retention_hours":     retentionHours,
			"persist":             persist,
		},
	}
}

// Addr returns the bound OTLP/HTTP TCP address.
func (s *Service) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return fmt.Sprintf("%s:%d", s.opts.Host, s.opts.Port)
}

// GRPCAddr returns the bound OTLP/gRPC TCP address, or empty string if gRPC is disabled.
func (s *Service) GRPCAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.grpcListener != nil {
		return s.grpcListener.Addr().String()
	}
	return s.grpcAddr
}

// GRPCPort returns the bound OTLP/gRPC TCP port, or 0 if gRPC is disabled.
func (s *Service) GRPCPort() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.grpcPort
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
