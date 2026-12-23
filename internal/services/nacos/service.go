package nacos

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

// Service implements an embedded Nacos 2.x config center and service discovery server
// supporting HTTP v1/v2 Open API, gRPC v2 push, persistent hosted config files,
// revision history, and global world-snapshot diff/canary integration.
type Service struct {
	mu           sync.Mutex
	opts         core.StartOptions
	store        *Store
	handler      *httpHandler
	server       *http.Server
	listener     net.Listener
	grpcHandler  *grpcHandler
	grpcServer   *http.Server
	grpcListener net.Listener
	grpcPortOpt  int
	grpcPort     int
	grpcAddr     string

	persist            bool
	maxHistory         int
	heartbeatTimeoutMs int64
	ipDeleteTimeoutMs  int64
	running            atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64 // float64 * 100
	startedAt  time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Compile-time interface assertions.
var (
	_ core.Service             = (*Service)(nil)
	_ core.Inspector           = (*Service)(nil)
	_ core.StateDigestProvider = (*Service)(nil)
	_ core.CanaryScanner       = (*Service)(nil)
)

// New constructs a new unstarted Nacos middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "nacos",
		DisplayName: "Nacos",
		Category:    "registry",
		Engine:      "Hosted Files + JSONL History",
		Protocol:    "Nacos HTTP v1/v2/v3 + gRPC v2/v3",
		DefaultHost: "127.0.0.1",
		DefaultPort: DefaultPort,
		Workbench:   "nacos",
		Description: "Embedded Nacos 3.x / 2.x / 1.x config center and service registry with real hosted config files, HTTP v1/v2/v3 Open API, gRPC push & Fuzzy Watch, long-polling, revision history, and naming discovery.",
		Options: []core.OptionSpec{
			{
				Key:         "grpc_port",
				Label:       "Nacos 2.x / 3.x gRPC Port",
				Type:        "int",
				Default:     0,
				Description: "Nacos 2.x / 3.x gRPC port (0 = auto HTTP port + 1000, e.g. 9848; -1 disables gRPC).",
			},
			{
				Key:         "persist",
				Label:       "Persist Hosted Config Files",
				Type:        "bool",
				Default:     true,
				Description: "Persist hosted config files under DataDir/configs, revision history, namespaces, and persistent services across restarts and world snapshots.",
			},
			{
				Key:         "max_history_per_config",
				Label:       "Max Revisions per Config",
				Type:        "int",
				Default:     DefaultMaxHistoryPerCfg,
				Description: "Maximum revision history entries retained per configuration item (5-1000).",
			},
			{
				Key:         "heartbeat_timeout_ms",
				Label:       "Heartbeat Timeout (ms)",
				Type:        "int",
				Default:     DefaultHeartbeatTimeout,
				Advanced:    true,
				Description: "Milliseconds without heartbeat before an HTTP ephemeral instance is marked unhealthy.",
			},
			{
				Key:         "ip_delete_timeout_ms",
				Label:       "Instance Evict Timeout (ms)",
				Type:        "int",
				Default:     DefaultIPDeleteTimeout,
				Advanced:    true,
				Description: "Milliseconds without heartbeat before an HTTP ephemeral instance is automatically deregistered.",
			},
		},
	}
}

func (s *Service) Start(_ context.Context, opts core.StartOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.grpcPortOpt = clampInt(optInt(opts.Options, "grpc_port", 0), -1, 65535)
	s.persist = optBool(opts.Options, "persist", true)
	s.maxHistory = clampInt(optInt(opts.Options, "max_history_per_config", DefaultMaxHistoryPerCfg), 5, 1000)
	s.heartbeatTimeoutMs = int64(clampInt(optInt(opts.Options, "heartbeat_timeout_ms", DefaultHeartbeatTimeout), 1000, 600000))
	s.ipDeleteTimeoutMs = int64(clampInt(optInt(opts.Options, "ip_delete_timeout_ms", DefaultIPDeleteTimeout), int(s.heartbeatTimeoutMs), 1200000))

	store, err := OpenStore(opts.DataDir, s.persist, s.maxHistory, s.heartbeatTimeoutMs, s.ipDeleteTimeoutMs, opts.Logger)
	if err != nil {
		return fmt.Errorf("open nacos store: %w", err)
	}

	host := strings.TrimSpace(opts.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	addr := net.JoinHostPort(host, strconv.Itoa(opts.Port))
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
	if s.grpcPortOpt >= 0 {
		rawGRPCLn, boundPort, err := listenGRPC(host, s.grpcPortOpt, actualHTTPPort, opts.Logger)
		if err != nil {
			_ = rawLn.Close()
			_ = store.Close()
			return err
		}
		grpcPort = boundPort
		grpcAddr = net.JoinHostPort(host, strconv.Itoa(boundPort))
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
		opts.Logger,
		func() { s.totalOps.Add(1) },
		func() { s.errorCount.Add(1) },
	)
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
	go s.heartbeatSweeperLoop(stopCh, store)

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
	grpcH := s.grpcHandler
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

	// Unblock long-polling HTTP listeners and gRPC push loops first.
	if store != nil {
		_ = store.Close()
	}
	if grpcH != nil {
		grpcH.Close()
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if srv != nil {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
		}
	}
	if grpcSrv != nil {
		// Bi-directional streams stay open until closed; short graceful shutdown then force close.
		grpcCtx, grpcCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		if err := grpcSrv.Shutdown(grpcCtx); err != nil {
			_ = grpcSrv.Close()
		}
		grpcCancel()
	}
	s.wg.Wait()
	return nil
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.Lock()
	store := s.store
	grpcH := s.grpcHandler
	grpcPort := s.grpcPort
	grpcAddr := s.grpcAddr
	startedAt := s.startedAt
	s.mu.Unlock()

	var (
		nsCount, cfgCount, svcCount, instCount, healthyCount int
		storageBytes                                         int64
		uptime                                               int64
		grpcConns                                            int
	)
	if s.running.Load() {
		uptime = int64(time.Since(startedAt).Seconds())
	}
	if store != nil {
		nsCount, cfgCount, svcCount, instCount, healthyCount, storageBytes = store.Stats()
	}
	if grpcH != nil {
		grpcConns = grpcH.ActiveConnections()
	}

	conns := s.conns.Load()
	if conns < 0 {
		conns = 0
	}
	extra := map[string]any{
		"namespaces_count":  nsCount,
		"configs_count":     cfgCount,
		"services_count":    svcCount,
		"instances_count":   instCount,
		"healthy_instances": healthyCount,
		"grpc_connections":  grpcConns,
	}
	if grpcPort > 0 {
		extra["grpc_port"] = grpcPort
		extra["grpc_addr"] = grpcAddr
	}

	return core.ServiceMetrics{
		Connections:   conns,
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     int64(cfgCount + instCount),
		UptimeSeconds: uptime,
		Extra:         extra,
	}
}

func (s *Service) opsMeterLoop(stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := s.totalOps.Load()
	for {
		select {
		case <-stopCh:
			s.opsPerSec.Store(0)
			return
		case <-ticker.C:
			cur := s.totalOps.Load()
			delta := cur - prev
			prev = cur
			if delta < 0 {
				delta = 0
			}
			s.opsPerSec.Store(uint64(math.Round(float64(delta) * 100)))
		}
	}
}

func (s *Service) heartbeatSweeperLoop(stopCh <-chan struct{}, store *Store) {
	defer s.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			store.ExpireEphemeralInstances(time.Now().UnixMilli())
		}
	}
}

// --- Option Helpers ---

func optInt(opts map[string]any, key string, def int) int {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(x)); err == nil {
			return n
		}
	}
	return def
}

func optBool(opts map[string]any, key string, def bool) bool {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		if b, err := strconv.ParseBool(strings.TrimSpace(x)); err == nil {
			return b
		}
	}
	return def
}

func clampInt(v, minVal, maxVal int) int {
	if v < minVal {
		return minVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}
