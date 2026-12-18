package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded HTTP/HTTPS Webhook Catcher & lightweight response stub for MidBox.
type Service struct {
	mu       sync.Mutex
	opts     core.StartOptions
	store    *webhookStore
	handler  *webhookHandler
	server   *http.Server
	listener net.Listener
	running  atomic.Bool

	maxRequests        int
	maxBodyMB          int
	defaultStatus      int
	defaultBody        string
	defaultContentType string
	persist            bool

	conns     atomic.Int64
	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
}

var (
	_ core.Service   = (*Service)(nil)
	_ core.Inspector = (*Service)(nil)
)

// New constructs a new unstarted Webhook Catcher middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "webhook",
		DisplayName: "Webhook Catcher",
		Category:    "webhook",
		Engine:      "Bodies + JSONL Index + Rules",
		Protocol:    "HTTP / HTTPS",
		DefaultHost: "127.0.0.1",
		DefaultPort: 9789,
		Workbench:   "webhook",
		Description: "Embedded HTTP/HTTPS webhook catcher and lightweight response stub with path rules, delay/failure injection, challenge echo, signature diagnostics, replay, and blocking wait.",
		Options: []core.OptionSpec{
			{
				Key:         "max_requests",
				Label:       "Max Requests",
				Type:        "int",
				Default:     500,
				Description: "Maximum captured HTTP requests retained before evicting oldest (10-50000).",
			},
			{
				Key:         "max_body_mb",
				Label:       "Max Body Size (MB)",
				Type:        "int",
				Default:     4,
				Description: "Maximum captured request body size in megabytes (1-64).",
			},
			{
				Key:         "default_status",
				Label:       "Default Status Code",
				Type:        "int",
				Default:     200,
				Description: "HTTP status code returned when no rule matches (100-599).",
			},
			{
				Key:         "default_content_type",
				Label:       "Default Content-Type",
				Type:        "string",
				Default:     "application/json",
				Description: "Default Content-Type header when no rule matches.",
			},
			{
				Key:         "default_body",
				Label:       "Default Response Body",
				Type:        "string",
				Default:     `{"ok":true}`,
				Description: "Default response payload returned when no rule matches.",
			},
			{
				Key:         "persist",
				Label:       "Persist Requests & Rules",
				Type:        "bool",
				Default:     true,
				Description: "Persist captured request bodies, index.jsonl, and rules.json under DataDir across restarts.",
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
	s.maxRequests = clampInt(optInt(opts.Options, "max_requests", 500), 10, 50000)
	s.maxBodyMB = clampInt(optInt(opts.Options, "max_body_mb", 4), 1, 64)
	s.defaultStatus = clampInt(optInt(opts.Options, "default_status", 200), 100, 599)
	s.defaultContentType = strings.TrimSpace(optString(opts.Options, "default_content_type", "application/json"))
	if s.defaultContentType == "" {
		s.defaultContentType = "application/json"
	}
	s.defaultBody = optString(opts.Options, "default_body", `{"ok":true}`)
	s.persist = optBool(opts.Options, "persist", true)

	store, err := newWebhookStore(opts.DataDir, s.maxRequests, s.persist, opts.Logger)
	if err != nil {
		return fmt.Errorf("open webhook store: %w", err)
	}

	handler := newWebhookHandler(store, s.maxBodyMB, DefaultResponseConfig{
		StatusCode:  s.defaultStatus,
		ContentType: s.defaultContentType,
		Body:        s.defaultBody,
	}, opts.Logger)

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
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return withRequestConn(ctx, c)
		},
		ConnState: func(_ net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				s.conns.Add(1)
			case http.StateHijacked, http.StateClosed:
				s.conns.Add(-1)
			}
		},
	}

	stopCh := make(chan struct{})
	s.store = store
	s.handler = handler
	s.listener = ln
	s.server = srv
	s.startedAt = time.Now()
	s.conns.Store(0)
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			handler.errorCount.Add(1)
		}
	}()
	go s.opsMeterLoop(handler, stopCh)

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
		srv.SetKeepAlivesEnabled(false)
		shutCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if err := srv.Shutdown(shutCtx); err != nil {
			_ = srv.Close()
		}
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

// Addr returns the bound listener address (useful when started on port 0 in tests).
func (s *Service) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return fmt.Sprintf("%s:%d", s.opts.Host, s.opts.Port)
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.Lock()
	handler := s.handler
	store := s.store
	startedAt := s.startedAt
	maxRequests := s.maxRequests
	maxBodyMB := s.maxBodyMB
	persist := s.persist
	s.mu.Unlock()

	if handler == nil || store == nil {
		return core.ServiceMetrics{}
	}

	totalReqs, totalRules, totalTargets, storageBytes := store.Stats()
	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      handler.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    handler.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     int64(totalReqs),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"total_requests":    totalReqs,
			"total_rules":       totalRules,
			"total_targets":     totalTargets,
			"requests_received": handler.requestsReceived.Load(),
			"max_requests":      maxRequests,
			"max_body_mb":       maxBodyMB,
			"persist":           persist,
		},
	}
}

func (s *Service) opsMeterLoop(h *webhookHandler, stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := h.totalOps.Load()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			cur := h.totalOps.Load()
			delta := cur - prev
			prev = cur
			if delta < 0 {
				delta = 0
			}
			s.opsPerSec.Store(uint64(delta) * 100)
		}
	}
}
