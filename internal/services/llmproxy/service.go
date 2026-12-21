package llmproxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/replay"
)

const defaultRedactHeaders = "Authorization,Proxy-Authorization,X-Api-Key,Api-Key,Cookie,Set-Cookie"

// Service wraps internal/replay as a managed MidBox built-in middleware with Auto-TLS,
// namespace isolation, world-snapshot participation, metrics, and Web Console Inspector.
type Service struct {
	mu       sync.Mutex
	opts     core.StartOptions
	proxy    *replay.Server
	server   *http.Server
	listener net.Listener
	running  atomic.Bool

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

// New constructs an unstarted LLM Replay Proxy service instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "llmproxy",
		DisplayName: "LLM Replay Proxy",
		Category:    "proxy",
		Engine:      "Cassette Record/Replay + Auto-Redact",
		Protocol:    "HTTP / HTTPS / WS / WSS",
		DefaultHost: "127.0.0.1",
		DefaultPort: 20490,
		Workbench:   "llmproxy",
		Description: "Deterministic HTTP/SSE/WebSocket record-and-replay proxy with real-time streaming passthrough, automatic credential redaction, and offline replay for Agent evals.",
		Options: []core.OptionSpec{
			{
				Key:         "mode",
				Label:       "Proxy Mode",
				Type:        "select",
				Default:     replay.ModeAuto,
				Choices:     []string{replay.ModeAuto, replay.ModeRecord, replay.ModeReplay},
				Description: "auto replays cached cassettes and records misses; record always calls upstream; replay serves strictly offline.",
			},
			{
				Key:         "upstream_url",
				Label:       "Upstream Base URL",
				Type:        "string",
				Default:     "",
				Description: "Upstream LLM or HTTP gateway base URL (e.g. https://api.openai.com or https://llm.example.com). Optional in replay/auto mode.",
			},
			{
				Key:         "upstream_timeout_sec",
				Label:       "Upstream Timeout (s)",
				Type:        "int",
				Default:     120,
				Description: "HTTP client timeout in seconds when forwarding to upstream (5-600).",
			},
			{
				Key:         "redact_headers",
				Label:       "Redacted Headers",
				Type:        "string",
				Default:     defaultRedactHeaders,
				Description: "Comma-separated header names automatically redacted to [REDACTED] before persisting cassettes.",
				Advanced:    true,
			},
			{
				Key:         "allow_insecure_tls",
				Label:       "Skip Upstream TLS Verify",
				Type:        "bool",
				Default:     false,
				Description: "Allow forwarding to upstream HTTPS gateways with self-signed certificates.",
				Advanced:    true,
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

	mode := strings.ToLower(strings.TrimSpace(optString(opts.Options, "mode", replay.ModeAuto)))
	upstreamURL := strings.TrimSpace(optString(opts.Options, "upstream_url", ""))
	timeoutSec := clampInt(optInt(opts.Options, "upstream_timeout_sec", 120), 5, 600)
	redactRaw := optString(opts.Options, "redact_headers", defaultRedactHeaders)
	allowInsecureTLS := optBool(opts.Options, "allow_insecure_tls", false)

	var redactList []string
	for _, part := range strings.Split(redactRaw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			redactList = append(redactList, trimmed)
		}
	}

	cassetteDir := filepath.Join(opts.DataDir, "cassettes")
	proxySrv, err := replay.NewServer(replay.Config{
		UpstreamURL:      upstreamURL,
		CassetteDir:      cassetteDir,
		Mode:             mode,
		Timeout:          time.Duration(timeoutSec) * time.Second,
		RedactHeaders:    redactList,
		AllowEmptyUpAuto: true,
		AllowInsecureTLS: allowInsecureTLS,
	})
	if err != nil {
		return fmt.Errorf("init llmproxy: %w", err)
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig, "http/1.1"))

	srv := &http.Server{
		Handler:           proxySrv,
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

	stopCh := make(chan struct{})
	s.opts = opts
	s.proxy = proxySrv
	s.listener = ln
	s.server = srv
	s.startedAt = time.Now()
	s.conns.Store(0)
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		_ = srv.Serve(ln)
	}()
	go s.opsMeterLoop(proxySrv, stopCh)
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
	s.server = nil
	s.listener = nil
	s.proxy = nil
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
	return nil
}

// Addr returns the bound listener address.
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
	proxySrv := s.proxy
	startedAt := s.startedAt
	s.mu.Unlock()

	if proxySrv == nil {
		return core.ServiceMetrics{}
	}
	st := proxySrv.Stats()
	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}
	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      st.TotalOps,
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    st.ErrorCount,
		StorageBytes:  st.StorageBytes,
		ItemCount:     int64(st.Entries),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"mode":         st.Mode,
			"upstream_url": st.UpstreamURL,
			"hits":         st.Hits,
			"misses":       st.Misses,
			"recorded":     st.Recorded,
			"entries":      st.Entries,
		},
	}
}

func (s *Service) opsMeterLoop(proxySrv *replay.Server, stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := proxySrv.Stats().TotalOps
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			cur := proxySrv.Stats().TotalOps
			delta := cur - prev
			prev = cur
			if delta < 0 {
				delta = 0
			}
			s.opsPerSec.Store(uint64(delta) * 100)
		}
	}
}

func optString(opts map[string]any, key, def string) string {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func optInt(opts map[string]any, key string, def int) int {
	if opts == nil {
		return def
	}
	v, ok := opts[key]
	if !ok || v == nil {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return parsed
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
	switch b := v.(type) {
	case bool:
		return b
	case string:
		if parsed, err := strconv.ParseBool(strings.TrimSpace(b)); err == nil {
			return parsed
		}
	}
	return def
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
