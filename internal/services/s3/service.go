package s3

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

// runtimeState holds immutable configuration & store handles for a running Service instance.
// Access is guarded by Service.runMu so Start/Stop never race with ServeHTTP, Inspect, or Metrics.
type runtimeState struct {
	store     *Store
	opts      core.StartOptions
	accessKey string
	secretKey string
	region    string
	startedAt time.Time
}

func (rt *runtimeState) endpointHost() string {
	host := rt.opts.Host
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("%s:%d", host, rt.opts.Port)
}

// Service implements an ultra-lightweight, zero-CGO embedded S3-compatible object storage server.
type Service struct {
	mu       sync.Mutex   // serializes Start and Stop
	runMu    sync.RWMutex // guards rt and prevents Stop from closing store during in-flight requests/Inspect
	rt       *runtimeState
	listener net.Listener
	server   *http.Server
	running  atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64
	reqSeq     atomic.Uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted S3 Storage middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "s3",
		DisplayName: "S3 Storage",
		Category:    "storage",
		Engine:      "Local FS Blobs + Meta Index",
		Protocol:    "S3 HTTP XML",
		DefaultHost: "127.0.0.1",
		DefaultPort: 9000,
		Workbench:   "storage",
		Description: "Embedded S3-compatible object storage with streaming disk blobs, multipart uploads, and presigned URLs (accepts any credentials or anonymous requests).",
		Options: []core.OptionSpec{
			{
				Key:         "region",
				Label:       "Region",
				Type:        "string",
				Default:     "us-east-1",
				Description: "Default AWS region returned by GetBucketLocation and used when generating presigned URLs.",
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

	accessKey := optString(opts.Options, "access_key", "midbox")
	if accessKey == "" {
		accessKey = "midbox"
	}
	secretKey := optString(opts.Options, "secret_key", "midboxsecret")
	if secretKey == "" {
		secretKey = "midboxsecret"
	}
	region := optString(opts.Options, "region", "us-east-1")
	if region == "" {
		region = "us-east-1"
	}

	store, err := openStoreWithLogger(opts.DataDir, opts.Logger)
	if err != nil {
		return fmt.Errorf("open s3 store: %w", err)
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig, "http/1.1"))
	resolvedOpts := opts
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		resolvedOpts.Port = tcpAddr.Port
	}

	srv := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		ConnState: func(_ net.Conn, state http.ConnState) {
			switch state {
			case http.StateNew:
				s.conns.Add(1)
			case http.StateHijacked, http.StateClosed:
				s.conns.Add(-1)
			}
		},
	}

	rt := &runtimeState{
		store:     store,
		opts:      resolvedOpts,
		accessKey: accessKey,
		secretKey: secretKey,
		region:    region,
		startedAt: time.Now(),
	}

	s.runMu.Lock()
	s.rt = rt
	s.runMu.Unlock()

	s.listener = ln
	s.server = srv
	s.stopCh = make(chan struct{})
	s.running.Store(true)

	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			s.errorCount.Add(1)
		}
	}()
	go s.opsMeterLoop()

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.running.Swap(false) {
		return nil
	}
	close(s.stopCh)
	srv := s.server
	s.server = nil
	s.listener = nil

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

	// Wait for any in-flight Inspect/ServeHTTP/Metrics readers before closing the store.
	s.runMu.Lock()
	rt := s.rt
	s.rt = nil
	s.runMu.Unlock()

	if rt != nil && rt.store != nil {
		return rt.store.Close()
	}
	return nil
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.runMu.RLock()
	rt := s.rt
	var buckets int
	var objects, storageBytes int64
	var uploads int
	var uptime int64
	extra := map[string]any{}
	if rt != nil {
		if rt.store != nil {
			buckets, objects, storageBytes, uploads = rt.store.Stats()
		}
		if !rt.startedAt.IsZero() && s.running.Load() {
			uptime = int64(time.Since(rt.startedAt).Seconds())
		}
		extra = map[string]any{
			"buckets":                  buckets,
			"region":                   rt.region,
			"require_auth":             false,
			"access_key":               rt.accessKey,
			"active_multipart_uploads": uploads,
			"endpoint":                 "http://" + rt.endpointHost(),
		}
	}
	s.runMu.RUnlock()

	conns := s.conns.Load()
	if conns < 0 {
		conns = 0
	}
	return core.ServiceMetrics{
		Connections:   conns,
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     objects,
		UptimeSeconds: uptime,
		Extra:         extra,
	}
}

func (s *Service) opsMeterLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := s.totalOps.Load()
	for {
		select {
		case <-ticker.C:
			cur := s.totalOps.Load()
			diff := cur - prev
			prev = cur
			if diff < 0 {
				diff = 0
			}
			s.opsPerSec.Store(uint64(diff * 100))
		case <-s.stopCh:
			return
		}
	}
}

func (s *Service) nextRequestID() string {
	seq := s.reqSeq.Add(1)
	return fmt.Sprintf("mbx-%x-%06x", time.Now().UnixNano()&0xffffffff, seq)
}

func (s *Service) endpointHost() string {
	s.runMu.RLock()
	defer s.runMu.RUnlock()
	if s.rt == nil {
		return "127.0.0.1:9000"
	}
	return s.rt.endpointHost()
}
