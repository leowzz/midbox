package mongo

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded zero-CGO MongoDB wire protocol server (OP_MSG / OP_QUERY + BSON + WAL).
type Service struct {
	mu        sync.RWMutex
	listener  net.Listener
	store     *Store
	wal       *WAL
	opts      core.StartOptions
	logger    *core.ServiceLogger
	defaultDB string
	fsync     string
	maxBsonMB int
	running   atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64 // float64*100 updated every second
	reqSeq     atomic.Int32
	startedAt  time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

type runtimeState struct {
	running   bool
	store     *Store
	wal       *WAL
	opts      core.StartOptions
	logger    *core.ServiceLogger
	defaultDB string
	fsync     string
	maxBsonMB int
	startedAt time.Time
}

func (s *Service) snapshotRuntime() runtimeState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return runtimeState{
		running:   s.running.Load(),
		store:     s.store,
		wal:       s.wal,
		opts:      s.opts,
		logger:    s.logger,
		defaultDB: s.defaultDB,
		fsync:     s.fsync,
		maxBsonMB: s.maxBsonMB,
		startedAt: s.startedAt,
	}
}

// acquireRuntime snapshots runtime state and registers an active waiter on s.wg
// while holding s.mu.RLock so Stop() cannot close the WAL until the caller finishes.
func (s *Service) acquireRuntime() (runtimeState, func(), bool) {
	s.mu.RLock()
	if !s.running.Load() || s.store == nil {
		s.mu.RUnlock()
		return runtimeState{}, nil, false
	}
	rt := runtimeState{
		running:   true,
		store:     s.store,
		wal:       s.wal,
		opts:      s.opts,
		logger:    s.logger,
		defaultDB: s.defaultDB,
		fsync:     s.fsync,
		maxBsonMB: s.maxBsonMB,
		startedAt: s.startedAt,
	}
	s.wg.Add(1)
	s.mu.RUnlock()
	return rt, s.wg.Done, true
}

// New creates a new unstarted MongoDB middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "mongo",
		DisplayName: "MongoDB",
		Category:    "database",
		Engine:      "BSON Indexed Store + WAL",
		Protocol:    "OP_MSG / BSON",
		DefaultHost: "127.0.0.1",
		DefaultPort: 27017,
		Workbench:   "document",
		Description: "Zero-CGO embedded MongoDB wire server with BSON codec, secondary indexes, aggregation pipeline & WAL persistence.",
		Options: []core.OptionSpec{
			{
				Key:         "default_db",
				Label:       "Default Database",
				Type:        "string",
				Default:     "test",
				Description: "Default database selected in the console and fallback commands.",
			},
			{
				Key:         "fsync",
				Label:       "WAL Fsync Policy",
				Type:        "select",
				Default:     "everysec",
				Choices:     []string{"everysec", "always", "no"},
				Description: "Durability vs write throughput trade-off for mongo.wal.",
			},
			{
				Key:         "max_bson_mb",
				Label:       "Max BSON Size (MB)",
				Type:        "int",
				Default:     16,
				Description: "Maximum BSON document size advertised to drivers (MB).",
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
	s.logger = opts.Logger
	s.defaultDB = optString(opts.Options, "default_db", "test")
	if s.defaultDB == "" {
		s.defaultDB = "test"
	}
	s.fsync = optString(opts.Options, "fsync", "everysec")
	s.maxBsonMB = optInt(opts.Options, "max_bson_mb", 16)
	if s.maxBsonMB < 1 || s.maxBsonMB > 128 {
		s.maxBsonMB = 16
	}

	var wal *WAL
	if opts.DataDir != "" {
		var err error
		wal, err = openWAL(opts.DataDir, s.fsync)
		if err != nil {
			return err
		}
	}

	store := newStore(wal)
	store.logger = opts.Logger
	if err := store.Recover(); err != nil {
		if wal != nil {
			_ = wal.Close()
		}
		return fmt.Errorf("recover mongo store: %w", err)
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		if wal != nil {
			_ = wal.Close()
		}
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig))

	s.wal = wal
	s.store = store
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = make(chan struct{})
	s.running.Store(true)

	ttlTickMs := optInt(opts.Options, "ttl_interval_ms", 1000)
	if ttlTickMs <= 0 {
		ttlTickMs = 1000
	}
	store.StartTTLReaper(time.Duration(ttlTickMs) * time.Millisecond)

	s.wg.Add(2)
	go s.acceptLoop()
	go s.backgroundLoop()

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running.Swap(false) {
		s.mu.Unlock()
		return nil
	}
	close(s.stopCh)
	ln := s.listener
	store := s.store
	wal := s.wal
	s.listener = nil
	s.store = nil
	s.wal = nil
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}

	s.connMu.Lock()
	for c := range s.active {
		_ = c.Close()
	}
	s.connMu.Unlock()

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
		store.Close()
	}
	if wal != nil {
		return wal.Close()
	}
	return nil
}

// Addr returns the bound TCP address (useful in tests when port 0 is passed).
func (s *Service) Addr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener == nil {
		return fmt.Sprintf("%s:%d", s.opts.Host, s.opts.Port)
	}
	return s.listener.Addr().String()
}

func (s *Service) Metrics() core.ServiceMetrics {
	rt := s.snapshotRuntime()
	var storageBytes int64
	if rt.wal != nil {
		storageBytes = rt.wal.Size()
	}
	var st StoreStats
	if rt.store != nil {
		st = rt.store.Stats()
		if storageBytes == 0 {
			storageBytes = st.DataBytes
		}
	}
	var uptime int64
	if !rt.startedAt.IsZero() && rt.running {
		uptime = int64(time.Since(rt.startedAt).Seconds())
	}
	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     st.Documents,
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"databases":   st.Databases,
			"collections": st.Collections,
			"indexes":     st.Indexes,
			"default_db":  rt.defaultDB,
			"fsync":       rt.fsync,
			"max_bson_mb": rt.maxBsonMB,
		},
	}
}

func (s *Service) backgroundLoop() {
	defer s.wg.Done()
	rt := s.snapshotRuntime()
	store := rt.store
	meterTicker := time.NewTicker(time.Second)
	sweepTicker := time.NewTicker(time.Minute)
	defer meterTicker.Stop()
	defer sweepTicker.Stop()

	prev := s.totalOps.Load()
	for {
		select {
		case <-meterTicker.C:
			cur := s.totalOps.Load()
			diff := cur - prev
			prev = cur
			if diff < 0 {
				diff = 0
			}
			s.opsPerSec.Store(uint64(diff * 100))
		case <-sweepTicker.C:
			if store != nil {
				store.cursors.Sweep(10 * time.Minute)
				if rt.wal != nil && rt.wal.ShouldCompact() {
					_ = store.Compact()
				}
			}
		case <-s.stopCh:
			return
		}
	}
}

func (s *Service) acceptLoop() {
	defer s.wg.Done()
	s.mu.RLock()
	ln := s.listener
	s.mu.RUnlock()
	if ln == nil {
		return
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			if !s.running.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		s.connMu.Lock()
		if !s.running.Load() {
			s.connMu.Unlock()
			_ = conn.Close()
			return
		}
		s.active[conn] = struct{}{}
		s.wg.Add(1)
		s.connMu.Unlock()
		s.conns.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.connMu.Lock()
				delete(s.active, c)
				s.connMu.Unlock()
				s.conns.Add(-1)
				_ = c.Close()
			}()
			s.handleConn(c)
		}(conn)
	}
}

func (s *Service) handleConn(conn net.Conn) {
	rt := s.snapshotRuntime()
	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)
	maxWireBytes := rt.maxBsonMB*3*1024*1024 + 16384
	remoteAddr := conn.RemoteAddr().String()

	for {
		req, err := ReadWireRequest(reader, maxWireBytes)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && s.running.Load() {
				s.errorCount.Add(1)
			}
			return
		}

		s.totalOps.Add(1)
		respDoc, ok := s.executeCommandWithRuntime(rt, req.DB, req.Body, remoteAddr)
		if !ok {
			s.errorCount.Add(1)
		}

		if req.MoreToCome {
			continue
		}

		respID := s.reqSeq.Add(1)
		var frame []byte
		if req.IsLegacy {
			frame, err = EncodeOpReplyResponse(respID, req.Header.RequestID, respDoc)
		} else {
			frame, err = EncodeOpMsgResponse(respID, req.Header.RequestID, respDoc)
		}
		if err != nil {
			s.errorCount.Add(1)
			return
		}

		if _, err := writer.Write(frame); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
	}
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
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
	if !ok {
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
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}
