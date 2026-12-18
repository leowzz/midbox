package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements a high-throughput embedded Redis server (RESP2 + in-memory + AOF).
type Service struct {
	mu           sync.Mutex
	listener     net.Listener
	store        *Store
	aof          *aofWriter
	opts         core.StartOptions
	logger       *core.ServiceLogger
	numDBs       int
	aofPath      string
	fsync        string
	luaTimeLimit time.Duration
	running      atomic.Bool

	aofRewriteMinBytes atomic.Int64
	aofRewritePct      atomic.Int64
	lastRewriteErrAt   atomic.Int64

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64 // float64 bits updated every second
	startedAt  time.Time

	connMu    sync.Mutex
	active    map[net.Conn]struct{}
	stopCh    chan struct{}
	svcCtx    context.Context
	svcCancel context.CancelFunc
	wg        sync.WaitGroup
}

// New creates a new unstarted Redis middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "redis",
		DisplayName: "Redis",
		Category:    "cache",
		Engine:      "Memory + SkipList + AOF",
		Protocol:    "RESP2",
		DefaultHost: "127.0.0.1",
		DefaultPort: 6379,
		Workbench:   "redis",
		Description: "In-memory KV, Hash, List, Set, SkipList ZSet, Pub/Sub & Lua scripting with sequential AOF persistence.",
		Options: []core.OptionSpec{
			{
				Key:         "aof",
				Label:       "AOF Persistence",
				Type:        "bool",
				Default:     true,
				Description: "Persist write commands sequentially to appendonly.aof.",
			},
			{
				Key:         "fsync",
				Label:       "AOF Fsync Policy",
				Type:        "select",
				Default:     "everysec",
				Choices:     []string{"everysec", "always", "no"},
				Description: "Balance durability vs throughput.",
			},
			{
				Key:         "aof_rewrite_min_mb",
				Label:       "AOF Rewrite Min Size (MiB)",
				Type:        "int",
				Default:     16,
				Description: "Minimum AOF size in MiB before triggering automatic background rewrite (0 disables auto-rewrite).",
			},
			{
				Key:         "aof_rewrite_percentage",
				Label:       "AOF Rewrite Growth (%)",
				Type:        "int",
				Default:     100,
				Description: "Trigger automatic AOF rewrite when AOF grows by this percentage over the base size (0 disables auto-rewrite).",
			},
			{
				Key:         "databases",
				Label:       "Databases",
				Type:        "int",
				Default:     16,
				Description: "Number of logical Redis databases (SELECT 0..N-1).",
			},
			{
				Key:         "lua_time_limit_ms",
				Label:       "Lua Timeout (ms)",
				Type:        "int",
				Default:     5000,
				Description: "Max execution time per Lua script (EVAL/EVALSHA) in milliseconds.",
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
	s.numDBs = optInt(opts.Options, "databases", 16)
	if s.numDBs < 1 || s.numDBs > 128 {
		s.numDBs = 16
	}
	enableAOF := optBool(opts.Options, "aof", true)
	s.fsync = optString(opts.Options, "fsync", "everysec")
	rewriteMinMB := optInt(opts.Options, "aof_rewrite_min_mb", 16)
	if rewriteMinMB < 0 {
		rewriteMinMB = 0
	} else if rewriteMinMB > 1024 {
		rewriteMinMB = 1024
	}
	rewritePct := optInt(opts.Options, "aof_rewrite_percentage", 100)
	if rewritePct < 0 {
		rewritePct = 0
	} else if rewritePct > 1000 {
		rewritePct = 1000
	}
	s.aofRewriteMinBytes.Store(int64(rewriteMinMB) * 1024 * 1024)
	s.aofRewritePct.Store(int64(rewritePct))
	s.lastRewriteErrAt.Store(0)

	luaLimitMs := optInt(opts.Options, "lua_time_limit_ms", 5000)
	if luaLimitMs < 50 {
		luaLimitMs = 5000
	}
	s.luaTimeLimit = time.Duration(luaLimitMs) * time.Millisecond

	var aof *aofWriter
	if enableAOF {
		s.aofPath = filepath.Join(opts.DataDir, "appendonly.aof")
		var err error
		aof, err = openAOF(s.aofPath, s.fsync)
		if err != nil {
			return err
		}
	}

	store := newStoreWithLuaLimit(s.numDBs, aof, s.luaTimeLimit)
	store.logger = opts.Logger
	if aof != nil {
		replayStart := time.Now()
		replayDB := 0
		replayedCmds := 0
		if err := aof.Replay(func(args []string) {
			replayedCmds++
			if len(args) == 2 && strings.EqualFold(args[0], "SELECT") {
				if idx, err := strconv.Atoi(args[1]); err == nil && idx >= 0 && idx < s.numDBs {
					replayDB = idx
				}
				return
			}
			store.Execute(replayDB, args, false)
		}); err != nil {
			store.Close()
			_ = aof.Close()
			return fmt.Errorf("replay redis aof: %w", err)
		}
		if replayedCmds > 0 {
			s.logger.Info("aof.replayed", fmt.Sprintf("replayed %d AOF commands", replayedCmds), map[string]any{
				"commands":    replayedCmds,
				"size_bytes":  aof.Size(),
				"duration_ms": time.Since(replayStart).Milliseconds(),
			})
		}
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		store.Close()
		if aof != nil {
			_ = aof.Close()
		}
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig))

	s.aof = aof
	s.store = store
	s.listener = ln
	store.configFn = s.runtimeConfig
	s.startedAt = time.Now()
	s.stopCh = make(chan struct{})
	s.svcCtx, s.svcCancel = context.WithCancel(context.Background())
	s.running.Store(true)

	s.wg.Add(2)
	go s.acceptLoop()
	go s.opsMeterLoop()

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running.Swap(false) {
		s.mu.Unlock()
		return nil
	}
	close(s.stopCh)
	if s.svcCancel != nil {
		s.svcCancel()
	}
	ln := s.listener
	store := s.store
	aof := s.aof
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
	if aof != nil {
		return aof.Close()
	}
	return nil
}

func (s *Service) runtimeConfig() map[string]string {
	appendOnly := "no"
	if s.aof != nil {
		appendOnly = "yes"
	}
	fsync := s.fsync
	if fsync == "" {
		fsync = "everysec"
	}
	port := s.opts.Port
	if port == 0 && s.listener != nil {
		if ta, ok := s.listener.Addr().(*net.TCPAddr); ok {
			port = ta.Port
		}
	}
	return map[string]string{
		"appendonly":                  appendOnly,
		"appendfsync":                 fsync,
		"save":                        "",
		"databases":                   strconv.Itoa(s.numDBs),
		"auto-aof-rewrite-min-size":   strconv.FormatInt(s.aofRewriteMinBytes.Load(), 10),
		"auto-aof-rewrite-percentage": strconv.FormatInt(s.aofRewritePct.Load(), 10),
		"lua-time-limit":              strconv.FormatInt(s.luaTimeLimit.Milliseconds(), 10),
		"maxmemory":                   "0",
		"maxmemory-policy":            "noeviction",
		"bind":                        s.opts.Host,
		"port":                        strconv.Itoa(port),
		"dir":                         s.opts.DataDir,
		"appendfilename":              "appendonly.aof",
		"requirepass":                 "",
	}
}

func (s *Service) Metrics() core.ServiceMetrics {
	var (
		storageBytes int64
		aofBaseBytes int64
		aofRewriting bool
		rewriteCount int64
	)
	if s.aof != nil {
		st := s.aof.Stats()
		storageBytes = st.FileSize
		aofBaseBytes = st.BaseSize
		aofRewriting = st.Rewriting
		rewriteCount = st.RewriteCount
	}
	var keys int64
	if s.store != nil {
		keys = s.store.TotalKeys()
	}
	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     keys,
		UptimeSeconds: int64(time.Since(s.startedAt).Seconds()),
		Extra: map[string]any{
			"aof_enabled":       s.aof != nil,
			"aof_fsync":         s.fsync,
			"aof_base_bytes":    aofBaseBytes,
			"aof_rewriting":     aofRewriting,
			"aof_rewrite_count": rewriteCount,
			"databases":         s.numDBs,
		},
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
			s.maybeTriggerAutoRewrite()
		case <-s.stopCh:
			return
		}
	}
}

func (s *Service) maybeTriggerAutoRewrite() {
	if s.aof == nil || s.store == nil || !s.running.Load() {
		return
	}
	minBytes := s.aofRewriteMinBytes.Load()
	pct := int(s.aofRewritePct.Load())
	if minBytes <= 0 || pct <= 0 {
		return
	}
	if lastErr := s.lastRewriteErrAt.Load(); lastErr > 0 && time.Since(time.Unix(0, lastErr)) < 5*time.Second {
		return
	}
	if !s.aof.ShouldAutoRewrite(minBytes, pct) {
		return
	}
	_ = s.store.startBackgroundRewrite("auto", func(err error) {
		if err != nil {
			s.lastRewriteErrAt.Store(time.Now().UnixNano())
		}
	})
}

func (s *Service) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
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
		s.active[conn] = struct{}{}
		s.connMu.Unlock()
		s.conns.Add(1)
		s.wg.Add(1)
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
