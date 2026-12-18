package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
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
	mu       sync.Mutex
	listener net.Listener
	store    *Store
	aof      *aofWriter
	opts     core.StartOptions
	logger   *core.ServiceLogger
	numDBs   int
	aofPath  string
	fsync    string
	running  atomic.Bool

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

	var aof *aofWriter
	if enableAOF {
		s.aofPath = filepath.Join(opts.DataDir, "appendonly.aof")
		var err error
		aof, err = openAOF(s.aofPath, s.fsync)
		if err != nil {
			return err
		}
	}

	store := newStoreWithLuaLimit(s.numDBs, aof, time.Duration(luaLimitMs)*time.Millisecond)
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

func (s *Service) handleConn(conn net.Conn) {
	reader := bufio.NewReaderSize(conn, 32*1024)
	writer := bufio.NewWriterSize(conn, 32*1024)
	var writeMu sync.Mutex
	var remoteAddr string
	if addr := conn.RemoteAddr(); addr != nil {
		remoteAddr = addr.String()
	}

	dbIdx := 0
	clientName := ""
	inTx := false
	var txQueue [][]string
	var watches []watchedKey

	var sub *subscriber
	var subStop chan struct{}

	cleanupSub := func() {
		if sub != nil {
			s.store.unsubscribeEverything(sub)
			if subStop != nil {
				close(subStop)
				subStop = nil
			}
			sub = nil
		}
	}
	defer cleanupSub()

	writeReply := func(rep Reply, forceFlush bool) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		if err := rep.WriteTo(writer); err != nil {
			return err
		}
		if forceFlush || reader.Buffered() == 0 {
			return writer.Flush()
		}
		return nil
	}

	ensureSub := func() {
		if sub != nil {
			return
		}
		sub = s.store.newSubscriber()
		subStop = make(chan struct{})
		go func(localSub *subscriber, stop <-chan struct{}) {
			for {
				select {
				case msg := <-localSub.ch:
					var frame Reply
					if msg.Pattern != "" {
						frame = ArrayReply([]Reply{
							BulkString("pmessage"),
							BulkString(msg.Pattern),
							BulkString(msg.Channel),
							BulkString(msg.Payload),
						})
					} else {
						frame = ArrayReply([]Reply{
							BulkString("message"),
							BulkString(msg.Channel),
							BulkString(msg.Payload),
						})
					}
					if err := writeReply(frame, true); err != nil {
						return
					}
				case <-stop:
					return
				}
			}
		}(sub, subStop)
	}

	for {
		args, err := ReadCommand(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && s.running.Load() {
				s.errorCount.Add(1)
				_ = writeReply(ErrorReply(err.Error()), true)
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		cmd := strings.ToUpper(args[0])
		s.totalOps.Add(1)

		if cmd == "QUIT" {
			_ = writeReply(replyOK, true)
			return
		}

		if cmd == "AUTH" {
			if len(args) < 2 || len(args) > 3 {
				s.logger.WarnLimited("auth.failed", "redis AUTH failed: wrong number of arguments", map[string]any{
					"remote_addr": remoteAddr,
				})
				_ = writeReply(wrongArgs("auth"), false)
				continue
			}
			// MidBox dev mode enforces no authentication: accept any username/password.
			_ = writeReply(replyOK, false)
			continue
		}

		if cmd == "HELLO" {
			if len(args) >= 2 {
				protoVer, err := strconv.Atoi(args[1])
				if err != nil {
					s.errorCount.Add(1)
					_ = writeReply(ErrorReply("ERR Protocol version is not an integer or out of range"), false)
					continue
				}
				if protoVer != 2 {
					s.errorCount.Add(1)
					_ = writeReply(ErrorReply("NOPROTO unsupported protocol version"), false)
					continue
				}
			}
			authErr := false
			for i := 2; i < len(args); {
				opt := strings.ToUpper(args[i])
				switch opt {
				case "AUTH":
					if i+2 >= len(args) {
						authErr = true
						s.logger.WarnLimited("auth.failed", "redis HELLO AUTH failed: syntax error", map[string]any{
							"remote_addr": remoteAddr,
						})
						_ = writeReply(ErrorReply("ERR Syntax error in HELLO option 'AUTH'"), false)
						break
					}
					// MidBox dev mode enforces no authentication: accept any credentials.
					i += 3
				case "SETNAME":
					if i+1 >= len(args) {
						authErr = true
						_ = writeReply(ErrorReply("ERR Syntax error in HELLO option 'SETNAME'"), false)
						break
					}
					clientName = args[i+1]
					i += 2
				default:
					i++
				}
				if authErr {
					break
				}
			}
			if authErr {
				continue
			}
			// Return RESP2 handshake map encoded as flat array for RESP2 clients.
			rep := ArrayReply([]Reply{
				BulkString("server"), BulkString("midbox-redis"),
				BulkString("version"), BulkString("7.2.0"),
				BulkString("proto"), IntReply(2),
				BulkString("mode"), BulkString("standalone"),
			})
			_ = writeReply(rep, false)
			continue
		}

		// Connection-scoped commands
		switch cmd {
		case "SELECT":
			if inTx {
				break
			}
			if len(args) != 2 {
				_ = writeReply(wrongArgs("select"), false)
				continue
			}
			idx, err := strconv.Atoi(args[1])
			if err != nil || idx < 0 || idx >= s.numDBs {
				_ = writeReply(ErrorReply("ERR DB index is out of range"), false)
				continue
			}
			dbIdx = idx
			_ = writeReply(replyOK, false)
			continue
		case "CLIENT":
			rep := handleClientCmd(args[1:], &clientName)
			_ = writeReply(rep, false)
			continue
		case "INFO":
			_ = writeReply(BulkString(s.buildInfo()), false)
			continue
		case "WATCH":
			if inTx {
				s.errorCount.Add(1)
				_ = writeReply(ErrorReply("ERR WATCH inside MULTI is not allowed"), false)
				continue
			}
			if len(args) < 2 {
				_ = writeReply(wrongArgs("watch"), false)
				continue
			}
			snaps := s.store.watchKeys(dbIdx, args[1:])
			for _, snap := range snaps {
				already := false
				for _, w := range watches {
					if w.db == snap.db && w.key == snap.key {
						already = true
						break
					}
				}
				if !already {
					watches = append(watches, snap)
				}
			}
			_ = writeReply(replyOK, false)
			continue
		case "UNWATCH":
			if inTx {
				break
			}
			watches = watches[:0]
			_ = writeReply(replyOK, false)
			continue
		case "MULTI":
			if inTx {
				_ = writeReply(ErrorReply("ERR MULTI calls can not be nested"), false)
				continue
			}
			inTx = true
			txQueue = txQueue[:0]
			_ = writeReply(replyOK, false)
			continue
		case "DISCARD":
			if !inTx {
				_ = writeReply(ErrorReply("ERR DISCARD without MULTI"), false)
				continue
			}
			inTx = false
			txQueue = txQueue[:0]
			watches = watches[:0]
			_ = writeReply(replyOK, false)
			continue
		case "EXEC":
			if !inTx {
				_ = writeReply(ErrorReply("ERR EXEC without MULTI"), false)
				continue
			}
			inTx = false
			var rep Reply
			rep, dbIdx = s.store.execTransaction(dbIdx, watches, txQueue, true)
			txQueue = txQueue[:0]
			watches = watches[:0]
			_ = writeReply(rep, false)
			continue
		case "SUBSCRIBE":
			if len(args) < 2 {
				_ = writeReply(wrongArgs("subscribe"), true)
				continue
			}
			ensureSub()
			for _, ch := range args[1:] {
				n := s.store.subscribe(sub, ch)
				_ = writeReply(ArrayReply([]Reply{
					BulkString("subscribe"),
					BulkString(ch),
					IntReply(int64(n)),
				}), true)
			}
			continue
		case "UNSUBSCRIBE":
			if sub == nil {
				_ = writeReply(ArrayReply([]Reply{BulkString("unsubscribe"), NullBulk(), IntReply(0)}), true)
				continue
			}
			targets := args[1:]
			if len(targets) == 0 {
				removed, remaining := s.store.unsubscribeAllChannels(sub)
				if len(removed) == 0 {
					_ = writeReply(ArrayReply([]Reply{BulkString("unsubscribe"), NullBulk(), IntReply(int64(remaining))}), true)
				} else {
					for i, ch := range removed {
						_ = writeReply(ArrayReply([]Reply{
							BulkString("unsubscribe"),
							BulkString(ch),
							IntReply(int64(remaining + len(removed) - 1 - i)),
						}), true)
					}
				}
				if remaining == 0 {
					cleanupSub()
				}
			} else {
				var remaining int
				for _, ch := range targets {
					remaining = s.store.unsubscribe(sub, ch)
					_ = writeReply(ArrayReply([]Reply{
						BulkString("unsubscribe"),
						BulkString(ch),
						IntReply(int64(remaining)),
					}), true)
				}
				if remaining == 0 {
					cleanupSub()
				}
			}
			continue
		case "PSUBSCRIBE":
			if len(args) < 2 {
				_ = writeReply(wrongArgs("psubscribe"), true)
				continue
			}
			ensureSub()
			for _, pat := range args[1:] {
				n := s.store.psubscribe(sub, pat)
				_ = writeReply(ArrayReply([]Reply{
					BulkString("psubscribe"),
					BulkString(pat),
					IntReply(int64(n)),
				}), true)
			}
			continue
		case "PUNSUBSCRIBE":
			if sub == nil {
				_ = writeReply(ArrayReply([]Reply{BulkString("punsubscribe"), NullBulk(), IntReply(0)}), true)
				continue
			}
			targets := args[1:]
			if len(targets) == 0 {
				removed, remaining := s.store.punsubscribeAll(sub)
				if len(removed) == 0 {
					_ = writeReply(ArrayReply([]Reply{BulkString("punsubscribe"), NullBulk(), IntReply(int64(remaining))}), true)
				} else {
					for i, pat := range removed {
						_ = writeReply(ArrayReply([]Reply{
							BulkString("punsubscribe"),
							BulkString(pat),
							IntReply(int64(remaining + len(removed) - 1 - i)),
						}), true)
					}
				}
				if remaining == 0 {
					cleanupSub()
				}
			} else {
				var remaining int
				for _, pat := range targets {
					remaining = s.store.punsubscribe(sub, pat)
					_ = writeReply(ArrayReply([]Reply{
						BulkString("punsubscribe"),
						BulkString(pat),
						IntReply(int64(remaining)),
					}), true)
				}
				if remaining == 0 {
					cleanupSub()
				}
			}
			continue
		}

		if inTx {
			cp := make([]string, len(args))
			copy(cp, args)
			txQueue = append(txQueue, cp)
			_ = writeReply(SimpleString("QUEUED"), false)
			continue
		}

		var rep Reply
		if isBlockingCommand(args) {
			var disconnected bool
			rep, disconnected = s.execBlockingOnConn(conn, reader, dbIdx, args)
			if disconnected {
				return
			}
		} else {
			rep = s.store.Execute(dbIdx, args, true)
		}
		if rep.Type == ReplyError {
			s.errorCount.Add(1)
		}
		if err := writeReply(rep, false); err != nil {
			return
		}
	}
}

// execBlockingOnConn runs a blocking command while watching for peer disconnect or service shutdown.
// While the peek goroutine is active, the caller does not touch reader, preserving bufio.Reader safety.
func (s *Service) execBlockingOnConn(conn net.Conn, reader *bufio.Reader, dbIdx int, args []string) (Reply, bool) {
	baseCtx := s.svcCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	waitCtx, cancelWait := context.WithCancel(baseCtx)
	defer cancelWait()

	var peekDone chan struct{}
	var peerClosed atomic.Bool
	if reader.Buffered() == 0 {
		peekDone = make(chan struct{})
		go func() {
			defer close(peekDone)
			_, err := reader.Peek(1)
			if err == nil {
				// Client pipelined another command; keep buffered bytes intact.
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// Expected wakeup from SetReadDeadline below when blocking command completes.
				return
			}
			peerClosed.Store(true)
			cancelWait()
		}()
	}

	rep := s.store.ExecuteBlocking(waitCtx, dbIdx, args, true)

	if peekDone != nil {
		_ = conn.SetReadDeadline(time.Unix(1, 0))
		<-peekDone
		_ = conn.SetReadDeadline(time.Time{})
	}
	return rep, peerClosed.Load() || baseCtx.Err() != nil
}

func handleClientCmd(args []string, clientName *string) Reply {
	if len(args) == 0 {
		return wrongArgs("client")
	}
	switch strings.ToUpper(args[0]) {
	case "SETNAME":
		if len(args) != 2 {
			return wrongArgs("client|setname")
		}
		*clientName = args[1]
		return replyOK
	case "GETNAME":
		if *clientName == "" {
			return NullBulk()
		}
		return BulkString(*clientName)
	case "ID":
		return IntReply(1)
	case "SETINFO":
		return replyOK
	default:
		return replyOK
	}
}

func (s *Service) buildInfo() string {
	m := s.Metrics()
	var sb strings.Builder
	sb.WriteString("# Server\r\n")
	sb.WriteString("redis_version:7.2.0-midbox\r\n")
	sb.WriteString("redis_mode:standalone\r\n")
	sb.WriteString(fmt.Sprintf("tcp_port:%d\r\n", s.opts.Port))
	sb.WriteString(fmt.Sprintf("uptime_in_seconds:%d\r\n", m.UptimeSeconds))
	sb.WriteString("\r\n# Clients\r\n")
	sb.WriteString(fmt.Sprintf("connected_clients:%d\r\n", m.Connections))
	sb.WriteString("\r\n# Stats\r\n")
	sb.WriteString(fmt.Sprintf("total_commands_processed:%d\r\n", m.TotalOps))
	sb.WriteString(fmt.Sprintf("instantaneous_ops_per_sec:%.0f\r\n", m.OpsPerSec))
	sb.WriteString("\r\n# Persistence\r\n")
	if s.aof != nil {
		st := s.aof.Stats()
		sb.WriteString("aof_enabled:1\r\n")
		if st.Rewriting {
			sb.WriteString("aof_rewrite_in_progress:1\r\n")
		} else {
			sb.WriteString("aof_rewrite_in_progress:0\r\n")
		}
		sb.WriteString(fmt.Sprintf("aof_current_size:%d\r\n", st.FileSize))
		sb.WriteString(fmt.Sprintf("aof_base_size:%d\r\n", st.BaseSize))
	} else {
		sb.WriteString("aof_enabled:0\r\n")
	}
	sb.WriteString("\r\n# Keyspace\r\n")
	for i := 0; i < s.numDBs; i++ {
		if keys, expires := s.store.DBStats(i); keys > 0 {
			sb.WriteString(fmt.Sprintf("db%d:keys=%d,expires=%d\r\n", i, keys, expires))
		}
	}
	return sb.String()
}

// Inspect implements core.Inspector so the unified web console can browse keys, run CLI commands, and compact AOF.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	if !s.running.Load() || s.store == nil {
		return nil, fmt.Errorf("redis service is not running")
	}
	dbIdx := optInt(params, "db", 0)
	if dbIdx < 0 || dbIdx >= s.numDBs {
		dbIdx = 0
	}

	switch action {
	case "keys":
		pattern := optString(params, "pattern", "*")
		limit := optInt(params, "limit", 200)
		items, total := s.store.BrowseKeys(dbIdx, pattern, limit)
		return map[string]any{
			"db":      dbIdx,
			"pattern": pattern,
			"total":   total,
			"keys":    items,
		}, nil
	case "get":
		key := optString(params, "key", "")
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		detail, ok := s.store.InspectKey(dbIdx, key)
		if !ok {
			return nil, fmt.Errorf("key %q not found", key)
		}
		return detail, nil
	case "set":
		key := optString(params, "key", "")
		val := optString(params, "value", "")
		ttl := optInt(params, "ttl", 0)
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		args := []string{"SET", key, val}
		if ttl > 0 {
			args = append(args, "EX", strconv.Itoa(ttl))
		}
		rep := s.store.Execute(dbIdx, args, true)
		return map[string]any{"reply": rep.ToJSON()}, nil
	case "del":
		key := optString(params, "key", "")
		if key == "" {
			return nil, fmt.Errorf("missing key")
		}
		rep := s.store.Execute(dbIdx, []string{"DEL", key}, true)
		return map[string]any{"deleted": rep.Int}, nil
	case "exec":
		cmdLine := optString(params, "command", "")
		args, err := parseInlineCommand(cmdLine)
		if err != nil {
			return nil, err
		}
		if len(args) == 0 {
			return nil, fmt.Errorf("empty command")
		}
		start := time.Now()
		var rep Reply
		switch strings.ToUpper(args[0]) {
		case "INFO":
			rep = BulkString(s.buildInfo())
		case "CLIENT":
			var cliName string
			rep = handleClientCmd(args[1:], &cliName)
		default:
			rep = s.store.Execute(dbIdx, args, true)
		}
		s.totalOps.Add(1)
		return map[string]any{
			"command":    cmdLine,
			"reply":      rep.ToJSON(),
			"type":       string(rep.Type),
			"elapsed_us": time.Since(start).Microseconds(),
		}, nil
	case "rewrite", "rewrite_aof":
		if s.aof == nil {
			return map[string]any{"status": "aof disabled"}, nil
		}
		if err := s.store.RewriteAOFSync(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"status": "ok", "size_bytes": s.aof.Size()}, nil
	case "demo":
		s.seedDemoData(dbIdx)
		return map[string]any{"status": "seeded", "total_keys": s.store.DBSize(dbIdx)}, nil
	default:
		return nil, fmt.Errorf("unsupported redis inspect action %q", action)
	}
}

func (s *Service) seedDemoData(dbIdx int) {
	cmds := [][]string{
		{"SET", "app:version", "midbox-0.1.0"},
		{"SET", "session:leo", `{"role":"admin","theme":"dark"}`, "EX", "3600"},
		{"HSET", "user:1001", "name", "Leo", "plan", "pro", "region", "cn-hangzhou"},
		{"HSET", "user:1002", "name", "Alice", "plan", "starter", "region", "us-west"},
		{"RPUSH", "queue:webhooks", "evt_order_paid", "evt_user_signup", "evt_invoice_sent"},
		{"SADD", "tags:featured", "go", "single-binary", "redis", "embedded"},
		{"ZADD", "leaderboard:latency", "0.18", "redis", "0.42", "pebble", "1.25", "sqlite", "4.80", "bleve"},
	}
	for _, c := range cmds {
		s.store.Execute(dbIdx, c, true)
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
