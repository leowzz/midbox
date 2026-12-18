package kafka

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const maxFrameBytes = 64 * 1024 * 1024 // 64 MiB safety cap per Kafka wire request

// Service implements an ultra-lightweight, zero-CGO embedded Kafka broker over TCP (:9092).
type Service struct {
	lifecycleMu sync.RWMutex // guards logs/groups/config lifetime across Start/Stop/Inspect/Metrics
	mu          sync.Mutex
	listener    net.Listener
	logs        *LogManager
	groups      *GroupCoordinator
	opts        core.StartOptions
	logger      *core.ServiceLogger

	numPartitions    int
	autoCreateTopics bool
	retentionMB      int
	retentionMs      int64
	fsync            string

	running    atomic.Bool
	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64
	startedAt  time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates an unstarted Kafka middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "kafka",
		DisplayName: "Kafka",
		Category:    "queue",
		Engine:      "Segmented Append-Only Log",
		Protocol:    "Kafka Wire",
		DefaultHost: "127.0.0.1",
		DefaultPort: 9092,
		Workbench:   "stream",
		Description: "Embedded Apache Kafka-compatible broker with segmented append-only log, sparse offset index, and consumer groups.",
		Options: []core.OptionSpec{
			{
				Key:         "num_partitions",
				Label:       "Default Partitions",
				Type:        "int",
				Default:     3,
				Description: "Default partition count for newly created topics.",
			},
			{
				Key:         "auto_create_topics",
				Label:       "Auto-Create Topics",
				Type:        "bool",
				Default:     true,
				Description: "Automatically create topics on first Metadata or Produce request.",
			},
			{
				Key:         "retention_mb",
				Label:       "Retention Budget (MB)",
				Type:        "int",
				Default:     256,
				Description: "Maximum total log size across partitions before old closed segments are truncated.",
			},
			{
				Key:         "retention_ms",
				Label:       "Retention Time (ms)",
				Type:        "int",
				Default:     0,
				Description: "Maximum age in milliseconds for sealed log segments before eviction (0 = disabled / size-only).",
			},
			{
				Key:         "fsync",
				Label:       "Fsync Policy",
				Type:        "select",
				Default:     "everysec",
				Choices:     []string{"none", "everysec", "always"},
				Description: "Durability vs write throughput trade-off for partition segments.",
			},
		},
	}
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.logger = opts.Logger
	s.numPartitions = optInt(opts.Options, "num_partitions", 3)
	if s.numPartitions < 1 || s.numPartitions > 256 {
		s.numPartitions = 3
	}
	s.autoCreateTopics = optBool(opts.Options, "auto_create_topics", true)
	s.retentionMB = optInt(opts.Options, "retention_mb", 256)
	if s.retentionMB < 1 {
		s.retentionMB = 256
	}
	s.retentionMs = optInt64(opts.Options, "retention_ms", 0)
	if s.retentionMs < 0 {
		s.retentionMs = 0
	}
	s.fsync = optString(opts.Options, "fsync", "everysec")
	switch s.fsync {
	case "none", "everysec", "always":
	default:
		s.fsync = "everysec"
	}

	logs, err := newLogManager(opts.DataDir, s.numPartitions, s.autoCreateTopics, s.retentionMB, s.retentionMs, s.fsync)
	if err != nil {
		return fmt.Errorf("open kafka log manager: %w", err)
	}
	logs.logger = opts.Logger
	groups, err := newGroupCoordinator(opts.DataDir)
	if err != nil {
		_ = logs.Close()
		return fmt.Errorf("open kafka group coordinator: %w", err)
	}
	groups.logger = opts.Logger

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = logs.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig))
	// Resolve ephemeral port if Port == 0 (useful for tests).
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		s.opts.Port = tcpAddr.Port
	}

	stopCh := make(chan struct{})
	s.logs = logs
	s.groups = groups
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(3)
	go s.acceptLoop(ln)
	go s.opsMeterLoop(stopCh)
	go s.maintenanceLoop(stopCh)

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
	s.listener = nil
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

	s.lifecycleMu.Lock()
	logs := s.logs
	s.logs = nil
	s.groups = nil
	s.lifecycleMu.Unlock()

	if logs != nil {
		return logs.Close()
	}
	return nil
}

// Addr returns the actual bound TCP address (useful when started with Port: 0 in tests).
func (s *Service) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return fmt.Sprintf("%s:%d", s.opts.Host, s.opts.Port)
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	return s.metricsLocked()
}

func (s *Service) metricsLocked() core.ServiceMetrics {
	logs := s.logs
	groups := s.groups
	startedAt := s.startedAt
	fsync := s.fsync
	retentionMB := s.retentionMB
	retentionMs := s.retentionMs
	autoCreate := s.autoCreateTopics
	running := s.running.Load()

	var topics, partitions int
	var msgs, storage int64
	if running && logs != nil {
		topics, partitions, msgs, storage = logs.Stats()
	}
	var groupCount int
	if running && groups != nil {
		groupCount = groups.GroupCount()
	}
	var uptime int64
	if running && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}
	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storage,
		ItemCount:     msgs,
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"topics":             topics,
			"partitions":         partitions,
			"consumer_groups":    groupCount,
			"fsync":              fsync,
			"retention_mb":       retentionMB,
			"retention_ms":       retentionMs,
			"auto_create_topics": autoCreate,
		},
	}
}

func (s *Service) opsMeterLoop(stopCh <-chan struct{}) {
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
		case <-stopCh:
			return
		}
	}
}

func (s *Service) maintenanceLoop(stopCh <-chan struct{}) {
	defer s.wg.Done()
	fsyncTicker := time.NewTicker(time.Second)
	defer fsyncTicker.Stop()
	reapTicker := time.NewTicker(5 * time.Second)
	defer reapTicker.Stop()
	for {
		select {
		case <-fsyncTicker.C:
			s.lifecycleMu.RLock()
			if s.running.Load() && s.logs != nil {
				if s.fsync == "everysec" {
					s.logs.SyncAllDirty()
				}
				s.logs.EnforceTimeRetention(time.Now())
			}
			s.lifecycleMu.RUnlock()
		case <-reapTicker.C:
			s.lifecycleMu.RLock()
			if s.running.Load() && s.groups != nil {
				s.groups.ReapExpired()
			}
			s.lifecycleMu.RUnlock()
		case <-stopCh:
			return
		}
	}
}

func (s *Service) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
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
	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)
	clientHost := conn.RemoteAddr().String()
	if h, _, err := net.SplitHostPort(clientHost); err == nil {
		clientHost = h
	}

	var lenBuf [4]byte
	var frameBuf []byte

	for {
		if _, err := io.ReadFull(reader, lenBuf[:]); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && s.running.Load() {
				s.errorCount.Add(1)
			}
			return
		}
		frameLen := int(binary.BigEndian.Uint32(lenBuf[:]))
		if frameLen <= 0 || frameLen > maxFrameBytes {
			s.errorCount.Add(1)
			errMsg := fmt.Sprintf("invalid frame length %d", frameLen)
			s.logger.WarnLimited("protocol.error", errMsg, map[string]any{
				"api_key": -1,
				"err":     errMsg,
			})
			return
		}
		if cap(frameBuf) < frameLen {
			frameBuf = make([]byte, frameLen)
		} else {
			frameBuf = frameBuf[:frameLen]
		}
		if _, err := io.ReadFull(reader, frameBuf); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && s.running.Load() {
				s.errorCount.Add(1)
			}
			return
		}

		s.totalOps.Add(1)
		resp, sendResp, err := s.dispatchRequest(frameBuf, clientHost)
		if err != nil {
			s.errorCount.Add(1)
			return
		}
		if !sendResp {
			continue
		}

		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(resp)))
		if _, err := writer.Write(lenBuf[:]); err != nil {
			return
		}
		if _, err := writer.Write(resp); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
	}
}
