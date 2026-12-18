package nats

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded zero-CGO NATS Core + JetStream server middleware for MidBox.
type Service struct {
	mu       sync.Mutex
	listener net.Listener
	broker   *Broker
	opts     core.StartOptions
	running  atomic.Bool

	maxPayloadKB   int
	maxMessageRing int
	persistHistory bool
	jetstream      bool

	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted NATS middleware service instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "nats",
		DisplayName: "NATS Core",
		Category:    "queue",
		Engine:      "Subject Trie + JetStream",
		Protocol:    "NATS Wire",
		DefaultHost: "127.0.0.1",
		DefaultPort: 4222,
		Workbench:   "nats",
		Description: "Embedded NATS server with Core Pub/Sub, Wildcards (* and >), Queue Groups, Headers (HPUB/HMSG), Request-Reply with 503 No Responders, and JetStream persistent streams, consumers, and Key-Value store.",
		Options: []core.OptionSpec{
			{
				Key:         "jetstream",
				Label:       "Enable JetStream",
				Type:        "bool",
				Default:     true,
				Description: "Enable embedded JetStream persistent streams, consumers, and Key-Value store.",
			},
			{
				Key:         "max_payload_kb",
				Label:       "Max Payload (KB)",
				Type:        "int",
				Default:     1024,
				Description: "Maximum single PUB/HPUB payload size in KiB (64 - 65536).",
			},
			{
				Key:         "max_message_ring",
				Label:       "History Ring Size",
				Type:        "int",
				Default:     1000,
				Description: "Recent messages retained in memory and persisted to history.jsonl (50 - 50000).",
			},
			{
				Key:         "persist_history",
				Label:       "Persist History",
				Type:        "bool",
				Default:     true,
				Description: "Atomically persist recent messages to history.jsonl across restarts.",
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
	s.maxPayloadKB = optInt(opts.Options, "max_payload_kb", 1024)
	if s.maxPayloadKB < 64 {
		s.maxPayloadKB = 64
	}
	if s.maxPayloadKB > 65536 {
		s.maxPayloadKB = 65536
	}
	s.maxMessageRing = optInt(opts.Options, "max_message_ring", 1000)
	if s.maxMessageRing < 50 {
		s.maxMessageRing = 50
	}
	if s.maxMessageRing > 50000 {
		s.maxMessageRing = 50000
	}
	s.persistHistory = optBool(opts.Options, "persist_history", true)
	s.jetstream = optBool(opts.Options, "jetstream", true)

	host := opts.Host
	if host == "" {
		host = "127.0.0.1"
	}
	addr := fmt.Sprintf("%s:%d", host, opts.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	actualPort := opts.Port
	if ta, ok := ln.Addr().(*net.TCPAddr); ok {
		actualPort = ta.Port
	}

	broker, err := newBroker(brokerConfig{
		Host:            host,
		Port:            actualPort,
		MaxPayloadBytes: int64(s.maxPayloadKB) * 1024,
		MaxMessageRing:  s.maxMessageRing,
		PersistHistory:  s.persistHistory,
		JetStream:       s.jetstream,
		DataDir:         opts.DataDir,
		TLSConfig:       core.ResolveServerTLSConfig(opts.TLSConfig),
		Logger:          opts.Logger,
	})
	if err != nil {
		_ = ln.Close()
		return err
	}

	stopCh := make(chan struct{})
	s.broker = broker
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(2)
	go s.acceptLoop(ln, broker, stopCh)
	go s.opsMeterLoop(broker, stopCh)
	broker.startBackground(stopCh, &s.wg)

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
	broker := s.broker
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	if broker != nil {
		broker.CloseAll()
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

	if broker != nil {
		_ = broker.FlushHistory(true)
	}
	return nil
}

// Addr returns the bound TCP address (useful when started on port 0 in tests).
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
	broker := s.broker
	startedAt := s.startedAt
	maxPayloadKB := s.maxPayloadKB
	maxRing := s.maxMessageRing
	persistHistory := s.persistHistory
	jetstream := s.jetstream
	s.mu.Unlock()

	if broker == nil {
		return core.ServiceMetrics{}
	}

	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	ringCount := int64(broker.history.Len())
	jsStreams, jsConsumers, jsMsgs, jsBytes, jsKVBuckets := broker.js.Counts()
	return core.ServiceMetrics{
		Connections:   broker.connectedClients.Load(),
		TotalOps:      broker.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    broker.errorCount.Load(),
		StorageBytes:  broker.history.FileSize() + broker.js.StorageBytes(),
		ItemCount:     ringCount + int64(jsMsgs),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"in_msgs":          broker.inMsgs.Load(),
			"out_msgs":         broker.outMsgs.Load(),
			"in_bytes":         broker.inBytes.Load(),
			"out_bytes":        broker.outBytes.Load(),
			"subscriptions":    broker.router.Count(),
			"subjects_count":   broker.subjects.Count(),
			"ring_messages":    ringCount,
			"max_message_ring": maxRing,
			"max_payload_kb":   maxPayloadKB,
			"persist_history":  persistHistory,
			"jetstream":        jetstream,
			"js_streams":       jsStreams,
			"js_consumers":     jsConsumers,
			"js_messages":      jsMsgs,
			"js_bytes":         jsBytes,
			"js_kv_buckets":    jsKVBuckets,
			"server_id":        broker.serverID,
		},
	}
}

func (s *Service) acceptLoop(ln net.Listener, broker *Broker, stopCh <-chan struct{}) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if !s.running.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-stopCh:
				return
			default:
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

		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.connMu.Lock()
				delete(s.active, c)
				s.connMu.Unlock()
				_ = c.Close()
			}()
			broker.handleConn(c)
		}(conn)
	}
}

func (s *Service) opsMeterLoop(broker *Broker, stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := broker.totalOps.Load()
	for {
		select {
		case <-ticker.C:
			cur := broker.totalOps.Load()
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
