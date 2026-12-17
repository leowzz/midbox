package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded zero-CGO RabbitMQ (AMQP 0-9-1) middleware for MidBox.
type Service struct {
	lifecycleMu sync.RWMutex
	mu          sync.Mutex
	listener    net.Listener
	broker      *Broker
	opts        core.StartOptions
	running     atomic.Bool

	username         string
	password         string
	vhost            string
	maxQueueMessages int
	fsync            string

	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates an unstarted RabbitMQ (AMQP 0-9-1) middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "rabbitmq",
		DisplayName: "RabbitMQ (AMQP)",
		Category:    "queue",
		Engine:      "Segmented WAL + Broker",
		Protocol:    "AMQP 0-9-1",
		DefaultHost: "127.0.0.1",
		DefaultPort: 5672,
		Workbench:   "amqp",
		Description: "Embedded AMQP 0-9-1 broker supporting direct/fanout/topic/headers exchanges, durable queues, QoS prefetch, publisher confirms, dead-letter exchanges, and WAL persistence.",
		Options: []core.OptionSpec{
			{
				Key:         "username",
				Label:       "Username",
				Type:        "string",
				Default:     "guest",
				Description: "AMQP login username (leave username & password empty to allow anonymous access).",
			},
			{
				Key:         "password",
				Label:       "Password",
				Type:        "string",
				Default:     "guest",
				Description: "AMQP login password for PLAIN / AMQPLAIN authentication.",
			},
			{
				Key:         "vhost",
				Label:       "Virtual Host",
				Type:        "string",
				Default:     "/",
				Description: "Default AMQP virtual host accepted during Connection.Open.",
			},
			{
				Key:         "max_queue_messages",
				Label:       "Max Queue Messages",
				Type:        "int",
				Default:     100000,
				Description: "Maximum queued ready messages retained per queue (100-5000000).",
			},
			{
				Key:         "fsync",
				Label:       "Fsync Policy",
				Type:        "select",
				Default:     "everysec",
				Choices:     []string{"everysec", "always", "no"},
				Description: "Durability vs throughput trade-off for durable message WAL.",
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
	s.username = optString(opts.Options, "username", "guest")
	s.password = optString(opts.Options, "password", "guest")
	s.vhost = optString(opts.Options, "vhost", "/")
	if s.vhost == "" {
		s.vhost = "/"
	}
	s.maxQueueMessages = optInt(opts.Options, "max_queue_messages", 100000)
	if s.maxQueueMessages < 100 {
		s.maxQueueMessages = 100
	}
	if s.maxQueueMessages > 5000000 {
		s.maxQueueMessages = 5000000
	}
	s.fsync = optString(opts.Options, "fsync", "everysec")
	switch s.fsync {
	case "everysec", "always", "no":
	default:
		s.fsync = "everysec"
	}

	broker, err := newBroker(BrokerConfig{
		Username:         s.username,
		Password:         s.password,
		VHost:            s.vhost,
		MaxQueueMessages: s.maxQueueMessages,
		DataDir:          opts.DataDir,
		Fsync:            s.fsync,
	})
	if err != nil {
		return fmt.Errorf("open rabbitmq broker: %w", err)
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		_ = broker.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		s.opts.Port = tcpAddr.Port
	}

	stopCh := make(chan struct{})
	s.broker = broker
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = stopCh
	s.running.Store(true)

	s.wg.Add(3)
	go s.acceptLoop(ln, broker)
	go s.opsMeterLoop(broker, stopCh)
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
	broker := s.broker
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	if broker != nil {
		broker.CloseAllConns()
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
	b := s.broker
	s.broker = nil
	s.lifecycleMu.Unlock()

	if b != nil {
		return b.Close()
	}
	return nil
}

// Addr returns the bound TCP address (useful when started on ephemeral port 0 in tests).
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

	b := s.broker
	if !s.running.Load() || b == nil {
		return core.ServiceMetrics{}
	}

	st := b.Stats()
	uptime := int64(0)
	if !s.startedAt.IsZero() {
		uptime = int64(time.Since(s.startedAt).Seconds())
	}

	return core.ServiceMetrics{
		Connections:   st.Connections,
		TotalOps:      b.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    b.errorCount.Load(),
		StorageBytes:  st.StorageBytes,
		ItemCount:     st.ReadyMessages + st.UnackedMessages,
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"exchanges":        st.Exchanges,
			"queues":           st.Queues,
			"bindings":         st.Bindings,
			"consumers":        st.Consumers,
			"ready_messages":   st.ReadyMessages,
			"unacked_messages": st.UnackedMessages,
			"published_total":  b.publishedTotal.Load(),
			"delivered_total":  b.deliveredTotal.Load(),
			"acked_total":      b.ackedTotal.Load(),
			"nacked_total":     b.nackedTotal.Load(),
			"dlx_total":        b.dlxTotal.Load(),
			"vhost":            s.vhost,
			"fsync":            s.fsync,
		},
	}
}

func (s *Service) acceptLoop(ln net.Listener, b *Broker) {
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

		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.connMu.Lock()
				delete(s.active, c)
				s.connMu.Unlock()
				_ = c.Close()
			}()
			if b != nil {
				b.handleConn(c)
			}
		}(conn)
	}
}

func (s *Service) opsMeterLoop(b *Broker, stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var prev int64
	if b != nil {
		prev = b.totalOps.Load()
	}
	for {
		select {
		case <-ticker.C:
			if b == nil {
				continue
			}
			cur := b.totalOps.Load()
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
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.lifecycleMu.RLock()
			if s.running.Load() && s.broker != nil {
				if s.fsync == "everysec" {
					s.broker.SyncWAL()
				}
				s.broker.SweepExpired()
			}
			s.lifecycleMu.RUnlock()
		case <-stopCh:
			return
		}
	}
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if str, ok := v.(string); ok {
			return str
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
	case uint64:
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

func optFieldTable(m map[string]any, key string) FieldTable {
	if m == nil {
		return nil
	}
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	switch t := raw.(type) {
	case FieldTable:
		return cloneFieldTable(t)
	case map[string]any:
		return cloneFieldTable(FieldTable(t))
	case map[string]string:
		out := make(FieldTable, len(t))
		for k, v := range t {
			out[k] = v
		}
		return out
	default:
		return nil
	}
}
