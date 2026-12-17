package mqtt

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded zero-CGO MQTT v3.1.1 & v5.0 broker for MidBox.
type Service struct {
	mu       sync.Mutex
	listener net.Listener
	broker   *Broker
	opts     core.StartOptions
	running  atomic.Bool

	username        string
	password        string
	maxMessageRing  int
	persistRetained bool
	persistSessions bool
	sysIntervalSec  int

	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted MQTT broker middleware instance.
func New() core.Service {
	return &Service{
		active: make(map[net.Conn]struct{}),
	}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "mqtt",
		DisplayName: "MQTT Broker",
		Category:    "queue",
		Engine:      "Trie Router + Retained WAL",
		Protocol:    "MQTT v3.1.1 / v5",
		DefaultHost: "127.0.0.1",
		DefaultPort: 1883,
		Workbench:   "pubsub",
		Description: "Embedded MQTT v3.1.1 & v5.0 broker with Topic Trie routing, QoS 0/1/2, retained persistence, shared subscriptions, and WebSocket transport.",
		Options: []core.OptionSpec{
			{
				Key:         "username",
				Label:       "Username",
				Type:        "string",
				Default:     "",
				Description: "Optional MQTT username (leave empty for anonymous access).",
			},
			{
				Key:         "password",
				Label:       "Password",
				Type:        "string",
				Default:     "",
				Description: "Optional MQTT password (leave empty for no auth).",
			},
			{
				Key:         "max_message_ring",
				Label:       "Live Stream Ring Size",
				Type:        "int",
				Default:     1000,
				Description: "Recent published messages buffered in memory for Console Live Stream.",
			},
			{
				Key:         "persist_retained",
				Label:       "Persist Retained Messages",
				Type:        "bool",
				Default:     true,
				Description: "Atomically persist retained messages to retained.json across restarts.",
			},
			{
				Key:         "persist_sessions",
				Label:       "Persist Sessions",
				Type:        "bool",
				Default:     true,
				Description: "Atomically persist persistent client sessions, subscriptions, and offline queues to sessions.json across restarts.",
			},
			{
				Key:         "sys_interval_sec",
				Label:       "$SYS Interval (sec)",
				Type:        "int",
				Default:     10,
				Description: "Publish interval for $SYS/broker/* telemetry topics (0 to disable).",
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
	s.username = optString(opts.Options, "username", "")
	s.password = optString(opts.Options, "password", "")
	s.maxMessageRing = optInt(opts.Options, "max_message_ring", 1000)
	if s.maxMessageRing < 50 {
		s.maxMessageRing = 50
	}
	if s.maxMessageRing > 50000 {
		s.maxMessageRing = 50000
	}
	s.persistRetained = optBool(opts.Options, "persist_retained", true)
	s.persistSessions = optBool(opts.Options, "persist_sessions", true)
	s.sysIntervalSec = optInt(opts.Options, "sys_interval_sec", 10)
	if s.sysIntervalSec < 0 {
		s.sysIntervalSec = 0
	}

	broker, err := newBroker(brokerConfig{
		Username:        s.username,
		Password:        s.password,
		DataDir:         opts.DataDir,
		MaxMessageRing:  s.maxMessageRing,
		PersistRetained: s.persistRetained,
		PersistSessions: s.persistSessions,
	})
	if err != nil {
		return err
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}

	s.broker = broker
	s.listener = ln
	s.startedAt = time.Now()
	s.stopCh = make(chan struct{})
	s.running.Store(true)

	// Publish initial $SYS snapshot if enabled.
	if s.sysIntervalSec > 0 {
		broker.publishSysMetrics()
	}

	s.wg.Add(2)
	go s.acceptLoop()
	go s.opsMeterLoop()
	broker.startBackground(s.stopCh, &s.wg)

	if s.sysIntervalSec > 0 {
		s.wg.Add(1)
		go s.sysLoop()
	}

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
		_ = broker.FlushSessions(false)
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
	broker := s.broker
	startedAt := s.startedAt
	persistRetained := s.persistRetained
	persistSessions := s.persistSessions
	sysInterval := s.sysIntervalSec
	s.mu.Unlock()

	if broker == nil {
		return core.ServiceMetrics{}
	}

	retainedCount := int64(broker.retained.Count())
	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	broker.sessionsMu.RLock()
	totalSessions := len(broker.sessions)
	broker.sessionsMu.RUnlock()

	return core.ServiceMetrics{
		Connections:   broker.connectedClients.Load(),
		TotalOps:      broker.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    broker.errorCount.Load(),
		StorageBytes:  broker.retained.FileSize() + broker.sessionStore.FileSize(),
		ItemCount:     retainedCount,
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"messages_received": broker.messagesReceived.Load(),
			"messages_sent":     broker.messagesSent.Load(),
			"retained_count":    retainedCount,
			"topics_count":      broker.topics.Count(),
			"total_sessions":    totalSessions,
			"ring_messages":     broker.ring.Len(),
			"persist_retained":  persistRetained,
			"persist_sessions":  persistSessions,
			"sys_interval_sec":  sysInterval,
			"ws_path":           "/mqtt",
		},
	}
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

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.connMu.Lock()
				delete(s.active, c)
				s.connMu.Unlock()
				_ = c.Close()
			}()
			s.broker.handleRawConn(c)
		}(conn)
	}
}

func (s *Service) opsMeterLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := s.broker.totalOps.Load()
	for {
		select {
		case <-ticker.C:
			cur := s.broker.totalOps.Load()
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

func (s *Service) sysLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Duration(s.sysIntervalSec) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.broker.publishSysMetrics()
		case <-s.stopCh:
			return
		}
	}
}

// Inspect implements core.Inspector for the MidBox Pub/Sub Console Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	running := s.running.Load()
	b := s.broker
	opts := s.opts
	username := s.username
	password := s.password
	maxRing := s.maxMessageRing
	persistRetained := s.persistRetained
	persistSessions := s.persistSessions
	startedAt := s.startedAt
	s.mu.Unlock()

	if !running || b == nil {
		return nil, fmt.Errorf("mqtt service is not running")
	}

	switch action {
	case "overview":
		b.sessionsMu.RLock()
		totalSessions := len(b.sessions)
		b.sessionsMu.RUnlock()
		return map[string]any{
			"connected_clients": b.connectedClients.Load(),
			"total_sessions":    totalSessions,
			"retained_count":    b.retained.Count(),
			"topics_count":      b.topics.Count(),
			"ring_size":         b.ring.Len(),
			"ring_capacity":     maxRing,
			"messages_received": b.messagesReceived.Load(),
			"messages_sent":     b.messagesSent.Load(),
			"uptime_seconds":    int64(time.Since(startedAt).Seconds()),
			"tcp_endpoint":      fmt.Sprintf("mqtt://%s:%d", opts.Host, opts.Port),
			"ws_endpoint":       fmt.Sprintf("ws://%s:%d/mqtt", opts.Host, opts.Port),
			"auth_enabled":      username != "" || password != "",
			"persist_retained":  persistRetained,
			"persist_sessions":  persistSessions,
		}, nil

	case "messages":
		sinceSeq := optUint64(params, "since_seq", 0)
		topicFilter := optString(params, "topic_filter", "#")
		limit := optInt(params, "limit", 200)
		msgs, lastSeq, totalInRing := b.ring.Query(sinceSeq, topicFilter, limit)
		return map[string]any{
			"messages":      msgs,
			"last_seq":      lastSeq,
			"total_in_ring": totalInRing,
			"topic_filter":  topicFilter,
		}, nil

	case "publish":
		topic := strings.TrimSpace(optString(params, "topic", ""))
		if err := ValidatePublishTopic(topic); err != nil {
			return nil, fmt.Errorf("invalid topic %q: %w", topic, err)
		}
		var payloadBytes []byte
		if b64 := optString(params, "payload_b64", ""); b64 != "" {
			decoded, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, fmt.Errorf("invalid payload_b64: %w", err)
			}
			payloadBytes = decoded
		} else {
			payloadBytes = []byte(optString(params, "payload", ""))
		}
		qos := optInt(params, "qos", 0)
		if qos < 0 || qos > 2 {
			return nil, fmt.Errorf("qos must be 0, 1, or 2")
		}
		retain := optBool(params, "retain", false)
		contentType := optString(params, "content_type", "")
		var props *Properties
		if contentType != "" {
			props = &Properties{ContentType: contentType}
		}
		pkt := &PublishPacket{
			Topic:   topic,
			Payload: payloadBytes,
			QoS:     byte(qos),
			Retain:  retain,
			Props:   props,
		}
		seq, matched := b.Publish("console", pkt, true)
		b.totalOps.Add(1)
		return map[string]any{
			"status":              "published",
			"seq":                 seq,
			"topic":               topic,
			"qos":                 qos,
			"retain":              retain,
			"size":                len(payloadBytes),
			"matched_subscribers": matched,
		}, nil

	case "retained":
		filter := optString(params, "filter", "")
		list := b.retained.List(filter)
		views := make([]RetainedView, 0, len(list))
		for _, rm := range list {
			views = append(views, rm.ToView())
		}
		return map[string]any{
			"retained": views,
			"total":    len(views),
		}, nil

	case "delete_retained":
		topic := strings.TrimSpace(optString(params, "topic", ""))
		if topic == "" {
			return nil, fmt.Errorf("missing topic")
		}
		deleted, err := b.retained.Delete(topic)
		if err != nil {
			return nil, err
		}
		b.totalOps.Add(1)
		return map[string]any{
			"deleted": deleted,
			"topic":   topic,
		}, nil

	case "clients":
		clients, connected := b.ListClients()
		return map[string]any{
			"clients":   clients,
			"connected": connected,
			"total":     len(clients),
		}, nil

	case "disconnect_client":
		clientID := strings.TrimSpace(optString(params, "client_id", ""))
		if clientID == "" {
			return nil, fmt.Errorf("missing client_id")
		}
		ok := b.DisconnectClient(clientID)
		return map[string]any{
			"disconnected": ok,
			"client_id":    clientID,
		}, nil

	case "topics":
		topics := b.topics.Snapshot(b.retained, b.router)
		return map[string]any{
			"topics": topics,
			"total":  len(topics),
		}, nil

	case "seed_demo":
		published := s.seedDemoTelemetry(b)
		return map[string]any{
			"status":         "seeded",
			"published":      published,
			"retained_count": b.retained.Count(),
		}, nil

	default:
		return nil, fmt.Errorf("unsupported mqtt inspect action %q", action)
	}
}

func (s *Service) seedDemoTelemetry(b *Broker) int {
	now := time.Now().UTC().Format(time.RFC3339)
	samples := []struct {
		clientID string
		topic    string
		qos      byte
		retain   bool
		payload  string
	}{
		{
			clientID: "edge-gw-01",
			topic:    "edge/gateway-01/status",
			qos:      1,
			retain:   true,
			payload:  fmt.Sprintf(`{"state":"online","firmware":"2.4.1","uptime_s":48210,"cpu_pct":18.4,"ts":"%s"}`, now),
		},
		{
			clientID: "sensor-line-a",
			topic:    "factory/line-a/temp",
			qos:      1,
			retain:   true,
			payload:  fmt.Sprintf(`{"sensor":"T-104","celsius":68.4,"threshold":75.0,"unit":"C","ts":"%s"}`, now),
		},
		{
			clientID: "sensor-line-a",
			topic:    "factory/line-a/humidity",
			qos:      0,
			retain:   true,
			payload:  fmt.Sprintf(`{"sensor":"H-104","rh_pct":44.2,"dew_point":14.8,"ts":"%s"}`, now),
		},
		{
			clientID: "sensor-line-b",
			topic:    "factory/line-b/vibration",
			qos:      1,
			retain:   false,
			payload:  fmt.Sprintf(`{"sensor":"V-209","rms_mm_s":2.14,"peak_hz":142.5,"status":"nominal","ts":"%s"}`, now),
		},
		{
			clientID: "fleet-tracker-07",
			topic:    "fleet/truck-07/gps",
			qos:      0,
			retain:   true,
			payload:  fmt.Sprintf(`{"vehicle":"TRK-07","lat":30.2741,"lng":120.1551,"speed_kmh":64.2,"fuel_pct":78,"ts":"%s"}`, now),
		},
		{
			clientID: "home-hvac-01",
			topic:    "smart-home/living-room/thermostat",
			qos:      1,
			retain:   true,
			payload:  fmt.Sprintf(`{"mode":"cool","target_c":22.5,"current_c":23.1,"fan":"auto","ts":"%s"}`, now),
		},
		{
			clientID: "sensor-line-a",
			topic:    "factory/line-a/temp",
			qos:      1,
			retain:   false,
			payload:  fmt.Sprintf(`{"sensor":"T-104","celsius":69.1,"threshold":75.0,"unit":"C","ts":"%s"}`, now),
		},
		{
			clientID: "alert-engine",
			topic:    "alerts/factory/line-a/overheat",
			qos:      2,
			retain:   false,
			payload:  fmt.Sprintf(`{"severity":"warning","sensor":"T-104","reading":76.3,"message":"Spindle approaching thermal limit","ts":"%s"}`, now),
		},
	}

	for _, item := range samples {
		b.Publish(item.clientID, &PublishPacket{
			Topic:   item.topic,
			Payload: []byte(item.payload),
			QoS:     item.qos,
			Retain:  item.retain,
			Props:   &Properties{ContentType: "application/json"},
		}, true)
		b.totalOps.Add(1)
	}
	return len(samples)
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

func optUint64(m map[string]any, key string, def uint64) uint64 {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case uint64:
		return n
	case int:
		if n >= 0 {
			return uint64(n)
		}
	case int64:
		if n >= 0 {
			return uint64(n)
		}
	case float64:
		if n >= 0 {
			return uint64(n)
		}
	case string:
		if parsed, err := strconv.ParseUint(n, 10, 64); err == nil {
			return parsed
		}
	}
	return def
}
