package nats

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

// Service implements an embedded zero-CGO Core NATS server middleware for MidBox.
type Service struct {
	mu       sync.Mutex
	listener net.Listener
	broker   *Broker
	opts     core.StartOptions
	running  atomic.Bool

	authToken      string
	username       string
	password       string
	maxPayloadKB   int
	maxMessageRing int
	persistHistory bool

	opsPerSec atomic.Uint64 // ops/s * 100
	startedAt time.Time

	connMu sync.Mutex
	active map[net.Conn]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted Core NATS middleware service instance.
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
		Engine:      "Subject Trie + Ring Log",
		Protocol:    "NATS Wire",
		DefaultHost: "127.0.0.1",
		DefaultPort: 4222,
		Workbench:   "nats",
		Description: "Embedded Core NATS server with Subject Trie wildcard routing (* and >), Queue Groups, Headers (HPUB/HMSG), Request-Reply with 503 No Responders, and persistent message history.",
		Options: []core.OptionSpec{
			{
				Key:         "auth_token",
				Label:       "Auth Token",
				Type:        "string",
				Default:     "",
				Description: "Optional NATS auth_token required on CONNECT (leave empty to disable).",
			},
			{
				Key:         "username",
				Label:       "Username",
				Type:        "string",
				Default:     "",
				Description: "Optional NATS username required on CONNECT (leave empty for anonymous access).",
			},
			{
				Key:         "password",
				Label:       "Password",
				Type:        "string",
				Default:     "",
				Description: "Optional NATS password paired with username.",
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
	s.authToken = optString(opts.Options, "auth_token", "")
	s.username = optString(opts.Options, "username", "")
	s.password = optString(opts.Options, "password", "")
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
		AuthToken:       s.authToken,
		Username:        s.username,
		Password:        s.password,
		MaxPayloadBytes: int64(s.maxPayloadKB) * 1024,
		MaxMessageRing:  s.maxMessageRing,
		PersistHistory:  s.persistHistory,
		DataDir:         opts.DataDir,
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
	s.mu.Unlock()

	if broker == nil {
		return core.ServiceMetrics{}
	}

	uptime := int64(0)
	if s.running.Load() && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	ringCount := int64(broker.history.Len())
	return core.ServiceMetrics{
		Connections:   broker.connectedClients.Load(),
		TotalOps:      broker.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    broker.errorCount.Load(),
		StorageBytes:  broker.history.FileSize(),
		ItemCount:     ringCount,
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

// Inspect implements core.Inspector for the MidBox NATS Core Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	running := s.running.Load()
	b := s.broker
	opts := s.opts
	maxPayloadKB := s.maxPayloadKB
	maxRing := s.maxMessageRing
	persistHistory := s.persistHistory
	startedAt := s.startedAt
	s.mu.Unlock()

	if !running || b == nil {
		return nil, fmt.Errorf("nats service is not running")
	}

	switch action {
	case "overview":
		return map[string]any{
			"server_id":         b.serverID,
			"server_name":       serverName,
			"version":           serverVersion,
			"connected_clients": b.connectedClients.Load(),
			"subscriptions":     b.router.Count(),
			"subjects_count":    b.subjects.Count(),
			"ring_size":         b.history.Len(),
			"ring_capacity":     maxRing,
			"max_payload_kb":    maxPayloadKB,
			"in_msgs":           b.inMsgs.Load(),
			"out_msgs":          b.outMsgs.Load(),
			"in_bytes":          b.inBytes.Load(),
			"out_bytes":         b.outBytes.Load(),
			"uptime_seconds":    int64(time.Since(startedAt).Seconds()),
			"endpoint":          fmt.Sprintf("nats://%s:%d", opts.Host, b.cfg.Port),
			"auth_required":     b.authRequired(),
			"persist_history":   persistHistory,
		}, nil

	case "messages":
		sinceSeq := optUint64(params, "since_seq", 0)
		subjectFilter := optString(params, "subject", "")
		if subjectFilter == "" {
			subjectFilter = optString(params, "subject_filter", ">")
		}
		q := optString(params, "q", "")
		limit := optInt(params, "limit", 200)
		msgs, lastSeq, totalInRing := b.history.Query(sinceSeq, subjectFilter, q, limit)
		return map[string]any{
			"messages":       msgs,
			"last_seq":       lastSeq,
			"total_in_ring":  totalInRing,
			"subject_filter": subjectFilter,
		}, nil

	case "subjects":
		subjects := b.subjects.Snapshot(b.router)
		return map[string]any{
			"subjects": subjects,
			"total":    len(subjects),
		}, nil

	case "publish":
		subject := strings.TrimSpace(optString(params, "subject", ""))
		if err := ValidatePublishSubject(subject); err != nil {
			return nil, fmt.Errorf("invalid subject %q: %w", subject, err)
		}
		replyTo := strings.TrimSpace(optString(params, "reply_to", ""))
		if replyTo != "" {
			if err := ValidatePublishSubject(replyTo); err != nil {
				return nil, fmt.Errorf("invalid reply_to %q: %w", replyTo, err)
			}
		}
		payloadBytes, err := extractPayloadBytes(params)
		if err != nil {
			return nil, err
		}
		hdrMap := optStringMap(params, "headers")
		rawHeaders := BuildHeaderBlock(hdrMap, "")
		if int64(len(rawHeaders)+len(payloadBytes)) > b.cfg.MaxPayloadBytes {
			return nil, fmt.Errorf("payload exceeds max_payload (%d bytes)", b.cfg.MaxPayloadBytes)
		}
		seq, matched := b.Publish("console", subject, replyTo, rawHeaders, payloadBytes)
		return map[string]any{
			"status":              "published",
			"seq":                 seq,
			"subject":             subject,
			"reply_to":            replyTo,
			"size":                len(payloadBytes),
			"headers_count":       len(hdrMap),
			"matched_subscribers": matched,
		}, nil

	case "request":
		subject := strings.TrimSpace(optString(params, "subject", ""))
		if err := ValidatePublishSubject(subject); err != nil {
			return nil, fmt.Errorf("invalid subject %q: %w", subject, err)
		}
		payloadBytes, err := extractPayloadBytes(params)
		if err != nil {
			return nil, err
		}
		hdrMap := optStringMap(params, "headers")
		rawHeaders := BuildHeaderBlock(hdrMap, "")
		if int64(len(rawHeaders)+len(payloadBytes)) > b.cfg.MaxPayloadBytes {
			return nil, fmt.Errorf("payload exceeds max_payload (%d bytes)", b.cfg.MaxPayloadBytes)
		}
		timeoutMs := optInt(params, "timeout_ms", 2000)
		if timeoutMs < 50 {
			timeoutMs = 50
		}
		if timeoutMs > 30000 {
			timeoutMs = 30000
		}
		return b.Request(ctx, subject, rawHeaders, payloadBytes, time.Duration(timeoutMs)*time.Millisecond)

	case "subscriptions":
		subs := b.router.Snapshot()
		return map[string]any{
			"subscriptions": subs,
			"total":         len(subs),
		}, nil

	case "clients":
		clients := b.ListClients()
		return map[string]any{
			"clients":   clients,
			"connected": len(clients),
			"total":     len(clients),
		}, nil

	case "kick_client":
		clientID := optUint64(params, "client_id", 0)
		if clientID == 0 {
			return nil, fmt.Errorf("missing or invalid client_id")
		}
		kicked := b.KickClient(clientID)
		return map[string]any{
			"kicked":    kicked,
			"client_id": clientID,
		}, nil

	case "clear_history":
		if err := b.history.Clear(); err != nil {
			return nil, err
		}
		b.subjects.Clear()
		return map[string]any{
			"status": "cleared",
		}, nil

	case "seed_demo":
		published := s.seedDemoMessages(b)
		_ = b.FlushHistory(true)
		return map[string]any{
			"status":    "seeded",
			"published": published,
			"ring_size": b.history.Len(),
		}, nil

	default:
		return nil, fmt.Errorf("unsupported nats inspect action %q", action)
	}
}

func (s *Service) seedDemoMessages(b *Broker) int {
	now := time.Now().UTC().Format(time.RFC3339)
	samples := []struct {
		client  string
		subject string
		replyTo string
		headers map[string]string
		payload string
	}{
		{
			client:  "order-api",
			subject: "orders.created",
			headers: map[string]string{
				"X-Trace-Id":   "trc-9f2a10c4",
				"Content-Type": "application/json",
				"Nats-Msg-Id":  "ord-10482",
			},
			payload: fmt.Sprintf(`{"order_id":"ORD-10482","customer":"acme-corp","amount_cents":14900,"currency":"USD","ts":"%s"}`, now),
		},
		{
			client:  "payment-worker",
			subject: "orders.paid",
			headers: map[string]string{
				"X-Trace-Id":   "trc-9f2a10c4",
				"Content-Type": "application/json",
			},
			payload: fmt.Sprintf(`{"order_id":"ORD-10482","provider":"stripe","charge_id":"ch_3Q9x8K","status":"captured","ts":"%s"}`, now),
		},
		{
			client:  "inventory-svc",
			subject: "inventory.us-east.reserved",
			headers: map[string]string{
				"X-Region":     "us-east-1",
				"Content-Type": "application/json",
			},
			payload: fmt.Sprintf(`{"sku":"MIDBOX-PRO-01","warehouse":"iad-2","qty":3,"remaining":47,"ts":"%s"}`, now),
		},
		{
			client:  "telemetry-agent",
			subject: "telemetry.node-01.cpu",
			payload: fmt.Sprintf(`{"host":"node-01","load_1m":0.42,"cpu_pct":21.8,"mem_pct":54.3,"ts":"%s"}`, now),
		},
		{
			client:  "telemetry-agent",
			subject: "telemetry.node-02.cpu",
			payload: fmt.Sprintf(`{"host":"node-02","load_1m":0.67,"cpu_pct":33.4,"mem_pct":61.0,"ts":"%s"}`, now),
		},
		{
			client:  "checkout-edge",
			subject: "rpc.pricing.quote",
			replyTo: "_INBOX.demo.quote.1",
			headers: map[string]string{
				"X-Caller":     "checkout-edge",
				"Content-Type": "application/json",
			},
			payload: fmt.Sprintf(`{"sku":"MIDBOX-PRO-01","qty":3,"coupon":"LAUNCH20","ts":"%s"}`, now),
		},
		{
			client:  "audit-logger",
			subject: "events.auth.login",
			headers: map[string]string{
				"X-Source-IP": "10.0.4.18",
			},
			payload: fmt.Sprintf(`{"user":"dev@midbox.local","method":"token","ok":true,"ts":"%s"}`, now),
		},
	}

	for _, item := range samples {
		rawHdrs := BuildHeaderBlock(item.headers, "")
		b.Publish(item.client, item.subject, item.replyTo, rawHdrs, []byte(item.payload))
	}
	return len(samples)
}

func extractPayloadBytes(params map[string]any) ([]byte, error) {
	if b64 := optString(params, "payload_b64", ""); b64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("invalid payload_b64: %w", err)
		}
		return decoded, nil
	}
	return []byte(optString(params, "payload", "")), nil
}

func optStringMap(m map[string]any, key string) map[string]string {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	switch raw := v.(type) {
	case map[string]string:
		if len(raw) == 0 {
			return nil
		}
		out := make(map[string]string, len(raw))
		for k, val := range raw {
			if strings.TrimSpace(k) != "" {
				out[k] = val
			}
		}
		return out
	case map[string]any:
		if len(raw) == 0 {
			return nil
		}
		out := make(map[string]string, len(raw))
		for k, val := range raw {
			if strings.TrimSpace(k) == "" || val == nil {
				continue
			}
			out[k] = fmt.Sprint(val)
		}
		return out
	}
	return nil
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
		if parsed, err := strconv.ParseUint(strings.TrimSpace(n), 10, 64); err == nil {
			return parsed
		}
	}
	return def
}
