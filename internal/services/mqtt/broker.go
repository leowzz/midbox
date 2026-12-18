package mqtt

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Broker implements the core MQTT v3.1.1 & v5.0 broker engine.
type Broker struct {
	persistRetained bool
	persistSessions bool
	logger          *core.ServiceLogger

	router       *TopicRouter
	retained     *RetainedStore
	sessionStore *SessionStore
	ring         *MessageRing
	topics       *TopicTracker

	sessionsMu sync.RWMutex
	sessions   map[string]*Session
	online     sync.Map // clientID -> *clientConn (lock-free lookup for router)

	willMu       sync.Mutex // leaf lock: never acquire sessionsMu/sess.mu while holding willMu
	willGen      uint64
	pendingWills map[string]*pendingWill
	closed       atomic.Bool

	retryIntervalNs atomic.Int64
	retryResetCh    chan struct{}
	reapIntervalNs  atomic.Int64
	reapResetCh     chan struct{}

	sysMu       sync.RWMutex
	sysRetained map[string]*RetainedMessage

	connectedClients atomic.Int64
	messagesReceived atomic.Int64
	messagesSent     atomic.Int64
	totalOps         atomic.Int64
	errorCount       atomic.Int64
	startedAt        time.Time
}

type brokerConfig struct {
	DataDir         string
	MaxMessageRing  int
	PersistRetained bool
	PersistSessions bool
	RetryInterval   time.Duration
	ReapInterval    time.Duration
	Logger          *core.ServiceLogger
}

func newBroker(cfg brokerConfig) (*Broker, error) {
	ret := NewRetainedStore(cfg.DataDir, cfg.PersistRetained)
	if err := ret.Load(); err != nil {
		return nil, fmt.Errorf("load retained messages: %w", err)
	}
	retryIv := cfg.RetryInterval
	if retryIv <= 0 {
		retryIv = defaultRetryInterval
	}
	reapIv := cfg.ReapInterval
	if reapIv <= 0 {
		reapIv = defaultReapInterval
	}
	b := &Broker{
		persistRetained: cfg.PersistRetained,
		persistSessions: cfg.PersistSessions,
		logger:          cfg.Logger,
		router:          NewTopicRouter(),
		retained:        ret,
		sessionStore:    NewSessionStore(cfg.DataDir, cfg.PersistSessions),
		ring:            NewMessageRing(cfg.MaxMessageRing),
		topics:          NewTopicTracker(),
		sessions:        make(map[string]*Session),
		pendingWills:    make(map[string]*pendingWill),
		retryResetCh:    make(chan struct{}, 1),
		reapResetCh:     make(chan struct{}, 1),
		sysRetained:     make(map[string]*RetainedMessage),
		startedAt:       time.Now(),
	}
	b.retryIntervalNs.Store(int64(retryIv))
	b.reapIntervalNs.Store(int64(reapIv))
	if err := b.loadPersistedSessions(); err != nil {
		return nil, fmt.Errorf("load sessions: %w", err)
	}
	return b, nil
}

// SetRetryInterval updates the QoS 1/2 in-connection retransmission interval dynamically.
func (b *Broker) SetRetryInterval(d time.Duration) {
	if d <= 0 {
		d = defaultRetryInterval
	}
	b.retryIntervalNs.Store(int64(d))
	select {
	case b.retryResetCh <- struct{}{}:
	default:
	}
}

// SetReapInterval updates the offline session expiration reaper interval dynamically.
func (b *Broker) SetReapInterval(d time.Duration) {
	if d <= 0 {
		d = defaultReapInterval
	}
	b.reapIntervalNs.Store(int64(d))
	select {
	case b.reapResetCh <- struct{}{}:
	default:
	}
}

func (b *Broker) startBackground(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	wg.Add(2)
	go b.reapLoop(stopCh, wg)
	go b.retryLoop(stopCh, wg)
	if b.sessionStore.Enabled() {
		wg.Add(1)
		go b.sessionPersistLoop(stopCh, wg)
	}
}

func (b *Broker) FlushSessions(force bool) error {
	return b.sessionStore.Flush(force, b.snapshotPersistentSessions)
}

func (b *Broker) isClientOnline(clientID string) bool {
	_, ok := b.online.Load(clientID)
	return ok
}

func connRemoteAddr(conn net.Conn) string {
	if conn == nil || conn.RemoteAddr() == nil {
		return ""
	}
	return conn.RemoteAddr().String()
}

func (b *Broker) logProtocolError(clientID, remoteAddr, msg, errStr string) {
	b.logger.WarnLimited("protocol.error", msg, map[string]any{
		"client_id":   clientID,
		"remote_addr": remoteAddr,
		"err":         errStr,
	})
}

// ListClients returns a sorted snapshot of active and persistent sessions.
func (b *Broker) ListClients() ([]ClientInfo, int) {
	now := time.Now()
	b.sessionsMu.RLock()
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.sessionsMu.RUnlock()

	out := make([]ClientInfo, 0, len(sessions))
	connected := 0
	for _, s := range sessions {
		s.mu.Lock()
		isConn := s.ActiveClient != nil
		if isConn {
			connected++
		}
		protoStr := "v3.1.1"
		if s.ProtocolVersion == Proto5 {
			protoStr = "v5.0"
		}
		subs := make([]SubOption, 0, len(s.Subs))
		for _, opt := range s.Subs {
			subs = append(subs, opt)
		}
		sort.Slice(subs, func(i, j int) bool { return subs[i].Filter < subs[j].Filter })
		var connDur int64
		var connAt string
		if isConn && !s.ConnectedAt.IsZero() {
			connDur = int64(now.Sub(s.ConnectedAt).Seconds())
			connAt = s.ConnectedAt.UTC().Format(time.RFC3339Nano)
		}
		info := ClientInfo{
			ClientID:          s.ClientID,
			Connected:         isConn,
			ProtocolVersion:   protoStr,
			RemoteAddr:        s.RemoteAddr,
			Transport:         s.Transport,
			KeepAlive:         s.KeepAlive,
			CleanStart:        s.CleanStart,
			Username:          s.Username,
			ConnectedAt:       connAt,
			ConnectedSeconds:  connDur,
			LastActive:        s.LastActive.UTC().Format(time.RFC3339Nano),
			Subscriptions:     subs,
			SubscriptionCount: len(subs),
			OfflineQueueLen:   len(s.OfflineQueue),
		}
		s.mu.Unlock()
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Connected != out[j].Connected {
			return out[i].Connected
		}
		return out[i].ClientID < out[j].ClientID
	})
	return out, connected
}

// DisconnectClient forcefully kicks a connected client (or removes a persistent session if offline).
func (b *Broker) DisconnectClient(clientID string) bool {
	b.sessionsMu.RLock()
	sess := b.sessions[clientID]
	b.sessionsMu.RUnlock()
	if sess == nil {
		return false
	}
	sess.mu.Lock()
	active := sess.ActiveClient
	sess.mu.Unlock()

	if active != nil {
		active.gracefulDisconnect.Store(true)
		if active.protoVersion == Proto5 {
			active.trySend(&DisconnectPacket{ReasonCode: ReasonNotAuthorized})
		}
		active.close()
		b.logger.Warn("client.kicked", fmt.Sprintf("MQTT client %q disconnected by operator", clientID), map[string]any{
			"client_id": clientID,
		})
		return true
	}

	// Offline persistent session: remove it and unsubscribe from router.
	b.sessionsMu.Lock()
	sess.mu.Lock()
	if sess.ActiveClient == nil {
		for filter := range sess.Subs {
			b.router.Unsubscribe(clientID, filter)
		}
		delete(b.sessions, clientID)
		b.cancelPendingWill(clientID)
		wasPersisted := sess.persisted
		sess.mu.Unlock()
		b.sessionsMu.Unlock()
		if wasPersisted {
			b.sessionStore.MarkDirty()
		}
		b.logger.Warn("client.kicked", fmt.Sprintf("MQTT offline session %q removed by operator", clientID), map[string]any{
			"client_id": clientID,
		})
		return true
	}
	sess.mu.Unlock()
	b.sessionsMu.Unlock()
	return false
}

// CloseAll disconnects all live clients gracefully and cancels all pending delayed Will timers.
func (b *Broker) CloseAll() {
	b.closed.Store(true)
	b.cancelAllPendingWills()
	b.online.Range(func(_, v any) bool {
		if c, ok := v.(*clientConn); ok {
			c.gracefulDisconnect.Store(true)
			if c.protoVersion == Proto5 {
				c.trySend(&DisconnectPacket{ReasonCode: ReasonServerShuttingDown})
			}
			c.close()
		}
		return true
	})
}

func (b *Broker) publishSysMetrics() {
	b.sessionsMu.RLock()
	totalSessions := len(b.sessions)
	b.sessionsMu.RUnlock()

	stats := map[string]string{
		"$SYS/broker/version":           "midbox-mqtt/1.0",
		"$SYS/broker/uptime":            fmt.Sprintf("%d seconds", int64(time.Since(b.startedAt).Seconds())),
		"$SYS/broker/clients/connected": fmt.Sprintf("%d", b.connectedClients.Load()),
		"$SYS/broker/clients/total":     fmt.Sprintf("%d", totalSessions),
		"$SYS/broker/messages/received": fmt.Sprintf("%d", b.messagesReceived.Load()),
		"$SYS/broker/messages/sent":     fmt.Sprintf("%d", b.messagesSent.Load()),
		"$SYS/broker/retained/count":    fmt.Sprintf("%d", b.retained.Count()),
	}
	for topic, val := range stats {
		b.Publish("$SYS", &PublishPacket{
			Topic:   topic,
			Payload: []byte(val),
			QoS:     0,
			Retain:  true,
		}, false)
	}
}

func generateClientID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "midbox-" + hex.EncodeToString(b[:])
}
