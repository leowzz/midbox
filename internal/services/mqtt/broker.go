package mqtt

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	maxOfflineQueue        = 1000
	clientOutChCapacity    = 4096
	topicAliasMax          = 64
	defaultReceiveMaximum  = uint16(65535)
	defaultRetryInterval   = 5 * time.Second
	defaultReapInterval    = 1 * time.Second
	sessionPersistDebounce = 100 * time.Millisecond
	sessionExpiryInfinite  = uint32(0xFFFFFFFF)
)

type inflightState uint8

const (
	inflightWaitPubAck inflightState = iota + 1
	inflightWaitPubRec
	inflightWaitPubComp
)

type queuedPublish struct {
	pkt       *PublishPacket
	expiresAt *time.Time
}

type inflightOut struct {
	pkt       *PublishPacket
	state     inflightState
	sentAt    time.Time
	expiresAt *time.Time
}

type willMessage struct {
	Topic         string
	Payload       []byte
	QoS           byte
	Retain        bool
	Props         *Properties
	DelayInterval uint32
}

type pendingWill struct {
	timer *time.Timer
	gen   uint64
	will  *willMessage
}

// Session represents an MQTT client session (clean or persistent).
type Session struct {
	mu sync.Mutex

	ClientID              string
	CleanStart            bool
	SessionExpiryInterval uint32
	ProtocolVersion       byte
	KeepAlive             uint16
	Username              string
	RemoteAddr            string
	Transport             string // "tcp" | "ws"
	ConnectedAt           time.Time
	LastActive            time.Time
	DisconnectedAt        int64 // unix milliseconds; 0 while connected
	persisted             bool  // true if this session is or was persisted to disk

	Subs         map[string]SubOption
	OfflineQueue []*queuedPublish
	InflightOut  map[uint16]*inflightOut
	InflightIn   map[uint16]*PublishPacket
	NextPacketID uint16

	ActiveClient *clientConn
}

func newSession(clientID string, cleanStart bool) *Session {
	return &Session{
		ClientID:     clientID,
		CleanStart:   cleanStart,
		Subs:         make(map[string]SubOption),
		InflightOut:  make(map[uint16]*inflightOut),
		InflightIn:   make(map[uint16]*PublishPacket),
		NextPacketID: 1,
		LastActive:   time.Now(),
	}
}

func (s *Session) isPersistentLocked() bool {
	return (s.ProtocolVersion == Proto311 && !s.CleanStart) ||
		(s.ProtocolVersion == Proto5 && s.SessionExpiryInterval > 0)
}

func (s *Session) isExpiredLocked(now time.Time) bool {
	if s.ActiveClient != nil {
		return false
	}
	if s.ProtocolVersion == Proto311 {
		return s.CleanStart
	}
	if s.SessionExpiryInterval == 0 {
		return true
	}
	if s.SessionExpiryInterval == sessionExpiryInfinite {
		return false
	}
	if s.DisconnectedAt == 0 {
		return false
	}
	return now.UnixMilli()-s.DisconnectedAt >= int64(s.SessionExpiryInterval)*1000
}

func (s *Session) nextPacketIDLocked() uint16 {
	for i := 0; i < 65535; i++ {
		pid := s.NextPacketID
		s.NextPacketID++
		if s.NextPacketID == 0 {
			s.NextPacketID = 1
		}
		if pid == 0 {
			continue
		}
		if _, busy := s.InflightOut[pid]; !busy {
			return pid
		}
	}
	return 1
}

// ClientInfo is the console-facing snapshot of a connected or persistent MQTT session.
type ClientInfo struct {
	ClientID          string      `json:"client_id"`
	Connected         bool        `json:"connected"`
	ProtocolVersion   string      `json:"protocol_version"`
	RemoteAddr        string      `json:"remote_addr"`
	Transport         string      `json:"transport"`
	KeepAlive         uint16      `json:"keep_alive"`
	CleanStart        bool        `json:"clean_start"`
	Username          string      `json:"username,omitempty"`
	ConnectedAt       string      `json:"connected_at,omitempty"`
	ConnectedSeconds  int64       `json:"connected_seconds"`
	LastActive        string      `json:"last_active"`
	Subscriptions     []SubOption `json:"subscriptions"`
	SubscriptionCount int         `json:"subscription_count"`
	OfflineQueueLen   int         `json:"offline_queue_len"`
}

// clientConn wraps a single live TCP or WebSocket MQTT connection.
type clientConn struct {
	broker         *Broker
	conn           net.Conn
	br             *bufio.Reader
	bw             *bufio.Writer
	transport      string
	protoVersion   byte
	keepAlive      uint16
	receiveMaximum uint16
	session        *Session
	will           *willMessage
	topicAliasesIn map[uint16]string

	outCh              chan Packet
	closeCh            chan struct{}
	closeOnce          sync.Once
	gracefulDisconnect atomic.Bool
	takenOver          atomic.Bool
	writerDone         chan struct{}
}

func newClientConn(b *Broker, conn net.Conn, br *bufio.Reader, transport string) *clientConn {
	return &clientConn{
		broker:         b,
		conn:           conn,
		br:             br,
		bw:             bufio.NewWriterSize(conn, 32*1024),
		transport:      transport,
		receiveMaximum: defaultReceiveMaximum,
		topicAliasesIn: make(map[uint16]string),
		outCh:          make(chan Packet, clientOutChCapacity),
		closeCh:        make(chan struct{}),
		writerDone:     make(chan struct{}),
	}
}

func (c *clientConn) startWriter() {
	go func() {
		defer close(c.writerDone)
		for {
			select {
			case pkt := <-c.outCh:
				if err := WritePacket(c.bw, pkt, c.protoVersion); err != nil {
					c.close()
					return
				}
				// Coalesce flush while more packets are immediately queued.
				if len(c.outCh) == 0 {
					if err := c.bw.Flush(); err != nil {
						c.close()
						return
					}
				}
			case <-c.closeCh:
				// Drain any final control packet (e.g. CONNACK / DISCONNECT) best-effort,
				// stopping immediately on first write error so stalled connections exit fast.
				for {
					select {
					case pkt := <-c.outCh:
						if err := WritePacket(c.bw, pkt, c.protoVersion); err != nil {
							return
						}
					default:
						_ = c.bw.Flush()
						return
					}
				}
			}
		}
	}()
}

// trySend attempts a non-blocking enqueue, used for control-plane DISCONNECT notifications
// before close() so a stalled client can never deadlock Stop(), DisconnectClient(), or takeover.
func (c *clientConn) trySend(pkt Packet) bool {
	select {
	case <-c.closeCh:
		return false
	default:
	}
	select {
	case c.outCh <- pkt:
		return true
	default:
		return false
	}
}

func (c *clientConn) send(pkt Packet) bool {
	select {
	case <-c.closeCh:
		return false
	default:
	}
	// Fast path: non-blocking enqueue.
	select {
	case c.outCh <- pkt:
		return true
	case <-c.closeCh:
		return false
	default:
	}
	// Channel full: drop QoS 0 immediately so slow consumers never stall publisher fan-out.
	if pub, ok := pkt.(*PublishPacket); ok && pub.QoS == 0 {
		return false
	}
	// For QoS 1/2 or control packets, wait briefly; if consumer stays stalled, close it so
	// Broker.Publish and control paths never deadlock.
	timer := time.NewTimer(25 * time.Millisecond)
	defer timer.Stop()
	select {
	case c.outCh <- pkt:
		return true
	case <-c.closeCh:
		return false
	case <-timer.C:
		c.close()
		return false
	}
}

func (c *clientConn) sendSync(pkt Packet) error {
	raw, err := EncodePacket(pkt, c.protoVersion)
	if err != nil {
		return err
	}
	_, err = c.conn.Write(raw)
	return err
}

func (c *clientConn) close() {
	c.closeOnce.Do(func() {
		close(c.closeCh)
		_ = c.conn.Close()
	})
}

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

func (b *Broker) handleRawConn(raw net.Conn) {
	br := bufio.NewReaderSize(raw, 32*1024)
	transport := "tcp"
	conn := raw
	remoteAddr := connRemoteAddr(raw)

	// Auto-detect HTTP WebSocket upgrade ("GET ") on the same TCP listener.
	_ = raw.SetReadDeadline(time.Now().Add(15 * time.Second))
	peek, err := br.Peek(4)
	if err != nil {
		_ = raw.Close()
		return
	}
	if string(peek) == "GET " {
		wsc, err := upgradeWebSocket(raw, br)
		if err != nil {
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT websocket upgrade failed", err.Error())
			_ = raw.Close()
			return
		}
		transport = "ws"
		conn = wsc
		br = bufio.NewReaderSize(wsc, 32*1024)
	}

	c := newClientConn(b, conn, br, transport)
	writerStarted := false
	defer func() {
		c.close()
		if writerStarted {
			<-c.writerDone
		}
	}()

	// Step 1: Expect CONNECT packet.
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	firstPkt, err := ReadPacket(br, Proto311)
	if err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT failed reading CONNECT packet", err.Error())
		}
		return
	}
	connectPkt, ok := firstPkt.(*ConnectPacket)
	if !ok {
		b.errorCount.Add(1)
		b.logProtocolError("", remoteAddr, "MQTT first packet must be CONNECT", fmt.Sprintf("unexpected packet type %d", firstPkt.Type()))
		return
	}

	c.protoVersion = connectPkt.ProtocolVersion
	if connectPkt.ProtocolName != "MQTT" && connectPkt.ProtocolName != "MQIsdp" {
		b.errorCount.Add(1)
		b.logProtocolError(connectPkt.ClientID, remoteAddr, "MQTT invalid protocol name", fmt.Sprintf("invalid protocol name %q", connectPkt.ProtocolName))
		return
	}
	if connectPkt.ProtocolVersion != Proto311 && connectPkt.ProtocolVersion != Proto5 {
		rc := V3ConnUnacceptableProtocol
		if connectPkt.ProtocolVersion > Proto5 {
			c.protoVersion = Proto5
			rc = ReasonUnsupportedProtoVersion
		} else {
			c.protoVersion = Proto311
		}
		_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
		b.errorCount.Add(1)
		b.logProtocolError(connectPkt.ClientID, remoteAddr, "MQTT unsupported protocol version", fmt.Sprintf("unsupported protocol version %d", connectPkt.ProtocolVersion))
		return
	}

	// MidBox dev mode enforces no authentication: accept any username/password
	// (including empty credentials or MQTT 5.0 enhanced AuthMethod/AuthData).

	// Validate or assign ClientID.
	clientID := connectPkt.ClientID
	assignedClientID := ""
	if clientID == "" {
		if c.protoVersion == Proto311 && !connectPkt.CleanStart {
			_ = c.sendSync(&ConnAckPacket{ReasonCode: V3ConnIdentifierRejected})
			b.errorCount.Add(1)
			b.logProtocolError("", remoteAddr, "MQTT empty client_id rejected with CleanSession=0", "empty client_id requires CleanSession=1 in MQTT 3.1.1")
			return
		}
		clientID = generateClientID()
		if c.protoVersion == Proto5 {
			assignedClientID = clientID
		}
	}

	// MQTT 5.0 §3.1.2.11.3: Receive Maximum must not be 0.
	if c.protoVersion == Proto5 && connectPkt.Props != nil && connectPkt.Props.ReceiveMaximum != nil {
		if *connectPkt.Props.ReceiveMaximum == 0 {
			_ = c.sendSync(&ConnAckPacket{ReasonCode: ReasonProtocolError})
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT invalid ReceiveMaximum=0 in CONNECT", "receive maximum must not be 0")
			return
		}
		c.receiveMaximum = *connectPkt.Props.ReceiveMaximum
	}

	if connectPkt.WillFlag {
		if err := ValidatePublishTopic(connectPkt.WillTopic); err != nil {
			rc := ReasonTopicNameInvalid
			if c.protoVersion == Proto311 {
				rc = V3ConnNotAuthorized
			}
			_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT invalid will topic in CONNECT", err.Error())
			return
		}
		willProps := connectPkt.WillProps.Clone()
		var willDelay uint32
		if c.protoVersion == Proto5 && willProps != nil && willProps.WillDelayInterval != nil {
			willDelay = *willProps.WillDelayInterval
			willProps.WillDelayInterval = nil
			if willProps.IsEmpty() {
				willProps = nil
			}
		}
		c.will = &willMessage{
			Topic:         connectPkt.WillTopic,
			Payload:       append([]byte(nil), connectPkt.WillPayload...),
			QoS:           connectPkt.WillQoS,
			Retain:        connectPkt.WillRetain,
			Props:         willProps,
			DelayInterval: willDelay,
		}
	}

	c.keepAlive = connectPkt.KeepAlive
	session, sessionPresent, prevClient := b.attachSession(clientID, connectPkt, c)
	c.session = session

	// Disconnect taken-over client if one was active with the same ClientID.
	if prevClient != nil {
		prevClient.takenOver.Store(true)
		if prevClient.protoVersion == Proto5 {
			prevClient.trySend(&DisconnectPacket{ReasonCode: ReasonSessionTakenOver})
		}
		prevClient.close()
		b.logger.Warn("client.taken_over", fmt.Sprintf("MQTT client %q session taken over by %s", clientID, remoteAddr), map[string]any{
			"client_id":   clientID,
			"remote_addr": remoteAddr,
		})
	}

	// Send CONNACK.
	connAck := &ConnAckPacket{
		SessionPresent: sessionPresent,
		ReasonCode:     ReasonSuccess,
	}
	if c.protoVersion == Proto5 {
		maxQoS := byte(2)
		avail := byte(1)
		aliasMax := uint16(topicAliasMax)
		connAck.Props = &Properties{
			AssignedClientID:     assignedClientID,
			MaximumQoS:           &maxQoS,
			RetainAvailable:      &avail,
			WildcardSubAvailable: &avail,
			SubIDAvailable:       &avail,
			SharedSubAvailable:   &avail,
			TopicAliasMaximum:    &aliasMax,
		}
	}
	c.startWriter()
	writerStarted = true
	if !c.send(connAck) {
		b.detachClient(c)
		return
	}

	b.totalOps.Add(1)
	b.connectedClients.Add(1)
	defer func() {
		b.connectedClients.Add(-1)
		b.detachClient(c)
	}()

	// Replay queued offline & inflight messages for resumed persistent sessions.
	if sessionPresent {
		b.flushSessionQueue(session, c)
	}

	// Main packet read loop with KeepAlive deadline enforcement.
	for {
		if c.keepAlive > 0 {
			timeout := time.Duration(c.keepAlive) * time.Second * 3 / 2
			if timeout < 1500*time.Millisecond {
				timeout = 1500 * time.Millisecond
			}
			_ = conn.SetReadDeadline(time.Now().Add(timeout))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}

		pkt, err := ReadPacket(br, c.protoVersion)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				if c.protoVersion == Proto5 {
					c.trySend(&DisconnectPacket{ReasonCode: ReasonKeepAliveTimeout})
				}
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				b.errorCount.Add(1)
				b.logProtocolError(clientID, remoteAddr, "MQTT packet decode error", err.Error())
			}
			return
		}

		session.mu.Lock()
		session.LastActive = time.Now()
		session.mu.Unlock()
		b.totalOps.Add(1)

		switch p := pkt.(type) {
		case *PublishPacket:
			if !b.handleInboundPublish(c, p) {
				return
			}
		case *AckPacket:
			b.handleInboundAck(c, p)
		case *SubscribePacket:
			b.handleSubscribe(c, p)
		case *UnsubscribePacket:
			b.handleUnsubscribe(c, p)
		case *PingReqPacket:
			c.send(&PingRespPacket{})
		case *AuthPacket:
			// MidBox dev mode accepts any MQTT 5.0 AUTH / re-authentication packet.
			if c.protoVersion == Proto5 {
				c.send(&AuthPacket{ReasonCode: ReasonSuccess})
			}
		case *DisconnectPacket:
			if c.protoVersion == Proto5 && p.ReasonCode == ReasonDisconnectWithWill {
				// Client explicitly requested LWT publication on disconnect.
				c.gracefulDisconnect.Store(false)
			} else {
				c.gracefulDisconnect.Store(true)
			}
			if c.protoVersion == Proto5 && p.Props != nil && p.Props.SessionExpiryInterval != nil {
				session.mu.Lock()
				wasPersisted := session.persisted
				session.SessionExpiryInterval = *p.Props.SessionExpiryInterval
				if session.isPersistentLocked() {
					session.persisted = true
				}
				shouldMark := wasPersisted || session.persisted
				session.mu.Unlock()
				if shouldMark {
					b.sessionStore.MarkDirty()
				}
			}
			return
		case *ConnectPacket:
			// Duplicate CONNECT is a protocol error.
			b.errorCount.Add(1)
			b.logProtocolError(clientID, remoteAddr, "MQTT duplicate CONNECT packet", "duplicate CONNECT packet")
			return
		}
	}
}

func (b *Broker) attachSession(clientID string, pkt *ConnectPacket, c *clientConn) (*Session, bool, *clientConn) {
	var sessionExpiry uint32
	if pkt.ProtocolVersion == Proto5 {
		if pkt.Props != nil && pkt.Props.SessionExpiryInterval != nil {
			sessionExpiry = *pkt.Props.SessionExpiryInterval
		}
		// Per MQTT 5.0 §3.1.2.11.2, omitted SessionExpiryInterval defaults to 0 regardless of CleanStart.
	} else if !pkt.CleanStart {
		// MQTT 3.1.1 CleanSession=0 persists indefinitely until a CleanSession=1 reconnect.
		sessionExpiry = sessionExpiryInfinite
	}

	now := time.Now()
	b.sessionsMu.Lock()
	// Cancel any pending delayed Will timer atomically before attaching the new connection.
	b.cancelPendingWill(clientID)

	existing := b.sessions[clientID]
	var prevClient *clientConn
	sessionPresent := false
	markDirty := false
	expiredPrior := false

	if existing != nil {
		existing.mu.Lock()
		prevClient = existing.ActiveClient
		expiredOffline := prevClient == nil && existing.isExpiredLocked(now)
		expiredPrior = expiredOffline
		if pkt.CleanStart || expiredOffline {
			// Wipe old subscriptions from router and start a clean session.
			for filter := range existing.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			if existing.persisted {
				markDirty = true
			}
			existing.ActiveClient = nil
			existing.mu.Unlock()
			existing = newSession(clientID, pkt.CleanStart)
			b.sessions[clientID] = existing
		} else {
			sessionPresent = true
			existing.mu.Unlock()
		}
	} else {
		existing = newSession(clientID, pkt.CleanStart)
		b.sessions[clientID] = existing
	}

	existing.mu.Lock()
	existing.CleanStart = pkt.CleanStart
	existing.SessionExpiryInterval = sessionExpiry
	existing.ProtocolVersion = pkt.ProtocolVersion
	existing.KeepAlive = pkt.KeepAlive
	existing.Username = pkt.Username
	existing.RemoteAddr = connRemoteAddr(c.conn)
	existing.Transport = c.transport
	existing.ConnectedAt = now
	existing.LastActive = now
	existing.DisconnectedAt = 0
	existing.ActiveClient = c
	if existing.isPersistentLocked() {
		existing.persisted = true
		markDirty = true
	} else if existing.persisted {
		markDirty = true
	}
	existing.mu.Unlock()

	b.online.Store(clientID, c)
	b.sessionsMu.Unlock()

	if expiredPrior {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT session expired for client %q", clientID), map[string]any{
			"client_id": clientID,
		})
	}
	if markDirty {
		b.sessionStore.MarkDirty()
	}

	return existing, sessionPresent, prevClient
}

func (b *Broker) detachClient(c *clientConn) {
	if c.session == nil {
		return
	}
	sess := c.session
	clientID := sess.ClientID
	now := time.Now()

	// Detach ActiveClient and expire clean session BEFORE publishing LWT so a disconnecting
	// client subscribed to its own Will topic never receives LWT on its dying connection.
	var publishWillNow bool
	var markDirty bool

	b.sessionsMu.Lock()
	sess.mu.Lock()
	isActive := sess.ActiveClient == c
	sessionReplaced := b.sessions[clientID] != sess
	sessionExpiry := sess.SessionExpiryInterval

	if isActive {
		sess.ActiveClient = nil
		sess.LastActive = now
		if cur, ok := b.online.Load(clientID); ok && cur == c {
			b.online.Delete(clientID)
		}
		shouldExpire := !sess.isPersistentLocked()
		if shouldExpire {
			for filter := range sess.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			delete(b.sessions, clientID)
			if sess.persisted {
				markDirty = true
			}
		} else {
			sess.DisconnectedAt = now.UnixMilli()
			sess.persisted = true
			markDirty = true
		}

		if !c.gracefulDisconnect.Load() && c.will != nil {
			if c.protoVersion == Proto5 && c.will.DelayInterval > 0 {
				if shouldExpire || sessionExpiry == 0 {
					// MQTT 5.0 §3.1.3.2.2: session ends immediately -> publish Will immediately.
					publishWillNow = true
				} else {
					delaySec := c.will.DelayInterval
					if sessionExpiry < delaySec {
						delaySec = sessionExpiry
					}
					b.schedulePendingWill(clientID, c.will, time.Duration(delaySec)*time.Second)
				}
			} else {
				publishWillNow = true
			}
		}
	} else if !c.gracefulDisconnect.Load() && c.will != nil {
		// Connection was taken over by a newer connection with the same ClientID.
		if c.protoVersion == Proto5 && c.will.DelayInterval > 0 {
			// If the takeover replaced the session (CleanStart=true) or session expired immediately,
			// the old session ended so publish Will immediately; if the new connection resumed the
			// same session, suppress the delayed Will per MQTT 5.0 §3.1.3.2.2.
			if sessionReplaced || sessionExpiry == 0 {
				publishWillNow = true
			}
		} else {
			publishWillNow = true
		}
	}
	sess.mu.Unlock()
	b.sessionsMu.Unlock()

	if markDirty {
		b.sessionStore.MarkDirty()
	}
	if publishWillNow {
		b.publishWill(clientID, c.will)
	}
}

func (b *Broker) flushSessionQueue(sess *Session, c *clientConn) {
	var toSend []Packet
	now := time.Now()
	var markDirty bool

	sess.mu.Lock()
	if sess.ActiveClient != c {
		sess.mu.Unlock()
		return
	}
	// Re-send any unacknowledged inflight packets in deterministic PacketID order.
	if len(sess.InflightOut) > 0 {
		pids := make([]uint16, 0, len(sess.InflightOut))
		for pid := range sess.InflightOut {
			pids = append(pids, pid)
		}
		sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
		for _, pid := range pids {
			inf := sess.InflightOut[pid]
			if inf.state == inflightWaitPubComp {
				inf.sentAt = now
				toSend = append(toSend, &AckPacket{Kind: PacketPubRel, PacketID: pid, ReasonCode: ReasonSuccess})
				continue
			}
			dup, ok := preparePublishForSend(inf.pkt, inf.expiresAt, c.protoVersion, true, now)
			if !ok {
				delete(sess.InflightOut, pid)
				markDirty = true
				continue
			}
			inf.sentAt = now
			toSend = append(toSend, dup)
		}
	}
	// Drain offline queued QoS 1/2 messages up to client's ReceiveMaximum.
	drained := drainOfflineLocked(sess, c, now)
	if len(drained) > 0 {
		toSend = append(toSend, drained...)
		markDirty = true
	}
	shouldMark := markDirty && sess.persisted
	sess.mu.Unlock()

	if shouldMark {
		b.sessionStore.MarkDirty()
	}
	b.sendPackets(c, toSend)
}

func (b *Broker) handleInboundPublish(c *clientConn, pkt *PublishPacket) bool {
	// Resolve MQTT 5.0 Topic Alias.
	if c.protoVersion == Proto5 && pkt.Props != nil && pkt.Props.TopicAlias != nil {
		alias := *pkt.Props.TopicAlias
		if alias == 0 || alias > topicAliasMax {
			c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
			b.errorCount.Add(1)
			b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT invalid topic alias in PUBLISH", fmt.Sprintf("topic alias %d out of range", alias))
			return false
		}
		if pkt.Topic != "" {
			c.topicAliasesIn[alias] = pkt.Topic
		} else {
			resolved, ok := c.topicAliasesIn[alias]
			if !ok {
				c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
				b.errorCount.Add(1)
				b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT unregistered topic alias in PUBLISH", fmt.Sprintf("unknown topic alias %d", alias))
				return false
			}
			pkt.Topic = resolved
		}
	}

	if err := ValidatePublishTopic(pkt.Topic); err != nil {
		if c.protoVersion == Proto5 {
			c.send(&DisconnectPacket{ReasonCode: ReasonTopicNameInvalid})
		}
		b.errorCount.Add(1)
		b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT invalid publish topic", err.Error())
		return false
	}

	// TopicAlias is connection-local and MUST NOT be forwarded.
	if pkt.Props != nil && pkt.Props.TopicAlias != nil {
		pkt.Props = pkt.Props.Clone()
		pkt.Props.TopicAlias = nil
	}

	clientID := c.session.ClientID
	switch pkt.QoS {
	case 0:
		b.Publish(clientID, pkt, true)
	case 1:
		b.Publish(clientID, pkt, true)
		c.send(&AckPacket{Kind: PacketPubAck, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case 2:
		c.session.mu.Lock()
		_, dup := c.session.InflightIn[pkt.PacketID]
		if !dup {
			c.session.InflightIn[pkt.PacketID] = pkt
		}
		c.session.mu.Unlock()
		if !dup {
			b.Publish(clientID, pkt, true)
		}
		c.send(&AckPacket{Kind: PacketPubRec, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	}
	return true
}

func (b *Broker) handleInboundAck(c *clientConn, pkt *AckPacket) {
	sess := c.session
	now := time.Now()
	switch pkt.Kind {
	case PacketPubAck:
		var drained []Packet
		sess.mu.Lock()
		_, existed := sess.InflightOut[pkt.PacketID]
		delete(sess.InflightOut, pkt.PacketID)
		if sess.ActiveClient == c {
			drained = drainOfflineLocked(sess, c, now)
		}
		shouldMark := sess.persisted && (existed || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(c, drained)
	case PacketPubRec:
		if c.protoVersion == Proto5 && pkt.ReasonCode >= 0x80 {
			// MQTT 5.0 §4.3.3: PUBREC error reason code terminates the QoS 2 flow; do not send PUBREL.
			var drained []Packet
			sess.mu.Lock()
			_, existed := sess.InflightOut[pkt.PacketID]
			delete(sess.InflightOut, pkt.PacketID)
			if sess.ActiveClient == c {
				drained = drainOfflineLocked(sess, c, now)
			}
			shouldMark := sess.persisted && (existed || len(drained) > 0)
			sess.mu.Unlock()
			if shouldMark {
				b.sessionStore.MarkDirty()
			}
			b.sendPackets(c, drained)
			return
		}
		sess.mu.Lock()
		updated := false
		if inf, ok := sess.InflightOut[pkt.PacketID]; ok {
			inf.state = inflightWaitPubComp
			inf.sentAt = now
			updated = true
		}
		shouldMark := sess.persisted && updated
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		c.send(&AckPacket{Kind: PacketPubRel, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubRel:
		sess.mu.Lock()
		delete(sess.InflightIn, pkt.PacketID)
		sess.mu.Unlock()
		c.send(&AckPacket{Kind: PacketPubComp, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubComp:
		var drained []Packet
		sess.mu.Lock()
		_, existed := sess.InflightOut[pkt.PacketID]
		delete(sess.InflightOut, pkt.PacketID)
		if sess.ActiveClient == c {
			drained = drainOfflineLocked(sess, c, now)
		}
		shouldMark := sess.persisted && (existed || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(c, drained)
	}
}

func (b *Broker) handleSubscribe(c *clientConn, pkt *SubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Subscriptions))
	var retainedToDeliver []*queuedPublish
	subsChanged := false

	for i, sub := range pkt.Subscriptions {
		if err := ValidateTopicFilter(sub.Filter); err != nil {
			if c.protoVersion == Proto5 {
				codes[i] = ReasonTopicFilterInvalid
			} else {
				codes[i] = 0x80 // v3.1.1 Failure
			}
			continue
		}

		sess.mu.Lock()
		_, alreadyExisted := sess.Subs[sub.Filter]
		sess.Subs[sub.Filter] = sub
		if sess.persisted {
			subsChanged = true
		}
		sess.mu.Unlock()

		if err := b.router.Subscribe(sess.ClientID, sub); err != nil {
			if c.protoVersion == Proto5 {
				codes[i] = ReasonTopicFilterInvalid
			} else {
				codes[i] = 0x80
			}
			continue
		}
		codes[i] = sub.QoS

		// MQTT 5.0 §4.8.2: Do NOT send retained messages for shared subscriptions.
		isShared, _, _, _ := ParseSharedFilter(sub.Filter)
		if isShared {
			continue
		}
		// Respect MQTT 5.0 RetainHandling option.
		if sub.RetainHandling == 2 || (sub.RetainHandling == 1 && alreadyExisted) {
			continue
		}

		matchedRetained := b.matchAllRetained(sub.Filter)
		for _, rm := range matchedRetained {
			effQoS := rm.QoS
			if sub.QoS < effQoS {
				effQoS = sub.QoS
			}
			var props *Properties
			if c.protoVersion == Proto5 {
				props = &Properties{
					ContentType:     rm.ContentType,
					ResponseTopic:   rm.ResponseTopic,
					CorrelationData: append([]byte(nil), rm.Correlation...),
					UserProperties:  append([]UserProperty(nil), rm.UserProperties...),
				}
				if sub.SubID > 0 {
					sid := sub.SubID
					props.SubscriptionIdentifier = &sid
				}
				if rm.ExpiresAt != nil {
					rem := time.Until(*rm.ExpiresAt)
					if rem <= 0 {
						continue
					}
					sec := uint32(rem.Seconds())
					if sec == 0 {
						sec = 1
					}
					props.MessageExpiryInterval = &sec
				}
				if props.IsEmpty() {
					props = nil
				}
			}
			var expCopy *time.Time
			if rm.ExpiresAt != nil {
				t := *rm.ExpiresAt
				expCopy = &t
			}
			retainedToDeliver = append(retainedToDeliver, &queuedPublish{
				pkt: &PublishPacket{
					Topic:   rm.Topic,
					Payload: append([]byte(nil), rm.Payload...),
					QoS:     effQoS,
					Retain:  true,
					Props:   props,
				},
				expiresAt: expCopy,
			})
		}
	}

	if subsChanged {
		b.sessionStore.MarkDirty()
	}

	c.send(&SubAckPacket{
		PacketID:    pkt.PacketID,
		ReasonCodes: codes,
	})

	for _, item := range retainedToDeliver {
		b.deliverToSession(sess, item.pkt, item.expiresAt)
	}
}

func (b *Broker) handleUnsubscribe(c *clientConn, pkt *UnsubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Filters))
	subsChanged := false
	for i, filter := range pkt.Filters {
		sess.mu.Lock()
		_, existed := sess.Subs[filter]
		delete(sess.Subs, filter)
		if existed && sess.persisted {
			subsChanged = true
		}
		sess.mu.Unlock()
		removed := b.router.Unsubscribe(sess.ClientID, filter)
		if existed || removed {
			codes[i] = ReasonSuccess
		} else {
			codes[i] = ReasonNoSubscriptionExisted
		}
	}
	if subsChanged {
		b.sessionStore.MarkDirty()
	}
	c.send(&UnsubAckPacket{
		PacketID:    pkt.PacketID,
		ReasonCodes: codes,
	})
}

func (b *Broker) matchAllRetained(filter string) []*RetainedMessage {
	out := b.retained.Match(filter)
	if strings.HasPrefix(filter, "$") {
		b.sysMu.RLock()
		for topic, rm := range b.sysRetained {
			if MatchTopicFilter(filter, topic) {
				out = append(out, rm)
			}
		}
		b.sysMu.RUnlock()
		sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	}
	return out
}

// Publish routes a message through the broker, updates retained storage & ring buffer,
// and delivers to all matching subscribers. Returns (ringSeq, matchedSubscribers).
func (b *Broker) Publish(publisherID string, pkt *PublishPacket, recordUserStream bool) (uint64, int) {
	isSys := strings.HasPrefix(pkt.Topic, "$SYS/")
	now := time.Now()

	if !isSys {
		b.messagesReceived.Add(1)
	}

	var contentType string
	var responseTopic string
	var corrData []byte
	var userProps []UserProperty
	var expiresAt *time.Time
	if pkt.Props != nil {
		contentType = pkt.Props.ContentType
		responseTopic = pkt.Props.ResponseTopic
		corrData = pkt.Props.CorrelationData
		userProps = pkt.Props.UserProperties
		if pkt.Props.MessageExpiryInterval != nil && *pkt.Props.MessageExpiryInterval > 0 {
			exp := now.Add(time.Duration(*pkt.Props.MessageExpiryInterval) * time.Second)
			expiresAt = &exp
		}
	}

	// Handle retained message storage.
	if pkt.Retain {
		if isSys {
			b.sysMu.Lock()
			if len(pkt.Payload) == 0 {
				delete(b.sysRetained, pkt.Topic)
			} else {
				b.sysRetained[pkt.Topic] = &RetainedMessage{
					Topic:     pkt.Topic,
					Payload:   append([]byte(nil), pkt.Payload...),
					QoS:       pkt.QoS,
					ClientID:  publisherID,
					UpdatedAt: now,
				}
			}
			b.sysMu.Unlock()
		} else {
			if len(pkt.Payload) == 0 {
				_, _ = b.retained.Delete(pkt.Topic)
			} else {
				_ = b.retained.Set(&RetainedMessage{
					Topic:          pkt.Topic,
					Payload:        pkt.Payload,
					QoS:            pkt.QoS,
					ClientID:       publisherID,
					UpdatedAt:      now,
					ContentType:    contentType,
					ResponseTopic:  responseTopic,
					Correlation:    corrData,
					UserProperties: userProps,
					ExpiresAt:      expiresAt,
				})
			}
		}
	}

	var seq uint64
	if recordUserStream && !isSys {
		sm := b.ring.Append(pkt.Topic, pkt.Payload, pkt.QoS, pkt.Retain, publisherID, contentType)
		seq = sm.Seq
		b.topics.Record(pkt.Topic, pkt.QoS, len(pkt.Payload), now)
	}

	matched := b.router.Match(pkt.Topic, b.isClientOnline)
	delivered := 0
	for _, sub := range matched {
		if sub.NoLocal && sub.ClientID == publisherID {
			continue
		}
		b.sessionsMu.RLock()
		target := b.sessions[sub.ClientID]
		b.sessionsMu.RUnlock()
		if target == nil {
			continue
		}

		effQoS := pkt.QoS
		if sub.QoS < effQoS {
			effQoS = sub.QoS
		}
		outRetain := false
		if sub.RetainAsPublished {
			outRetain = pkt.Retain
		}

		var outProps *Properties
		if pkt.Props != nil {
			outProps = pkt.Props.Clone()
		}
		if sub.SubID > 0 {
			if outProps == nil {
				outProps = &Properties{}
			}
			sid := sub.SubID
			outProps.SubscriptionIdentifier = &sid
		}

		out := &PublishPacket{
			Topic:   pkt.Topic,
			Payload: pkt.Payload,
			QoS:     effQoS,
			Retain:  outRetain,
			Props:   outProps,
		}
		if b.deliverToSession(target, out, expiresAt) {
			delivered++
		}
	}
	return seq, delivered
}

func (b *Broker) deliverToSession(sess *Session, pkt *PublishPacket, expiresAt *time.Time) bool {
	now := time.Now()
	sess.mu.Lock()
	active := sess.ActiveClient
	if active != nil {
		if pkt.QoS == 0 {
			out := *pkt
			if active.protoVersion != Proto5 {
				out.Props = nil
			}
			sess.mu.Unlock()
			if active.send(&out) {
				b.messagesSent.Add(1)
				return true
			}
			return false
		}

		receiveMax := int(active.receiveMaximum)
		if receiveMax <= 0 {
			receiveMax = int(defaultReceiveMaximum)
		}

		if len(sess.InflightOut) < receiveMax && len(sess.OfflineQueue) == 0 {
			out := clonePublishPacket(pkt)
			if active.protoVersion != Proto5 {
				out.Props = nil
			}
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:       out,
				state:     st,
				sentAt:    now,
				expiresAt: cloneTimePtr(expiresAt),
			}
			shouldMark := sess.persisted
			sess.mu.Unlock()
			if shouldMark {
				b.sessionStore.MarkDirty()
			}
			if active.send(out) {
				b.messagesSent.Add(1)
				return true
			}
			return false
		}

		// ReceiveMaximum reached (or pending queue already non-empty): preserve FIFO order.
		queued := false
		if len(sess.OfflineQueue) < maxOfflineQueue {
			sess.OfflineQueue = append(sess.OfflineQueue, &queuedPublish{
				pkt:       clonePublishPacket(pkt),
				expiresAt: cloneTimePtr(expiresAt),
			})
			queued = true
		}
		drained := drainOfflineLocked(sess, active, now)
		shouldMark := sess.persisted && (queued || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(active, drained)
		return queued || len(drained) > 0
	}

	// Client is offline with a persistent session: queue QoS 1 & 2 messages.
	if pkt.QoS > 0 && len(sess.OfflineQueue) < maxOfflineQueue {
		sess.OfflineQueue = append(sess.OfflineQueue, &queuedPublish{
			pkt:       clonePublishPacket(pkt),
			expiresAt: cloneTimePtr(expiresAt),
		})
		shouldMark := sess.persisted
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		return true
	}
	sess.mu.Unlock()
	return false
}

func (b *Broker) sendPackets(c *clientConn, pkts []Packet) {
	for _, pkt := range pkts {
		if c.send(pkt) {
			if _, ok := pkt.(*PublishPacket); ok {
				b.messagesSent.Add(1)
			}
		}
	}
}

func clonePublishPacket(pkt *PublishPacket) *PublishPacket {
	cp := *pkt
	if pkt.Payload != nil {
		cp.Payload = append([]byte(nil), pkt.Payload...)
	}
	if pkt.Props != nil {
		cp.Props = pkt.Props.Clone()
	}
	return &cp
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func preparePublishForSend(pkt *PublishPacket, expiresAt *time.Time, proto byte, dup bool, now time.Time) (*PublishPacket, bool) {
	if expiresAt != nil && now.After(*expiresAt) {
		return nil, false
	}
	out := *pkt
	out.Dup = dup
	if proto != Proto5 {
		out.Props = nil
		return &out, true
	}
	if out.Props != nil {
		out.Props = out.Props.Clone()
	}
	if expiresAt != nil {
		rem := expiresAt.Sub(now)
		sec := uint32(rem / time.Second)
		if sec == 0 && rem > 0 {
			sec = 1
		}
		if out.Props == nil {
			out.Props = &Properties{}
		}
		out.Props.MessageExpiryInterval = &sec
	}
	return &out, true
}

// drainOfflineLocked pops pending QoS 1/2 messages from sess.OfflineQueue while
// len(sess.InflightOut) < c.receiveMaximum. Caller must hold sess.mu.
func drainOfflineLocked(sess *Session, c *clientConn, now time.Time) []Packet {
	if len(sess.OfflineQueue) == 0 || c == nil {
		return nil
	}
	receiveMax := int(c.receiveMaximum)
	if receiveMax <= 0 {
		receiveMax = int(defaultReceiveMaximum)
	}
	var toSend []Packet
	consumed := 0
	for consumed < len(sess.OfflineQueue) {
		if len(sess.InflightOut) >= receiveMax {
			break
		}
		q := sess.OfflineQueue[consumed]
		consumed++
		if q == nil || q.pkt == nil {
			continue
		}
		out, ok := preparePublishForSend(q.pkt, q.expiresAt, c.protoVersion, false, now)
		if !ok {
			continue
		}
		if out.QoS > 0 {
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:       out,
				state:     st,
				sentAt:    now,
				expiresAt: cloneTimePtr(q.expiresAt),
			}
		}
		toSend = append(toSend, out)
	}
	if consumed > 0 {
		if consumed == len(sess.OfflineQueue) {
			for i := range sess.OfflineQueue {
				sess.OfflineQueue[i] = nil
			}
			sess.OfflineQueue = sess.OfflineQueue[:0]
		} else {
			n := copy(sess.OfflineQueue, sess.OfflineQueue[consumed:])
			for i := n; i < len(sess.OfflineQueue); i++ {
				sess.OfflineQueue[i] = nil
			}
			sess.OfflineQueue = sess.OfflineQueue[:n]
		}
	}
	return toSend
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

// ---- Delayed Will Timers (MQTT 5.0 §3.1.3.2.2) ----

func (b *Broker) schedulePendingWill(clientID string, will *willMessage, delay time.Duration) {
	b.willMu.Lock()
	defer b.willMu.Unlock()
	if b.closed.Load() {
		return
	}
	if old := b.pendingWills[clientID]; old != nil {
		old.timer.Stop()
	}
	b.willGen++
	gen := b.willGen
	pw := &pendingWill{
		gen:  gen,
		will: will,
	}
	pw.timer = time.AfterFunc(delay, func() {
		b.firePendingWill(clientID, gen)
	})
	b.pendingWills[clientID] = pw
}

func (b *Broker) firePendingWill(clientID string, gen uint64) {
	b.willMu.Lock()
	if b.closed.Load() {
		b.willMu.Unlock()
		return
	}
	pw := b.pendingWills[clientID]
	if pw == nil || pw.gen != gen {
		b.willMu.Unlock()
		return
	}
	delete(b.pendingWills, clientID)
	will := pw.will
	b.willMu.Unlock()

	b.publishWill(clientID, will)
}

func (b *Broker) cancelPendingWill(clientID string) {
	b.willMu.Lock()
	if pw := b.pendingWills[clientID]; pw != nil {
		pw.timer.Stop()
		delete(b.pendingWills, clientID)
	}
	b.willMu.Unlock()
}

func (b *Broker) popPendingWill(clientID string) *willMessage {
	b.willMu.Lock()
	defer b.willMu.Unlock()
	pw := b.pendingWills[clientID]
	if pw == nil {
		return nil
	}
	pw.timer.Stop()
	delete(b.pendingWills, clientID)
	return pw.will
}

func (b *Broker) cancelAllPendingWills() {
	b.willMu.Lock()
	for cid, pw := range b.pendingWills {
		pw.timer.Stop()
		delete(b.pendingWills, cid)
	}
	b.willMu.Unlock()
}

func (b *Broker) publishWill(clientID string, w *willMessage) {
	if w == nil || b.closed.Load() {
		return
	}
	willPkt := &PublishPacket{
		Topic:   w.Topic,
		Payload: append([]byte(nil), w.Payload...),
		QoS:     w.QoS,
		Retain:  w.Retain,
		Props:   w.Props.Clone(),
	}
	b.Publish(clientID, willPkt, true)
	b.logger.Info("lwt.published", fmt.Sprintf("MQTT published LWT for client %q on topic %q", clientID, w.Topic), map[string]any{
		"client_id": clientID,
		"topic":     w.Topic,
		"qos":       int(w.QoS),
		"retain":    w.Retain,
	})
}

// ---- Background Loops: Session Expiry Reaper, QoS Retry & Debounced Persistence ----

func (b *Broker) reapLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	nextTick := func() time.Duration {
		iv := time.Duration(b.reapIntervalNs.Load())
		if iv < 20*time.Millisecond {
			iv = 20 * time.Millisecond
		}
		return iv
	}
	timer := time.NewTimer(nextTick())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			b.reapExpiredSessions(time.Now())
			timer.Reset(nextTick())
		case <-b.reapResetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nextTick())
		case <-stopCh:
			return
		}
	}
}

func (b *Broker) reapExpiredSessions(now time.Time) int {
	type expiredWill struct {
		clientID string
		will     *willMessage
	}
	var wills []expiredWill
	var expiredIDs []string
	reaped := 0
	markDirty := false

	b.sessionsMu.Lock()
	for cid, sess := range b.sessions {
		sess.mu.Lock()
		if sess.ActiveClient == nil && sess.isExpiredLocked(now) {
			for filter := range sess.Subs {
				b.router.Unsubscribe(cid, filter)
			}
			delete(b.sessions, cid)
			reaped++
			expiredIDs = append(expiredIDs, cid)
			if sess.persisted {
				markDirty = true
			}
			if w := b.popPendingWill(cid); w != nil {
				wills = append(wills, expiredWill{clientID: cid, will: w})
			}
		}
		sess.mu.Unlock()
	}
	b.sessionsMu.Unlock()

	if markDirty {
		b.sessionStore.MarkDirty()
	}
	for _, cid := range expiredIDs {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT session expired for client %q", cid), map[string]any{
			"client_id": cid,
		})
	}
	for _, ew := range wills {
		b.publishWill(ew.clientID, ew.will)
	}
	return reaped
}

func (b *Broker) retryLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	nextTick := func() time.Duration {
		iv := time.Duration(b.retryIntervalNs.Load())
		tick := iv / 2
		if tick < 10*time.Millisecond {
			tick = 10 * time.Millisecond
		}
		if tick > time.Second {
			tick = time.Second
		}
		return tick
	}
	timer := time.NewTimer(nextTick())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			b.retryInflight(time.Now())
			timer.Reset(nextTick())
		case <-b.retryResetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nextTick())
		case <-stopCh:
			return
		}
	}
}

func (b *Broker) retryInflight(now time.Time) {
	retryIv := time.Duration(b.retryIntervalNs.Load())
	if retryIv <= 0 {
		retryIv = defaultRetryInterval
	}

	b.sessionsMu.RLock()
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.sessionsMu.RUnlock()

	for _, sess := range sessions {
		var toSend []Packet
		sess.mu.Lock()
		active := sess.ActiveClient
		if active == nil || len(sess.InflightOut) == 0 {
			sess.mu.Unlock()
			continue
		}
		pids := make([]uint16, 0, len(sess.InflightOut))
		for pid, inf := range sess.InflightOut {
			if now.Sub(inf.sentAt) >= retryIv {
				pids = append(pids, pid)
			}
		}
		expiredAny := false
		if len(pids) > 0 {
			sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
			for _, pid := range pids {
				inf := sess.InflightOut[pid]
				if inf.state == inflightWaitPubComp {
					inf.sentAt = now
					toSend = append(toSend, &AckPacket{Kind: PacketPubRel, PacketID: pid, ReasonCode: ReasonSuccess})
					continue
				}
				dup, ok := preparePublishForSend(inf.pkt, inf.expiresAt, active.protoVersion, true, now)
				if !ok {
					delete(sess.InflightOut, pid)
					expiredAny = true
					continue
				}
				inf.sentAt = now
				toSend = append(toSend, dup)
			}
			if expiredAny {
				toSend = append(toSend, drainOfflineLocked(sess, active, now)...)
			}
		}
		shouldMark := expiredAny && sess.persisted
		sess.mu.Unlock()

		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		if len(toSend) > 0 {
			b.sendPackets(active, toSend)
		}
	}
}

func (b *Broker) sessionPersistLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	var debounce *time.Timer
	var debounceC <-chan time.Time
	defer func() {
		if debounce != nil {
			debounce.Stop()
		}
	}()
	for {
		select {
		case <-b.sessionStore.NotifyCh():
			if debounce == nil {
				debounce = time.NewTimer(sessionPersistDebounce)
				debounceC = debounce.C
			}
		case <-debounceC:
			debounce = nil
			debounceC = nil
			_ = b.FlushSessions(false)
		case <-stopCh:
			return
		}
	}
}

// ---- Persistent Session Load & Snapshot ----

func (b *Broker) loadPersistedSessions() error {
	list, err := b.sessionStore.Load()
	if err != nil || len(list) == 0 {
		return err
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	pruned := false
	var expiredIDs []string

	b.sessionsMu.Lock()
	for _, ps := range list {
		if ps.ClientID == "" {
			pruned = true
			continue
		}
		proto := ps.Proto
		if proto != Proto311 && proto != Proto5 {
			proto = Proto311
		}
		expiry := ps.SessionExpiryInterval
		if proto == Proto311 {
			expiry = sessionExpiryInfinite
		}
		if expiry == 0 {
			pruned = true
			continue
		}
		disconnAt := ps.DisconnectedAt
		if disconnAt > 0 && expiry != sessionExpiryInfinite && nowMs-disconnAt >= int64(expiry)*1000 {
			pruned = true
			expiredIDs = append(expiredIDs, ps.ClientID)
			continue
		}
		if disconnAt == 0 {
			disconnAt = nowMs
		}

		sess := newSession(ps.ClientID, false)
		sess.ProtocolVersion = proto
		sess.SessionExpiryInterval = expiry
		sess.DisconnectedAt = disconnAt
		sess.LastActive = time.UnixMilli(disconnAt)
		sess.persisted = true
		if ps.NextPacketID > 0 {
			sess.NextPacketID = ps.NextPacketID
		}

		for _, sub := range ps.Subscriptions {
			if err := b.router.Subscribe(ps.ClientID, sub); err == nil {
				sess.Subs[sub.Filter] = sub
			}
		}
		for _, pq := range ps.OfflineQueue {
			if len(sess.OfflineQueue) >= maxOfflineQueue {
				break
			}
			qp := persistedToQueued(pq, now)
			if qp == nil {
				pruned = true
				continue
			}
			sess.OfflineQueue = append(sess.OfflineQueue, qp)
		}
		for _, pi := range ps.InflightOut {
			pid, inf := persistedToInflight(pi, now)
			if inf == nil || pid == 0 {
				pruned = true
				continue
			}
			sess.InflightOut[pid] = inf
		}
		b.sessions[ps.ClientID] = sess
	}
	b.sessionsMu.Unlock()

	for _, cid := range expiredIDs {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT persisted session expired for client %q", cid), map[string]any{
			"client_id": cid,
		})
	}
	if pruned {
		b.sessionStore.MarkDirty()
	}
	return nil
}

func (b *Broker) snapshotPersistentSessions() []PersistedSession {
	now := time.Now()

	b.sessionsMu.RLock()
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.sessionsMu.RUnlock()

	out := make([]PersistedSession, 0, len(sessions))
	for _, s := range sessions {
		s.mu.Lock()
		if !s.isPersistentLocked() || (s.ActiveClient == nil && s.isExpiredLocked(now)) {
			s.mu.Unlock()
			continue
		}
		subs := make([]SubOption, 0, len(s.Subs))
		for _, sub := range s.Subs {
			subs = append(subs, sub)
		}
		sort.Slice(subs, func(i, j int) bool { return subs[i].Filter < subs[j].Filter })

		var offline []PersistedPublish
		if len(s.OfflineQueue) > 0 {
			offline = make([]PersistedPublish, 0, len(s.OfflineQueue))
			for _, q := range s.OfflineQueue {
				if q == nil || q.pkt == nil {
					continue
				}
				if q.expiresAt != nil && now.After(*q.expiresAt) {
					continue
				}
				offline = append(offline, queuedToPersisted(q))
			}
		}

		var inflight []PersistedInflight
		if len(s.InflightOut) > 0 {
			pids := make([]uint16, 0, len(s.InflightOut))
			for pid := range s.InflightOut {
				pids = append(pids, pid)
			}
			sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
			inflight = make([]PersistedInflight, 0, len(pids))
			for _, pid := range pids {
				inf := s.InflightOut[pid]
				if inf == nil || inf.pkt == nil {
					continue
				}
				if inf.expiresAt != nil && now.After(*inf.expiresAt) {
					continue
				}
				inflight = append(inflight, inflightToPersisted(pid, inf))
			}
		}

		ps := PersistedSession{
			ClientID:              s.ClientID,
			Proto:                 s.ProtocolVersion,
			SessionExpiryInterval: s.SessionExpiryInterval,
			DisconnectedAt:        s.DisconnectedAt,
			Subscriptions:         subs,
			OfflineQueue:          offline,
			InflightOut:           inflight,
			NextPacketID:          s.NextPacketID,
		}
		s.mu.Unlock()
		out = append(out, ps)
	}
	return out
}

func propertiesToPersisted(p *Properties) *PersistedProperties {
	if p == nil || p.IsEmpty() {
		return nil
	}
	pp := &PersistedProperties{
		ContentType:   p.ContentType,
		ResponseTopic: p.ResponseTopic,
	}
	if p.PayloadFormatIndicator != nil {
		v := *p.PayloadFormatIndicator
		pp.PayloadFormatIndicator = &v
	}
	if p.MessageExpiryInterval != nil {
		v := *p.MessageExpiryInterval
		pp.MessageExpiryInterval = &v
	}
	if len(p.CorrelationData) > 0 {
		pp.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if p.SubscriptionIdentifier != nil {
		v := *p.SubscriptionIdentifier
		pp.SubscriptionIdentifier = &v
	}
	if len(p.UserProperties) > 0 {
		pp.UserProperties = append([]UserProperty(nil), p.UserProperties...)
	}
	if pp.PayloadFormatIndicator == nil && pp.MessageExpiryInterval == nil &&
		pp.ContentType == "" && pp.ResponseTopic == "" &&
		len(pp.CorrelationData) == 0 && pp.SubscriptionIdentifier == nil &&
		len(pp.UserProperties) == 0 {
		return nil
	}
	return pp
}

func persistedToProperties(pp *PersistedProperties) *Properties {
	if pp == nil {
		return nil
	}
	p := &Properties{
		ContentType:   pp.ContentType,
		ResponseTopic: pp.ResponseTopic,
	}
	if pp.PayloadFormatIndicator != nil {
		v := *pp.PayloadFormatIndicator
		p.PayloadFormatIndicator = &v
	}
	if pp.MessageExpiryInterval != nil {
		v := *pp.MessageExpiryInterval
		p.MessageExpiryInterval = &v
	}
	if len(pp.CorrelationData) > 0 {
		p.CorrelationData = append([]byte(nil), pp.CorrelationData...)
	}
	if pp.SubscriptionIdentifier != nil {
		v := *pp.SubscriptionIdentifier
		p.SubscriptionIdentifier = &v
	}
	if len(pp.UserProperties) > 0 {
		p.UserProperties = append([]UserProperty(nil), pp.UserProperties...)
	}
	if p.IsEmpty() {
		return nil
	}
	return p
}

func queuedToPersisted(q *queuedPublish) PersistedPublish {
	pp := PersistedPublish{
		Topic:    q.pkt.Topic,
		Payload:  append([]byte(nil), q.pkt.Payload...),
		QoS:      q.pkt.QoS,
		Retain:   q.pkt.Retain,
		PacketID: q.pkt.PacketID,
		Props:    propertiesToPersisted(q.pkt.Props),
	}
	if q.expiresAt != nil {
		pp.ExpiresAtMs = q.expiresAt.UnixMilli()
	}
	return pp
}

func persistedToQueued(pp PersistedPublish, now time.Time) *queuedPublish {
	if pp.Topic == "" {
		return nil
	}
	var exp *time.Time
	if pp.ExpiresAtMs > 0 {
		t := time.UnixMilli(pp.ExpiresAtMs)
		if now.After(t) {
			return nil
		}
		exp = &t
	}
	return &queuedPublish{
		pkt: &PublishPacket{
			Topic:    pp.Topic,
			Payload:  append([]byte(nil), pp.Payload...),
			QoS:      pp.QoS,
			Retain:   pp.Retain,
			PacketID: pp.PacketID,
			Props:    persistedToProperties(pp.Props),
		},
		expiresAt: exp,
	}
}

func inflightToPersisted(pid uint16, inf *inflightOut) PersistedInflight {
	pi := PersistedInflight{
		PacketID: pid,
		State:    uint8(inf.state),
		Publish: queuedToPersisted(&queuedPublish{
			pkt:       inf.pkt,
			expiresAt: inf.expiresAt,
		}),
	}
	if !inf.sentAt.IsZero() {
		pi.SentAtMs = inf.sentAt.UnixMilli()
	}
	return pi
}

func persistedToInflight(pi PersistedInflight, now time.Time) (uint16, *inflightOut) {
	qp := persistedToQueued(pi.Publish, now)
	if qp == nil {
		return 0, nil
	}
	qp.pkt.PacketID = pi.PacketID
	st := inflightState(pi.State)
	if st != inflightWaitPubAck && st != inflightWaitPubRec && st != inflightWaitPubComp {
		st = inflightWaitPubAck
		if qp.pkt.QoS == 2 {
			st = inflightWaitPubRec
		}
	}
	sentAt := now
	if pi.SentAtMs > 0 {
		sentAt = time.UnixMilli(pi.SentAtMs)
	}
	return pi.PacketID, &inflightOut{
		pkt:       qp.pkt,
		state:     st,
		sentAt:    sentAt,
		expiresAt: qp.expiresAt,
	}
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
