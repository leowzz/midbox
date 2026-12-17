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
)

const (
	maxOfflineQueue     = 1000
	clientOutChCapacity = 4096
	topicAliasMax       = 64
)

type inflightState uint8

const (
	inflightWaitPubAck inflightState = iota + 1
	inflightWaitPubRec
	inflightWaitPubComp
)

type inflightOut struct {
	pkt    *PublishPacket
	state  inflightState
	sentAt time.Time
}

type willMessage struct {
	Topic   string
	Payload []byte
	QoS     byte
	Retain  bool
	Props   *Properties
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

	Subs         map[string]SubOption
	OfflineQueue []*PublishPacket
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
	username        string
	password        string
	persistRetained bool

	router   *TopicRouter
	retained *RetainedStore
	ring     *MessageRing
	topics   *TopicTracker

	sessionsMu sync.RWMutex
	sessions   map[string]*Session
	online     sync.Map // clientID -> *clientConn (lock-free lookup for router)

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
	Username        string
	Password        string
	DataDir         string
	MaxMessageRing  int
	PersistRetained bool
}

func newBroker(cfg brokerConfig) (*Broker, error) {
	ret := NewRetainedStore(cfg.DataDir, cfg.PersistRetained)
	if err := ret.Load(); err != nil {
		return nil, fmt.Errorf("load retained messages: %w", err)
	}
	return &Broker{
		username:        cfg.Username,
		password:        cfg.Password,
		persistRetained: cfg.PersistRetained,
		router:          NewTopicRouter(),
		retained:        ret,
		ring:            NewMessageRing(cfg.MaxMessageRing),
		topics:          NewTopicTracker(),
		sessions:        make(map[string]*Session),
		sysRetained:     make(map[string]*RetainedMessage),
		startedAt:       time.Now(),
	}, nil
}

func (b *Broker) isClientOnline(clientID string) bool {
	_, ok := b.online.Load(clientID)
	return ok
}

func (b *Broker) handleRawConn(raw net.Conn) {
	br := bufio.NewReaderSize(raw, 32*1024)
	transport := "tcp"
	conn := raw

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
		}
		return
	}
	connectPkt, ok := firstPkt.(*ConnectPacket)
	if !ok {
		b.errorCount.Add(1)
		return
	}

	c.protoVersion = connectPkt.ProtocolVersion
	if connectPkt.ProtocolName != "MQTT" && connectPkt.ProtocolName != "MQIsdp" {
		b.errorCount.Add(1)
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
		return
	}

	// Validate authentication if configured.
	if b.username != "" || b.password != "" {
		if connectPkt.Username != b.username || connectPkt.Password != b.password {
			rc := V3ConnBadUsernameOrPassword
			if c.protoVersion == Proto5 {
				rc = ReasonBadUserNameOrPassword
			}
			_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
			b.errorCount.Add(1)
			return
		}
	}

	// Validate or assign ClientID.
	clientID := connectPkt.ClientID
	assignedClientID := ""
	if clientID == "" {
		if c.protoVersion == Proto311 && !connectPkt.CleanStart {
			_ = c.sendSync(&ConnAckPacket{ReasonCode: V3ConnIdentifierRejected})
			b.errorCount.Add(1)
			return
		}
		clientID = generateClientID()
		if c.protoVersion == Proto5 {
			assignedClientID = clientID
		}
	}

	if connectPkt.WillFlag {
		if err := ValidatePublishTopic(connectPkt.WillTopic); err != nil {
			rc := ReasonTopicNameInvalid
			if c.protoVersion == Proto311 {
				rc = V3ConnNotAuthorized
			}
			_ = c.sendSync(&ConnAckPacket{ReasonCode: rc})
			b.errorCount.Add(1)
			return
		}
		c.will = &willMessage{
			Topic:   connectPkt.WillTopic,
			Payload: append([]byte(nil), connectPkt.WillPayload...),
			QoS:     connectPkt.WillQoS,
			Retain:  connectPkt.WillRetain,
			Props:   connectPkt.WillProps.Clone(),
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
		case *DisconnectPacket:
			if c.protoVersion == Proto5 && p.ReasonCode == ReasonDisconnectWithWill {
				// Client explicitly requested LWT publication on disconnect.
				c.gracefulDisconnect.Store(false)
			} else {
				c.gracefulDisconnect.Store(true)
			}
			if c.protoVersion == Proto5 && p.Props != nil && p.Props.SessionExpiryInterval != nil {
				session.mu.Lock()
				session.SessionExpiryInterval = *p.Props.SessionExpiryInterval
				session.mu.Unlock()
			}
			return
		case *ConnectPacket:
			// Duplicate CONNECT is a protocol error.
			b.errorCount.Add(1)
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
		sessionExpiry = 0xFFFFFFFF
	}

	b.sessionsMu.Lock()
	existing := b.sessions[clientID]
	var prevClient *clientConn
	sessionPresent := false

	if existing != nil {
		existing.mu.Lock()
		prevClient = existing.ActiveClient
		if pkt.CleanStart {
			// Wipe old subscriptions from router and start a clean session.
			for filter := range existing.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			existing.ActiveClient = nil
			existing.mu.Unlock()
			existing = newSession(clientID, true)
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
	existing.RemoteAddr = c.conn.RemoteAddr().String()
	existing.Transport = c.transport
	existing.ConnectedAt = time.Now()
	existing.LastActive = time.Now()
	existing.ActiveClient = c
	existing.mu.Unlock()

	b.online.Store(clientID, c)
	b.sessionsMu.Unlock()

	return existing, sessionPresent, prevClient
}

func (b *Broker) detachClient(c *clientConn) {
	if c.session == nil {
		return
	}
	sess := c.session
	clientID := sess.ClientID

	// Detach ActiveClient and expire clean session BEFORE publishing LWT so a disconnecting
	// client subscribed to its own Will topic never receives LWT on its dying connection.
	b.sessionsMu.Lock()
	sess.mu.Lock()
	if sess.ActiveClient == c {
		sess.ActiveClient = nil
		sess.LastActive = time.Now()
		if cur, ok := b.online.Load(clientID); ok && cur == c {
			b.online.Delete(clientID)
		}
		shouldExpire := (sess.ProtocolVersion == Proto311 && sess.CleanStart) ||
			(sess.ProtocolVersion == Proto5 && sess.SessionExpiryInterval == 0)
		if shouldExpire {
			for filter := range sess.Subs {
				b.router.Unsubscribe(clientID, filter)
			}
			delete(b.sessions, clientID)
		}
	}
	sess.mu.Unlock()
	b.sessionsMu.Unlock()

	// Publish Last Will and Testament if disconnected ungracefully.
	if !c.gracefulDisconnect.Load() && c.will != nil {
		willPkt := &PublishPacket{
			Topic:   c.will.Topic,
			Payload: c.will.Payload,
			QoS:     c.will.QoS,
			Retain:  c.will.Retain,
			Props:   c.will.Props,
		}
		b.Publish(clientID, willPkt, true)
	}
}

func (b *Broker) flushSessionQueue(sess *Session, c *clientConn) {
	var toSend []Packet

	sess.mu.Lock()
	// Re-send any unacknowledged inflight packets.
	for _, inf := range sess.InflightOut {
		if inf.state == inflightWaitPubComp {
			toSend = append(toSend, &AckPacket{Kind: PacketPubRel, PacketID: inf.pkt.PacketID})
		} else {
			dup := *inf.pkt
			dup.Dup = true
			toSend = append(toSend, &dup)
		}
	}
	// Drain offline queued QoS 1/2 messages.
	for _, q := range sess.OfflineQueue {
		out := *q
		if out.QoS > 0 {
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:    &out,
				state:  st,
				sentAt: time.Now(),
			}
		}
		toSend = append(toSend, &out)
	}
	sess.OfflineQueue = sess.OfflineQueue[:0]
	sess.mu.Unlock()

	for _, pkt := range toSend {
		if c.send(pkt) {
			if _, ok := pkt.(*PublishPacket); ok {
				b.messagesSent.Add(1)
			}
		}
	}
}

func (b *Broker) handleInboundPublish(c *clientConn, pkt *PublishPacket) bool {
	// Resolve MQTT 5.0 Topic Alias.
	if c.protoVersion == Proto5 && pkt.Props != nil && pkt.Props.TopicAlias != nil {
		alias := *pkt.Props.TopicAlias
		if alias == 0 || alias > topicAliasMax {
			c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
			b.errorCount.Add(1)
			return false
		}
		if pkt.Topic != "" {
			c.topicAliasesIn[alias] = pkt.Topic
		} else {
			resolved, ok := c.topicAliasesIn[alias]
			if !ok {
				c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
				b.errorCount.Add(1)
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
	switch pkt.Kind {
	case PacketPubAck:
		sess.mu.Lock()
		delete(sess.InflightOut, pkt.PacketID)
		sess.mu.Unlock()
	case PacketPubRec:
		if c.protoVersion == Proto5 && pkt.ReasonCode >= 0x80 {
			// MQTT 5.0 §4.3.3: PUBREC error reason code terminates the QoS 2 flow; do not send PUBREL.
			sess.mu.Lock()
			delete(sess.InflightOut, pkt.PacketID)
			sess.mu.Unlock()
			return
		}
		sess.mu.Lock()
		if inf, ok := sess.InflightOut[pkt.PacketID]; ok {
			inf.state = inflightWaitPubComp
		}
		sess.mu.Unlock()
		c.send(&AckPacket{Kind: PacketPubRel, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubRel:
		sess.mu.Lock()
		delete(sess.InflightIn, pkt.PacketID)
		sess.mu.Unlock()
		c.send(&AckPacket{Kind: PacketPubComp, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubComp:
		sess.mu.Lock()
		delete(sess.InflightOut, pkt.PacketID)
		sess.mu.Unlock()
	}
}

func (b *Broker) handleSubscribe(c *clientConn, pkt *SubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Subscriptions))
	var retainedToDeliver []*PublishPacket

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
					props.MessageExpiryInterval = &sec
				}
				if props.IsEmpty() {
					props = nil
				}
			}
			retainedToDeliver = append(retainedToDeliver, &PublishPacket{
				Topic:   rm.Topic,
				Payload: append([]byte(nil), rm.Payload...),
				QoS:     effQoS,
				Retain:  true,
				Props:   props,
			})
		}
	}

	c.send(&SubAckPacket{
		PacketID:    pkt.PacketID,
		ReasonCodes: codes,
	})

	for _, out := range retainedToDeliver {
		b.deliverToSession(sess, out)
	}
}

func (b *Broker) handleUnsubscribe(c *clientConn, pkt *UnsubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Filters))
	for i, filter := range pkt.Filters {
		sess.mu.Lock()
		_, existed := sess.Subs[filter]
		delete(sess.Subs, filter)
		sess.mu.Unlock()
		removed := b.router.Unsubscribe(sess.ClientID, filter)
		if existed || removed {
			codes[i] = ReasonSuccess
		} else {
			codes[i] = ReasonNoSubscriptionExisted
		}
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
		if b.deliverToSession(target, out) {
			delivered++
		}
	}
	return seq, delivered
}

func (b *Broker) deliverToSession(sess *Session, pkt *PublishPacket) bool {
	sess.mu.Lock()
	active := sess.ActiveClient
	if active != nil {
		out := *pkt
		if active.protoVersion != Proto5 {
			out.Props = nil
		}
		if out.QoS > 0 {
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:    &out,
				state:  st,
				sentAt: time.Now(),
			}
		}
		sess.mu.Unlock()
		if active.send(&out) {
			b.messagesSent.Add(1)
			return true
		}
		return false
	}

	// Client is offline with a persistent session: queue QoS 1 & 2 messages.
	if pkt.QoS > 0 && len(sess.OfflineQueue) < maxOfflineQueue {
		cp := *pkt
		cp.Payload = append([]byte(nil), pkt.Payload...)
		sess.OfflineQueue = append(sess.OfflineQueue, &cp)
		sess.mu.Unlock()
		return true
	}
	sess.mu.Unlock()
	return false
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
		sess.mu.Unlock()
		b.sessionsMu.Unlock()
		return true
	}
	sess.mu.Unlock()
	b.sessionsMu.Unlock()
	return false
}

// CloseAll disconnects all live clients gracefully during broker shutdown.
func (b *Broker) CloseAll() {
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
