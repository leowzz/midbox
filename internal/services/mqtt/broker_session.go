package mqtt

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"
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
