package nats

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/core"
)

const (
	defaultMaxPayloadBytes   = 1024 * 1024 // 1 MiB
	defaultKeepAliveInterval = 30 * time.Second
	maxPingsOut              = 2
	maxControlLineBytes      = 64 * 1024
	clientOutQueueSize       = 4096
)

type brokerConfig struct {
	Host              string
	Port              int
	MaxPayloadBytes   int64
	MaxMessageRing    int
	PersistHistory    bool
	DataDir           string
	KeepAliveInterval time.Duration
	TLSConfig         *tls.Config
	Logger            *core.ServiceLogger
}

// ClientView is the JSON representation of an active NATS client for Inspector.
type ClientView struct {
	ID               uint64             `json:"id"`
	Name             string             `json:"name"`
	Lang             string             `json:"lang"`
	Version          string             `json:"version"`
	RemoteAddr       string             `json:"remote_addr"`
	Headers          bool               `json:"headers"`
	Echo             bool               `json:"echo"`
	NoResponders     bool               `json:"no_responders"`
	Verbose          bool               `json:"verbose"`
	Pedantic         bool               `json:"pedantic"`
	Subs             int                `json:"subs"`
	InMsgs           int64              `json:"in_msgs"`
	OutMsgs          int64              `json:"out_msgs"`
	InBytes          int64              `json:"in_bytes"`
	OutBytes         int64              `json:"out_bytes"`
	ConnectedAt      string             `json:"connected_at"`
	ConnectedSeconds int64              `json:"connected_seconds"`
	Subscriptions    []SubscriptionView `json:"subscriptions"`
}

// RequestResult holds the outcome of an Inspector request-reply invocation.
type RequestResult struct {
	Status       string            `json:"status"` // ok | no_responders | timeout
	Subject      string            `json:"subject"`
	ReplySubject string            `json:"reply_subject"`
	Headers      map[string]string `json:"headers,omitempty"`
	HeaderStatus string            `json:"header_status,omitempty"`
	Payload      string            `json:"payload"`
	PayloadB64   string            `json:"payload_b64"`
	Size         int               `json:"size"`
	IsBinary     bool              `json:"is_binary"`
	LatencyMs    int64             `json:"latency_ms"`
	Error        string            `json:"error,omitempty"`
}

// Broker implements the Core NATS server protocol, subject routing, and history ring.
type Broker struct {
	cfg      brokerConfig
	serverID string
	logger   *core.ServiceLogger

	authMu    sync.RWMutex
	authCheck func(ConnectOpts) bool

	router   *SubjectRouter
	history  *HistoryRing
	subjects *SubjectTracker

	clientsMu    sync.RWMutex
	clients      map[uint64]*clientConn
	nextClientID atomic.Uint64
	inboxSeq     atomic.Uint64

	connectedClients atomic.Int64
	totalOps         atomic.Int64
	errorCount       atomic.Int64
	inMsgs           atomic.Int64
	outMsgs          atomic.Int64
	inBytes          atomic.Int64
	outBytes         atomic.Int64
}

func newBroker(cfg brokerConfig) (*Broker, error) {
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = defaultMaxPayloadBytes
	}
	if cfg.KeepAliveInterval <= 0 {
		cfg.KeepAliveInterval = defaultKeepAliveInterval
	}

	b := &Broker{
		cfg:      cfg,
		serverID: generateServerID(),
		logger:   cfg.Logger,
		router:   NewSubjectRouter(),
		history:  NewHistoryRing(cfg.MaxMessageRing, cfg.DataDir, cfg.PersistHistory),
		subjects: NewSubjectTracker(),
		clients:  make(map[uint64]*clientConn),
	}

	if err := b.history.Load(b.subjects); err != nil {
		return nil, fmt.Errorf("load nats history: %w", err)
	}
	return b, nil
}

func generateServerID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("NMIDBOX%d", time.Now().UnixNano())
	}
	return "NMIDBOX" + strings.ToUpper(hex.EncodeToString(raw[:]))
}

func (b *Broker) setAuthCheck(fn func(ConnectOpts) bool) {
	b.authMu.Lock()
	b.authCheck = fn
	b.authMu.Unlock()
}

func (b *Broker) authRequired() bool {
	b.authMu.RLock()
	req := b.authCheck != nil
	b.authMu.RUnlock()
	return req
}

func (b *Broker) checkAuth(opts ConnectOpts) bool {
	// MidBox dev mode enforces no authentication: accept any token/user/pass/jwt/nkey.
	b.authMu.RLock()
	fn := b.authCheck
	b.authMu.RUnlock()
	if fn == nil {
		return true
	}
	return fn(opts)
}

func (b *Broker) logAuthFailed(clientName, remoteAddr string) {
	if !b.logger.Active() {
		return
	}
	b.logger.WarnLimited("auth.failed", fmt.Sprintf("NATS authentication failed for %q from %s", clientName, remoteAddr), map[string]any{
		"client_name": clientName,
		"remote_addr": remoteAddr,
	})
}

func (b *Broker) logPayloadExceeded(sizeBytes int64, clientName string) {
	if !b.logger.Active() {
		return
	}
	b.logger.WarnLimited("payload.exceeded", fmt.Sprintf("NATS payload size %d exceeds max_payload %d", sizeBytes, b.cfg.MaxPayloadBytes), map[string]any{
		"size_bytes":  sizeBytes,
		"max_bytes":   b.cfg.MaxPayloadBytes,
		"client_name": clientName,
	})
}

func (b *Broker) startBackground(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	if !b.history.EnabledPersist() {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		var timer *time.Timer
		var timerC <-chan time.Time
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()

		for {
			select {
			case <-b.history.NotifyCh():
				if timer == nil {
					timer = time.NewTimer(100 * time.Millisecond)
					timerC = timer.C
				}
			case <-timerC:
				timer = nil
				timerC = nil
				_ = b.history.Flush(false)
			case <-stopCh:
				_ = b.history.Flush(true)
				return
			}
		}
	}()
}

// FlushHistory flushes pending history records atomically to disk.
func (b *Broker) FlushHistory(force bool) error {
	return b.history.Flush(force)
}

// CloseAll disconnects all active NATS clients.
func (b *Broker) CloseAll() {
	b.clientsMu.RLock()
	list := make([]*clientConn, 0, len(b.clients))
	for _, c := range b.clients {
		list = append(list, c)
	}
	b.clientsMu.RUnlock()

	for _, c := range list {
		c.closeNow()
	}
}

// KickClient forcefully disconnects a client by ID.
func (b *Broker) KickClient(clientID uint64) bool {
	b.clientsMu.RLock()
	c, ok := b.clients[clientID]
	b.clientsMu.RUnlock()
	if !ok {
		return false
	}
	clientName := c.displayName()
	c.closeNow()
	if b.logger.Active() {
		b.logger.Warn("client.kicked", fmt.Sprintf("kicked NATS client %d (%s)", clientID, clientName), map[string]any{
			"client_id":   clientID,
			"client_name": clientName,
		})
	}
	return true
}

// ListClients returns snapshots of all currently connected clients.
func (b *Broker) ListClients() []ClientView {
	b.clientsMu.RLock()
	list := make([]*clientConn, 0, len(b.clients))
	for _, c := range b.clients {
		list = append(list, c)
	}
	b.clientsMu.RUnlock()

	out := make([]ClientView, 0, len(list))
	for _, c := range list {
		out = append(out, c.snapshot())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Publish publishes a message from an internal source (console/demo) into the broker.
func (b *Broker) Publish(clientName, subject, replyTo string, rawHeaders, payload []byte) (uint64, int) {
	return b.publish(nil, clientName, subject, replyTo, rawHeaders, payload)
}

func (b *Broker) publish(pubClient *clientConn, clientName, subject, replyTo string, rawHeaders, payload []byte) (uint64, int) {
	var clientID uint64
	var excludeClientID uint64
	if pubClient != nil {
		clientID = pubClient.id
		clientName = pubClient.displayName()
		if !pubClient.getEcho() {
			excludeClientID = pubClient.id
		}
	}
	if clientName == "" {
		clientName = "console"
	}

	msg := b.history.Append(subject, replyTo, rawHeaders, payload, clientID, clientName)
	b.subjects.Record(subject, len(payload), time.Now().UTC())
	b.inMsgs.Add(1)
	b.inBytes.Add(int64(len(payload)))
	b.totalOps.Add(1)

	claimed, autoUnsubs := b.router.MatchAndClaim(subject, excludeClientID)
	delivered := len(claimed)
	for _, sub := range claimed {
		if sub.onDeliver != nil {
			sub.onDeliver(subject, replyTo, rawHeaders, payload)
		} else if sub.client != nil {
			var frame []byte
			if len(rawHeaders) > 0 && sub.client.getHeaders() {
				frame = FormatHMSG(subject, sub.SID, replyTo, rawHeaders, payload)
			} else {
				frame = FormatMSG(subject, sub.SID, replyTo, payload)
			}
			if sub.client.send(frame) {
				sub.client.outMsgs.Add(1)
				sub.client.outBytes.Add(int64(len(payload)))
				b.outMsgs.Add(1)
				b.outBytes.Add(int64(len(payload)))
			}
		}
	}
	for _, sub := range autoUnsubs {
		b.removeSubscription(sub)
	}

	if delivered == 0 && replyTo != "" && pubClient != nil && pubClient.getHeaders() && pubClient.getNoResponders() {
		replySubs := pubClient.matchingSubs(replyTo)
		sentNoResp := false
		for _, rsub := range replySubs {
			allow, autoUnsub := rsub.TryClaimDelivery()
			if allow {
				if pubClient.send(FormatNoRespondersHMSG(replyTo, rsub.SID)) {
					pubClient.outMsgs.Add(1)
					b.outMsgs.Add(1)
					sentNoResp = true
				}
			}
			if autoUnsub {
				b.removeSubscription(rsub)
			}
		}
		if sentNoResp && b.logger.Active() {
			b.logger.WarnLimited("no_responders", fmt.Sprintf("no responders for NATS subject %q", subject), map[string]any{
				"subject":     subject,
				"client_name": clientName,
			})
		}
	}

	return msg.Seq, delivered
}

func (b *Broker) removeSubscription(sub *Subscription) {
	b.router.Unsubscribe(sub)
	if sub.client != nil {
		sub.client.removeSubIfMatch(sub.SID, sub)
	}
}

// Request performs a real NATS request-reply against active subscribers using an internal inbox subscription.
func (b *Broker) Request(ctx context.Context, subject string, rawHeaders, payload []byte, timeout time.Duration) (*RequestResult, error) {
	if err := ValidatePublishSubject(subject); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if timeout > 30*time.Second {
		timeout = 30 * time.Second
	}

	inbox := fmt.Sprintf("_INBOX.midbox.%d.%d", time.Now().UnixNano(), b.inboxSeq.Add(1))
	type replyMsg struct {
		rawHeaders []byte
		payload    []byte
	}
	replyCh := make(chan replyMsg, 1)

	inboxSub := &Subscription{
		ClientID:   0,
		ClientName: "console-request",
		SID:        inbox,
		Subject:    inbox,
		maxMsgs:    1,
		onDeliver: func(_ string, _ string, hdrs, body []byte) {
			hc := append([]byte(nil), hdrs...)
			bc := append([]byte(nil), body...)
			select {
			case replyCh <- replyMsg{rawHeaders: hc, payload: bc}:
			default:
			}
		},
	}

	if err := b.router.Subscribe(inboxSub); err != nil {
		return nil, err
	}
	defer b.router.Unsubscribe(inboxSub)

	start := time.Now()
	_, matched := b.publish(nil, "console", subject, inbox, rawHeaders, payload)
	if matched == 0 {
		if b.logger.Active() {
			b.logger.WarnLimited("no_responders", fmt.Sprintf("no responders for NATS subject %q", subject), map[string]any{
				"subject":     subject,
				"client_name": "console",
			})
		}
		return &RequestResult{
			Status:       "no_responders",
			Subject:      subject,
			ReplySubject: inbox,
			HeaderStatus: "503",
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        "no responders available for request",
		}, nil
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case rep := <-replyCh:
		hdrStatus, hdrs, _ := ParseHeaderBlock(rep.rawHeaders)
		return &RequestResult{
			Status:       "ok",
			Subject:      subject,
			ReplySubject: inbox,
			Headers:      hdrs,
			HeaderStatus: hdrStatus,
			Payload:      string(rep.payload),
			PayloadB64:   base64.StdEncoding.EncodeToString(rep.payload),
			Size:         len(rep.payload),
			IsBinary:     !utf8.Valid(rep.payload),
			LatencyMs:    time.Since(start).Milliseconds(),
		}, nil
	case <-timer.C:
		return &RequestResult{
			Status:       "timeout",
			Subject:      subject,
			ReplySubject: inbox,
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        fmt.Sprintf("request timed out after %dms", timeout.Milliseconds()),
		}, nil
	case <-ctx.Done():
		return &RequestResult{
			Status:       "timeout",
			Subject:      subject,
			ReplySubject: inbox,
			LatencyMs:    time.Since(start).Milliseconds(),
			Error:        ctx.Err().Error(),
		}, nil
	}
}

func (b *Broker) handleConn(conn net.Conn) {
	id := b.nextClientID.Add(1)
	remoteAddr := ""
	clientIP := "127.0.0.1"
	if conn.RemoteAddr() != nil {
		remoteAddr = conn.RemoteAddr().String()
		if host, _, err := net.SplitHostPort(remoteAddr); err == nil && host != "" {
			clientIP = host
		}
	}

	c := &clientConn{
		id:          id,
		broker:      b,
		rawConn:     conn,
		conn:        conn,
		remoteAddr:  remoteAddr,
		clientIP:    clientIP,
		connectedAt: time.Now().UTC(),
		verbose:     true,
		echo:        true,
		outCh:       make(chan []byte, clientOutQueueSize),
		closeCh:     make(chan struct{}),
		drainCh:     make(chan struct{}),
		writeDone:   make(chan struct{}),
		subs:        make(map[string]*Subscription),
	}

	b.clientsMu.Lock()
	b.clients[id] = c
	b.clientsMu.Unlock()
	b.connectedClients.Add(1)

	writerStarted := false
	defer func() {
		c.closeNow()
		if writerStarted {
			<-c.writeDone
		}
		c.cleanupSubscriptions()
		b.clientsMu.Lock()
		delete(b.clients, id)
		b.clientsMu.Unlock()
		b.connectedClients.Add(-1)
	}()

	// Immediately send server INFO greeting before optional client TLS upgrade.
	infoLine, err := FormatInfoLine(ServerInfo{
		ServerID:     b.serverID,
		ServerName:   serverName,
		Version:      serverVersion,
		Proto:        1,
		Headers:      true,
		MaxPayload:   b.cfg.MaxPayloadBytes,
		AuthRequired: b.authRequired(),
		TLSAvailable: b.cfg.TLSConfig != nil,
		ClientID:     id,
		ClientIP:     clientIP,
		Host:         b.cfg.Host,
		Port:         b.cfg.Port,
	})
	if err != nil {
		return
	}
	if _, err := conn.Write(infoLine); err != nil {
		return
	}
	c.outBytes.Add(int64(len(infoLine)))
	b.outBytes.Add(int64(len(infoLine)))

	br := bufio.NewReaderSize(conn, 32*1024)
	if b.cfg.TLSConfig != nil {
		peek, err := br.Peek(1)
		if err != nil {
			return
		}
		if peek[0] == 0x16 {
			hdr, err := br.Peek(6)
			if err == nil && core.IsTLSClientHello(hdr) {
				buffered := make([]byte, br.Buffered())
				_, _ = io.ReadFull(br, buffered)
				tlsConn := tls.Server(core.NewPrefixConn(conn, buffered), b.cfg.TLSConfig)
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				if err := tlsConn.Handshake(); err != nil {
					b.errorCount.Add(1)
					return
				}
				_ = conn.SetDeadline(time.Time{})
				c.conn = tlsConn
				br = bufio.NewReaderSize(tlsConn, 32*1024)
			}
		}
	}

	writerStarted = true
	go c.writeLoop()

	pingDone := make(chan struct{})
	go c.pingLoop(pingDone)
	defer close(pingDone)

	c.readLoop(br)
}

type clientConn struct {
	id          uint64
	broker      *Broker
	rawConn     net.Conn
	conn        net.Conn
	remoteAddr  string
	clientIP    string
	connectedAt time.Time

	optMu         sync.RWMutex
	authenticated bool
	verbose       bool
	pedantic      bool
	headers       bool
	noResponders  bool
	echo          bool
	name          string
	lang          string
	version       string

	subsMu sync.RWMutex
	subs   map[string]*Subscription

	inMsgs   atomic.Int64
	outMsgs  atomic.Int64
	inBytes  atomic.Int64
	outBytes atomic.Int64
	pingsOut atomic.Int32

	outCh     chan []byte
	closeOnce sync.Once
	drainOnce sync.Once
	closeCh   chan struct{}
	drainCh   chan struct{}
	writeDone chan struct{}
}

func (c *clientConn) getVerbose() bool {
	c.optMu.RLock()
	v := c.verbose
	c.optMu.RUnlock()
	return v
}

func (c *clientConn) getHeaders() bool {
	c.optMu.RLock()
	v := c.headers
	c.optMu.RUnlock()
	return v
}

func (c *clientConn) getNoResponders() bool {
	c.optMu.RLock()
	v := c.noResponders
	c.optMu.RUnlock()
	return v
}

func (c *clientConn) getEcho() bool {
	c.optMu.RLock()
	v := c.echo
	c.optMu.RUnlock()
	return v
}

func (c *clientConn) isAuthenticated() bool {
	c.optMu.RLock()
	v := c.authenticated
	c.optMu.RUnlock()
	return v
}

func (c *clientConn) displayName() string {
	c.optMu.RLock()
	name := c.name
	c.optMu.RUnlock()
	if name != "" {
		return name
	}
	return fmt.Sprintf("client-%d", c.id)
}

func (c *clientConn) send(frame []byte) bool {
	select {
	case <-c.closeCh:
		return false
	case <-c.drainCh:
		return false
	case c.outCh <- frame:
		return true
	default:
	}

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-c.closeCh:
		return false
	case <-c.drainCh:
		return false
	case c.outCh <- frame:
		return true
	case <-timer.C:
		// Slow consumer safeguard
		c.closeNow()
		return false
	}
}

func (c *clientConn) sendAndClose(frame []byte) {
	c.send(frame)
	c.drainOnce.Do(func() { close(c.drainCh) })
	<-c.writeDone
}

func (c *clientConn) closeNow() {
	c.closeOnce.Do(func() {
		close(c.closeCh)
		_ = c.rawConn.Close()
	})
}

func (c *clientConn) writeLoop() {
	defer func() {
		_ = c.conn.Close()
		close(c.writeDone)
	}()
	bw := bufio.NewWriterSize(c.conn, 32*1024)
	for {
		select {
		case frame := <-c.outCh:
			if !c.writeAndBatch(bw, frame) {
				return
			}
		case <-c.drainCh:
			for {
				select {
				case frame := <-c.outCh:
					if _, err := bw.Write(frame); err != nil {
						return
					}
				default:
					_ = bw.Flush()
					return
				}
			}
		case <-c.closeCh:
			return
		}
	}
}

func (c *clientConn) writeAndBatch(bw *bufio.Writer, first []byte) bool {
	if _, err := bw.Write(first); err != nil {
		return false
	}
	// Drain immediately available frames before flushing for high throughput.
	for i := 0; i < 64; i++ {
		select {
		case next := <-c.outCh:
			if _, err := bw.Write(next); err != nil {
				return false
			}
		default:
			return bw.Flush() == nil
		}
	}
	return bw.Flush() == nil
}

func (c *clientConn) pingLoop(done <-chan struct{}) {
	ticker := time.NewTicker(c.broker.cfg.KeepAliveInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if c.pingsOut.Add(1) > maxPingsOut {
				c.closeNow()
				return
			}
			if !c.send(pingBytes) {
				return
			}
		case <-done:
			return
		case <-c.closeCh:
			return
		case <-c.drainCh:
			return
		}
	}
}

func (c *clientConn) readLoop(br *bufio.Reader) {
	for {
		line, err := readControlLine(br, maxControlLineBytes)
		if err != nil {
			return
		}
		if len(line) == 0 {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
			continue
		}

		op, rest := splitOp(line)
		switch op {
		case "CONNECT":
			if !c.handleConnect(rest) {
				return
			}
		case "PING":
			c.send(pongBytes)
		case "PONG":
			c.pingsOut.Store(0)
		case "SUB":
			if !c.requireAuth() {
				return
			}
			c.handleSub(rest)
		case "UNSUB":
			if !c.requireAuth() {
				return
			}
			c.handleUnsub(rest)
		case "PUB":
			if !c.requireAuth() {
				return
			}
			if !c.handlePub(br, rest) {
				return
			}
		case "HPUB":
			if !c.requireAuth() {
				return
			}
			if !c.handleHPub(br, rest) {
				return
			}
		default:
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
		}
	}
}

func (c *clientConn) requireAuth() bool {
	if !c.broker.authRequired() || c.isAuthenticated() {
		return true
	}
	c.broker.errorCount.Add(1)
	c.broker.logAuthFailed(c.displayName(), c.remoteAddr)
	c.sendAndClose(FormatErrLine("Authorization Violation"))
	return false
}

func (c *clientConn) handleConnect(rest string) bool {
	rest = strings.TrimSpace(rest)
	var opts ConnectOpts
	if rest != "" {
		if err := json.Unmarshal([]byte(rest), &opts); err != nil {
			c.broker.errorCount.Add(1)
			c.sendAndClose(FormatErrLine("Parse Error"))
			return false
		}
	}

	if !c.broker.checkAuth(opts) {
		c.broker.errorCount.Add(1)
		name := opts.Name
		if name == "" {
			name = c.displayName()
		}
		c.broker.logAuthFailed(name, c.remoteAddr)
		c.sendAndClose(FormatErrLine("Authorization Violation"))
		return false
	}

	verbose := true
	if opts.Verbose != nil {
		verbose = *opts.Verbose
	}
	echo := true
	if opts.Echo != nil {
		echo = *opts.Echo
	}

	c.optMu.Lock()
	c.authenticated = true
	c.verbose = verbose
	c.pedantic = opts.Pedantic
	c.headers = opts.Headers
	c.noResponders = opts.NoResponders
	c.echo = echo
	c.name = opts.Name
	c.lang = opts.Lang
	c.version = opts.Version
	c.optMu.Unlock()

	if verbose {
		c.send(okBytes)
	}
	c.broker.totalOps.Add(1)
	return true
}

func (c *clientConn) handleSub(rest string) {
	fields := strings.Fields(rest)
	var subject, queue, sid string
	switch len(fields) {
	case 2:
		subject, sid = fields[0], fields[1]
	case 3:
		subject, queue, sid = fields[0], fields[1], fields[2]
	default:
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}

	if err := ValidateSubscribeSubject(subject); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return
	}
	if queue != "" {
		if err := ValidateQueueGroup(queue); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
			return
		}
	}
	if err := ValidateSID(sid); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}

	sub := &Subscription{
		ClientID:   c.id,
		ClientName: c.displayName(),
		SID:        sid,
		Subject:    subject,
		QueueGroup: queue,
		client:     c,
	}

	c.subsMu.Lock()
	old := c.subs[sid]
	c.subs[sid] = sub
	c.subsMu.Unlock()

	if old != nil {
		c.broker.router.Unsubscribe(old)
	}
	_ = c.broker.router.Subscribe(sub)

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.broker.totalOps.Add(1)
}

func (c *clientConn) handleUnsub(rest string) {
	fields := strings.Fields(rest)
	if len(fields) < 1 || len(fields) > 2 {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Unknown Protocol Operation"))
		return
	}
	sid := fields[0]
	hasMax := len(fields) == 2
	var maxMsgs int64
	if hasMax {
		n, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Unknown Protocol Operation"))
			return
		}
		maxMsgs = n
	}

	c.subsMu.Lock()
	sub := c.subs[sid]
	if sub != nil {
		if !hasMax || sub.SetMaxMsgs(maxMsgs) {
			delete(c.subs, sid)
			c.subsMu.Unlock()
			c.broker.router.Unsubscribe(sub)
		} else {
			c.subsMu.Unlock()
		}
	} else {
		c.subsMu.Unlock()
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.broker.totalOps.Add(1)
}

func (c *clientConn) handlePub(br *bufio.Reader, rest string) bool {
	fields := strings.Fields(rest)
	var subject, replyTo, sizeStr string
	switch len(fields) {
	case 2:
		subject, sizeStr = fields[0], fields[1]
	case 3:
		subject, replyTo, sizeStr = fields[0], fields[1], fields[2]
	default:
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Unknown Protocol Operation"))
		return false
	}

	size, err := strconv.ParseInt(sizeStr, 10, 64)
	if err != nil || size < 0 {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}
	if size > c.broker.cfg.MaxPayloadBytes {
		c.broker.errorCount.Add(1)
		c.broker.logPayloadExceeded(size, c.displayName())
		c.sendAndClose(FormatErrLine("Maximum Payload Violation"))
		return false
	}

	payload, err := readPayloadWithCRLF(br, int(size))
	if err != nil {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}

	if err := ValidatePublishSubject(subject); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return true
	}
	if replyTo != "" {
		if err := ValidatePublishSubject(replyTo); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Subject"))
			return true
		}
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.inMsgs.Add(1)
	c.inBytes.Add(size)
	c.broker.publish(c, "", subject, replyTo, nil, payload)
	return true
}

func (c *clientConn) handleHPub(br *bufio.Reader, rest string) bool {
	fields := strings.Fields(rest)
	var subject, replyTo, hdrStr, totalStr string
	switch len(fields) {
	case 3:
		subject, hdrStr, totalStr = fields[0], fields[1], fields[2]
	case 4:
		subject, replyTo, hdrStr, totalStr = fields[0], fields[1], fields[2], fields[3]
	default:
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Unknown Protocol Operation"))
		return false
	}

	hdrSize, err1 := strconv.ParseInt(hdrStr, 10, 64)
	totalSize, err2 := strconv.ParseInt(totalStr, 10, 64)
	if err1 != nil || err2 != nil || hdrSize < 0 || totalSize < hdrSize {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}
	if totalSize > c.broker.cfg.MaxPayloadBytes {
		c.broker.errorCount.Add(1)
		c.broker.logPayloadExceeded(totalSize, c.displayName())
		c.sendAndClose(FormatErrLine("Maximum Payload Violation"))
		return false
	}

	body, err := readPayloadWithCRLF(br, int(totalSize))
	if err != nil {
		c.broker.errorCount.Add(1)
		c.sendAndClose(FormatErrLine("Parse Error"))
		return false
	}

	if err := ValidatePublishSubject(subject); err != nil {
		c.broker.errorCount.Add(1)
		c.send(FormatErrLine("Invalid Subject"))
		return true
	}
	if replyTo != "" {
		if err := ValidatePublishSubject(replyTo); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Subject"))
			return true
		}
	}

	rawHeaders := body[:hdrSize]
	payload := body[hdrSize:]
	if len(rawHeaders) > 0 {
		if _, _, err := ParseHeaderBlock(rawHeaders); err != nil {
			c.broker.errorCount.Add(1)
			c.send(FormatErrLine("Invalid Header"))
			return true
		}
	}

	if c.getVerbose() {
		c.send(okBytes)
	}
	c.inMsgs.Add(1)
	c.inBytes.Add(totalSize)
	c.broker.publish(c, "", subject, replyTo, rawHeaders, payload)
	return true
}

func (c *clientConn) matchingSubs(subject string) []*Subscription {
	c.subsMu.RLock()
	defer c.subsMu.RUnlock()
	var matched []*Subscription
	for _, sub := range c.subs {
		if MatchSubject(sub.Subject, subject) {
			matched = append(matched, sub)
		}
	}
	return matched
}

func (c *clientConn) removeSubIfMatch(sid string, target *Subscription) {
	c.subsMu.Lock()
	if cur, ok := c.subs[sid]; ok && cur == target {
		delete(c.subs, sid)
	}
	c.subsMu.Unlock()
}

func (c *clientConn) cleanupSubscriptions() {
	c.subsMu.Lock()
	subs := make([]*Subscription, 0, len(c.subs))
	for _, sub := range c.subs {
		subs = append(subs, sub)
	}
	c.subs = make(map[string]*Subscription)
	c.subsMu.Unlock()

	for _, sub := range subs {
		c.broker.router.Unsubscribe(sub)
	}
}

func (c *clientConn) snapshot() ClientView {
	c.optMu.RLock()
	view := ClientView{
		ID:               c.id,
		Name:             c.name,
		Lang:             c.lang,
		Version:          c.version,
		RemoteAddr:       c.remoteAddr,
		Headers:          c.headers,
		Echo:             c.echo,
		NoResponders:     c.noResponders,
		Verbose:          c.verbose,
		Pedantic:         c.pedantic,
		InMsgs:           c.inMsgs.Load(),
		OutMsgs:          c.outMsgs.Load(),
		InBytes:          c.inBytes.Load(),
		OutBytes:         c.outBytes.Load(),
		ConnectedAt:      c.connectedAt.Format(time.RFC3339Nano),
		ConnectedSeconds: int64(time.Since(c.connectedAt).Seconds()),
	}
	c.optMu.RUnlock()

	if view.Name == "" {
		view.Name = fmt.Sprintf("client-%d", c.id)
	}

	c.subsMu.RLock()
	subs := make([]SubscriptionView, 0, len(c.subs))
	for _, sub := range c.subs {
		delivered, maxMsgs := sub.Stats()
		subs = append(subs, SubscriptionView{
			Subject:        sub.Subject,
			QueueGroup:     sub.QueueGroup,
			SID:            sub.SID,
			ClientID:       sub.ClientID,
			ClientName:     view.Name,
			DeliveredCount: delivered,
			MaxMsgs:        maxMsgs,
		})
	}
	c.subsMu.RUnlock()
	sort.Slice(subs, func(i, j int) bool {
		if subs[i].Subject != subs[j].Subject {
			return subs[i].Subject < subs[j].Subject
		}
		return subs[i].SID < subs[j].SID
	})
	view.Subs = len(subs)
	view.Subscriptions = subs
	return view
}

func readControlLine(br *bufio.Reader, maxLen int) (string, error) {
	var buf []byte
	for {
		chunk, isPrefix, err := br.ReadLine()
		if err != nil {
			return "", err
		}
		buf = append(buf, chunk...)
		if len(buf) > maxLen {
			return "", errors.New("nats: control line too long")
		}
		if !isPrefix {
			return string(buf), nil
		}
	}
}

func readPayloadWithCRLF(br *bufio.Reader, size int) ([]byte, error) {
	buf := make([]byte, size+2)
	if _, err := io.ReadFull(br, buf); err != nil {
		return nil, err
	}
	if buf[size] != '\r' || buf[size+1] != '\n' {
		return nil, errors.New("nats: missing trailing CRLF after payload")
	}
	return buf[:size], nil
}

func splitOp(line string) (op, rest string) {
	line = strings.TrimLeft(line, " \t")
	idx := strings.IndexAny(line, " \t")
	if idx < 0 {
		return strings.ToUpper(line), ""
	}
	return strings.ToUpper(line[:idx]), strings.TrimLeft(line[idx+1:], " \t")
}
