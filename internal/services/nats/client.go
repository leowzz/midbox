package nats

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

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
		JetStream:    b.js.Enabled(),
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
