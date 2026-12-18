package rabbitmq

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type publishState struct {
	exchange   string
	routingKey string
	mandatory  bool
	immediate  bool
	hasHeader  bool
	bodySize   uint64
	props      BasicProperties
	body       []byte
}

type amqpChannel struct {
	id               uint16
	conn             *amqpConn
	flowActive       bool
	closed           bool
	pausedForReply   bool
	confirmMode      bool
	publishSeq       uint64
	deliveryTag      uint64
	consumerPrefetch uint16
	channelPrefetch  uint16
	consumers        map[string]*Consumer
	unacked          map[uint64]*unackedEntry
	pendingPub       *publishState
}

type amqpConn struct {
	id          uint64
	broker      *Broker
	raw         net.Conn
	remoteAddr  string
	reader      *bufio.Reader
	writer      *bufio.Writer
	writeMu     sync.Mutex
	outMu       sync.Mutex
	pendingOut  []pendingDelivery
	closed      atomic.Bool
	closeCh     chan struct{}
	connectedAt time.Time

	username      string
	vhost         string
	clientProduct string
	channelMax    uint16
	frameMax      uint32
	heartbeatSec  uint16

	channels map[uint16]*amqpChannel
}

func (b *Broker) handleConn(raw net.Conn) {
	c := &amqpConn{
		broker:      b,
		raw:         raw,
		remoteAddr:  raw.RemoteAddr().String(),
		reader:      bufio.NewReaderSize(raw, 64*1024),
		writer:      bufio.NewWriterSize(raw, 64*1024),
		closeCh:     make(chan struct{}),
		connectedAt: time.Now(),
		channelMax:  DefaultChannelMax,
		frameMax:    DefaultFrameMax,
		channels:    make(map[uint16]*amqpChannel),
	}

	b.registerConn(c)
	defer func() {
		c.closeNow()
		b.unregisterConn(c)
	}()

	if !c.handshake() {
		return
	}

	var hbDone chan struct{}
	if c.heartbeatSec > 0 {
		hbDone = make(chan struct{})
		go func() {
			defer close(hbDone)
			c.heartbeatLoop()
		}()
	}

	c.serveLoop()
	c.closeNow()
	if hbDone != nil {
		<-hbDone
	}
}

func (c *amqpConn) closeNow() {
	if c.closed.Swap(true) {
		return
	}
	c.outMu.Lock()
	c.pendingOut = nil
	c.outMu.Unlock()
	close(c.closeCh)
	_ = c.raw.Close()
}

func (c *amqpConn) enqueueDelivery(d pendingDelivery) {
	c.outMu.Lock()
	if !c.closed.Load() {
		c.pendingOut = append(c.pendingOut, d)
	}
	c.outMu.Unlock()
}

func (c *amqpConn) flushDeliveries() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	for {
		c.outMu.Lock()
		if len(c.pendingOut) == 0 {
			c.outMu.Unlock()
			return
		}
		if c.closed.Load() {
			c.pendingOut = nil
			c.outMu.Unlock()
			return
		}
		batch := c.pendingOut
		c.pendingOut = nil
		c.outMu.Unlock()

		for _, d := range batch {
			if err := c.writeBasicDeliverLocked(d); err != nil {
				return
			}
		}
		if err := c.writer.Flush(); err != nil {
			return
		}
	}
}

func (c *amqpConn) writeBasicDeliverLocked(d pendingDelivery) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicDeliver)
	w.ShortStr(d.ConsumerTag)
	w.U64(d.DeliveryTag)
	w.Bool(d.Redelivered)
	w.ShortStr(d.Exchange)
	w.ShortStr(d.RoutingKey)

	frames, err := c.buildContentFrames(d.ChannelID, w.Bytes(), d.Properties, d.Body)
	if err != nil {
		return err
	}
	for _, f := range frames {
		if _, err := c.writer.Write(f); err != nil {
			return err
		}
	}
	return nil
}

func (c *amqpConn) writeFrames(frames ...[]byte) error {
	if c.closed.Load() {
		return net.ErrClosed
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for _, f := range frames {
		if _, err := c.writer.Write(f); err != nil {
			return err
		}
	}
	return c.writer.Flush()
}

func (c *amqpConn) sendMethod(channel uint16, payload []byte) error {
	return c.writeFrames(EncodeFrame(FrameMethod, channel, payload))
}

func (c *amqpConn) sendHeartbeat() error {
	return c.writeFrames(EncodeFrame(FrameHeartbeat, 0, nil))
}

func (c *amqpConn) buildContentFrames(channel uint16, methodPayload []byte, props BasicProperties, body []byte) ([][]byte, error) {
	hdrPayload, err := EncodeHeaderPayload(uint64(len(body)), props)
	if err != nil {
		return nil, err
	}
	maxChunk := int(c.frameMax) - 8
	if maxChunk <= 0 {
		maxChunk = int(DefaultFrameMax) - 8
	}

	frames := make([][]byte, 0, 2+(len(body)+maxChunk-1)/maxChunk)
	frames = append(frames, EncodeFrame(FrameMethod, channel, methodPayload))
	frames = append(frames, EncodeFrame(FrameHeader, channel, hdrPayload))
	for off := 0; off < len(body); off += maxChunk {
		end := off + maxChunk
		if end > len(body) {
			end = len(body)
		}
		frames = append(frames, EncodeFrame(FrameBody, channel, body[off:end]))
	}
	return frames, nil
}

func (c *amqpConn) sendBasicReturn(channel uint16, code uint16, text, exchange, routingKey string, props BasicProperties, body []byte) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicReturn)
	w.U16(code)
	w.ShortStr(text)
	w.ShortStr(exchange)
	w.ShortStr(routingKey)

	frames, err := c.buildContentFrames(channel, w.Bytes(), props, body)
	if err != nil {
		return err
	}
	return c.writeFrames(frames...)
}

func (c *amqpConn) sendBasicGetOk(channel uint16, deliveryTag uint64, msg *Message, remaining uint32) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicGetOk)
	w.U64(deliveryTag)
	w.Bool(msg.Redelivered)
	w.ShortStr(msg.Exchange)
	w.ShortStr(msg.RoutingKey)
	w.U32(remaining)

	frames, err := c.buildContentFrames(channel, w.Bytes(), msg.Properties, msg.Body)
	if err != nil {
		return err
	}
	return c.writeFrames(frames...)
}

func (c *amqpConn) sendConnectionClose(code uint16, text string, classID, methodID uint16) error {
	if code != ReplySuccess && c.broker.logger.Active() {
		c.broker.logger.WarnLimited("connection.error", fmt.Sprintf("AMQP connection error %d: %s", code, text), map[string]any{
			"reply_code": int(code),
			"reply_text": text,
			"channel":    0,
		})
	}
	var w Writer
	w.MethodHeader(ClassConnection, MethodConnectionClose)
	w.U16(code)
	w.ShortStr(text)
	w.U16(classID)
	w.U16(methodID)
	return c.sendMethod(0, w.Bytes())
}

func (c *amqpConn) sendChannelClose(channel uint16, code uint16, text string, classID, methodID uint16) error {
	if code != ReplySuccess && c.broker.logger.Active() {
		c.broker.logger.WarnLimited("channel.error", fmt.Sprintf("AMQP channel %d error %d: %s", channel, code, text), map[string]any{
			"reply_code": int(code),
			"reply_text": text,
			"channel":    int(channel),
		})
	}
	var w Writer
	w.MethodHeader(ClassChannel, MethodChannelClose)
	w.U16(code)
	w.ShortStr(text)
	w.U16(classID)
	w.U16(methodID)
	return c.sendMethod(channel, w.Bytes())
}

func (c *amqpConn) handshake() bool {
	_ = c.raw.SetReadDeadline(time.Now().Add(15 * time.Second))
	defer func() { _ = c.raw.SetReadDeadline(time.Time{}) }()

	// 1. Read 8-byte AMQP protocol header.
	var proto [8]byte
	if _, err := io.ReadFull(c.reader, proto[:]); err != nil {
		return false
	}
	if proto != ProtocolHeader {
		c.broker.errorCount.Add(1)
		c.writeMu.Lock()
		_, _ = c.writer.Write(ProtocolHeader[:])
		_ = c.writer.Flush()
		c.writeMu.Unlock()
		return false
	}

	// 2. Send Connection.Start.
	serverProps := FieldTable{
		"product":     "MidBox RabbitMQ",
		"version":     "3.13.0-midbox",
		"platform":    "Go",
		"information": "Embedded AMQP 0-9-1 broker for MidBox",
		"capabilities": FieldTable{
			"publisher_confirms":           true,
			"basic.nack":                   true,
			"consumer_cancel_notify":       true,
			"connection.blocked":           true,
			"authentication_failure_close": true,
			"per_consumer_qos":             true,
		},
	}
	var startW Writer
	startW.MethodHeader(ClassConnection, MethodConnectionStart)
	startW.U8(0) // version-major
	startW.U8(9) // version-minor
	_ = startW.Table(serverProps)
	startW.LongStr("PLAIN AMQPLAIN EXTERNAL")
	startW.LongStr("en_US")
	if err := c.sendMethod(0, startW.Bytes()); err != nil {
		return false
	}

	// 3. Read Connection.Start-Ok.
	f, err := ReadFrame(c.reader, c.frameMax)
	if err != nil || f.Type != FrameMethod || f.Channel != 0 {
		c.broker.errorCount.Add(1)
		return false
	}
	r := NewReader(f.Payload)
	classID, err := r.U16()
	methodID, err2 := r.U16()
	if err != nil || err2 != nil || classID != ClassConnection || methodID != MethodConnectionStartOk {
		c.broker.errorCount.Add(1)
		return false
	}
	clientProps, err := r.Table()
	if err != nil {
		return false
	}
	if prod, ok := clientProps["product"].(string); ok {
		c.broker.mu.Lock()
		c.clientProduct = prod
		c.broker.mu.Unlock()
	}
	mechanism, err := r.ShortStr()
	if err != nil {
		return false
	}
	authResp, err := r.LongBytes()
	if err != nil {
		return false
	}
	_, _ = r.ShortStr() // locale

	// MidBox dev mode enforces no authentication: accept any mechanism and credentials.
	user, pass, ok := parseAuthResponse(mechanism, authResp)
	logUser := user
	if logUser == "" {
		logUser = "anonymous"
	}
	if !c.broker.checkAuth(mechanism, user, pass) {
		c.broker.errorCount.Add(1)
		if c.broker.logger.Active() {
			c.broker.logger.WarnLimited("auth.failed", fmt.Sprintf("AMQP authentication failed for user %q via %s", logUser, mechanism), map[string]any{
				"mechanism":   mechanism,
				"username":    logUser,
				"remote_addr": c.remoteAddr,
			})
		}
		_ = c.sendConnectionClose(ReplyAccessRefused, "ACCESS_REFUSED - login refused", ClassConnection, MethodConnectionStartOk)
		return false
	}
	if !ok && c.broker.logger.Active() {
		c.broker.logger.WarnLimited("auth.failed", fmt.Sprintf("malformed AMQP auth payload for user %q via %s", logUser, mechanism), map[string]any{
			"mechanism":   mechanism,
			"username":    logUser,
			"remote_addr": c.remoteAddr,
		})
	}
	if user == "" {
		user = "anonymous"
	}
	c.broker.mu.Lock()
	c.username = user
	c.broker.mu.Unlock()

	// 4. Send Connection.Tune.
	var tuneW Writer
	tuneW.MethodHeader(ClassConnection, MethodConnectionTune)
	tuneW.U16(DefaultChannelMax)
	tuneW.U32(DefaultFrameMax)
	tuneW.U16(DefaultHeartbeat)
	if err := c.sendMethod(0, tuneW.Bytes()); err != nil {
		return false
	}

	// 5. Read Connection.Tune-Ok.
	f, err = ReadFrame(c.reader, c.frameMax)
	if err != nil || f.Type != FrameMethod || f.Channel != 0 {
		return false
	}
	r = NewReader(f.Payload)
	classID, err = r.U16()
	methodID, err2 = r.U16()
	if err != nil || err2 != nil || classID != ClassConnection || methodID != MethodConnectionTuneOk {
		return false
	}
	cliChanMax, err := r.U16()
	if err != nil {
		return false
	}
	cliFrameMax, err := r.U32()
	if err != nil {
		return false
	}
	cliHeartbeat, err := r.U16()
	if err != nil {
		return false
	}
	if cliChanMax > 0 && cliChanMax < c.channelMax {
		c.channelMax = cliChanMax
	}
	if cliFrameMax >= MinFrameMax && cliFrameMax < c.frameMax {
		c.frameMax = cliFrameMax
	}
	c.broker.mu.Lock()
	c.heartbeatSec = cliHeartbeat
	c.broker.mu.Unlock()

	// 6. Read Connection.Open.
	f, err = ReadFrame(c.reader, c.frameMax)
	if err != nil || f.Type != FrameMethod || f.Channel != 0 {
		return false
	}
	r = NewReader(f.Payload)
	classID, err = r.U16()
	methodID, err2 = r.U16()
	if err != nil || err2 != nil || classID != ClassConnection || methodID != MethodConnectionOpen {
		return false
	}
	vhost, err := r.ShortStr()
	if err != nil {
		return false
	}
	if vhost == "" {
		vhost = "/"
	}
	// MidBox dev mode accepts any client-requested vhost without rejection.
	c.broker.mu.Lock()
	c.vhost = vhost
	c.broker.mu.Unlock()

	// 7. Send Connection.Open-Ok.
	var openOk Writer
	openOk.MethodHeader(ClassConnection, MethodConnectionOpenOk)
	openOk.ShortStr("")
	if err := c.sendMethod(0, openOk.Bytes()); err != nil {
		return false
	}
	c.broker.totalOps.Add(1)
	return true
}

func parseAuthResponse(mechanism string, resp []byte) (string, string, bool) {
	switch strings.ToUpper(strings.TrimSpace(mechanism)) {
	case "PLAIN":
		parts := bytes.Split(resp, []byte{0})
		if len(parts) == 3 {
			return string(parts[1]), string(parts[2]), true
		}
		if len(parts) == 2 {
			return string(parts[0]), string(parts[1]), true
		}
		return "", "", false
	case "AMQPLAIN":
		// AMQPLAIN payload is a field table WITHOUT the leading 4-byte length prefix.
		sub := NewReader(resp)
		tbl := make(FieldTable)
		for sub.Remaining() > 0 {
			k, err := sub.ShortStr()
			if err != nil {
				return "", "", false
			}
			v, err := sub.FieldValue()
			if err != nil {
				return "", "", false
			}
			tbl[k] = v
		}
		u, _ := tbl["LOGIN"].(string)
		p, _ := tbl["PASSWORD"].(string)
		return u, p, true
	default:
		return "", "", true
	}
}

func (c *amqpConn) heartbeatLoop() {
	interval := time.Duration(c.heartbeatSec) * time.Second
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := c.sendHeartbeat(); err != nil {
				return
			}
		case <-c.closeCh:
			return
		}
	}
}

func (c *amqpConn) serveLoop() {
	for {
		if c.heartbeatSec > 0 {
			// Allow 3x heartbeat interval before considering peer dead.
			_ = c.raw.SetReadDeadline(time.Now().Add(time.Duration(c.heartbeatSec) * 3 * time.Second))
		}
		frame, err := ReadFrame(c.reader, c.frameMax)
		if err != nil {
			var amqpErr *AMQPError
			if errors.As(err, &amqpErr) {
				c.broker.errorCount.Add(1)
				_ = c.sendConnectionClose(amqpErr.Code, amqpErr.Text, amqpErr.ClassID, amqpErr.MethodID)
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !c.closed.Load() {
				c.broker.errorCount.Add(1)
			}
			return
		}

		switch frame.Type {
		case FrameHeartbeat:
			// Client heartbeat received; deadline refreshed on next iteration.
			continue
		case FrameMethod:
			c.broker.totalOps.Add(1)
			if cont := c.handleMethodFrame(frame.Channel, frame.Payload); !cont {
				return
			}
		case FrameHeader:
			if cont := c.handleHeaderFrame(frame.Channel, frame.Payload); !cont {
				return
			}
		case FrameBody:
			if cont := c.handleBodyFrame(frame.Channel, frame.Payload); !cont {
				return
			}
		default:
			c.broker.errorCount.Add(1)
			_ = c.sendConnectionClose(ReplyFrameError, fmt.Sprintf("unknown frame type %d", frame.Type), 0, 0)
			return
		}
	}
}
