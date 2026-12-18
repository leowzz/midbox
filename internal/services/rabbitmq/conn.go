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
	exchange    string
	routingKey  string
	mandatory   bool
	immediate   bool
	hasHeader   bool
	bodySize    uint64
	props       BasicProperties
	body        []byte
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
	id            uint64
	broker        *Broker
	raw           net.Conn
	remoteAddr    string
	reader        *bufio.Reader
	writer        *bufio.Writer
	writeMu       sync.Mutex
	outMu         sync.Mutex
	pendingOut    []pendingDelivery
	closed        atomic.Bool
	closeCh       chan struct{}
	connectedAt   time.Time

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

func (c *amqpConn) handleMethodFrame(chID uint16, payload []byte) bool {
	r := NewReader(payload)
	classID, err := r.U16()
	if err != nil {
		return false
	}
	methodID, err := r.U16()
	if err != nil {
		return false
	}

	// Channel 0 methods: Connection class.
	if chID == 0 {
		if classID != ClassConnection {
			_ = c.sendConnectionClose(ReplyCommandInvalid, "non-connection method on channel 0", classID, methodID)
			return false
		}
		switch methodID {
		case MethodConnectionClose:
			var w Writer
			w.MethodHeader(ClassConnection, MethodConnectionCloseOk)
			_ = c.sendMethod(0, w.Bytes())
			return false
		case MethodConnectionCloseOk:
			return false
		default:
			_ = c.sendConnectionClose(ReplyCommandInvalid, "unexpected connection method", classID, methodID)
			return false
		}
	}

	// Channel.Open (20, 10) creates a channel.
	if classID == ClassChannel && methodID == MethodChannelOpen {
		if _, exists := c.channels[chID]; exists {
			_ = c.sendConnectionClose(ReplyChannelError, fmt.Sprintf("channel %d already open", chID), classID, methodID)
			return false
		}
		_, _ = r.ShortStr() // reserved-1
		c.broker.mu.Lock()
		c.channels[chID] = &amqpChannel{
			id:         chID,
			conn:       c,
			flowActive: true,
			consumers:  make(map[string]*Consumer),
			unacked:    make(map[uint64]*unackedEntry),
		}
		c.broker.mu.Unlock()

		var w Writer
		w.MethodHeader(ClassChannel, MethodChannelOpenOk)
		w.LongStr("") // AMQP 0-9-1 requires longstr (4 zero bytes) for Channel.Open-Ok
		return c.sendMethod(chID, w.Bytes()) == nil
	}

	ch, ok := c.channels[chID]
	if !ok {
		if classID == ClassChannel && methodID == MethodChannelCloseOk {
			return true
		}
		_ = c.sendConnectionClose(ReplyChannelError, fmt.Sprintf("channel %d is not open", chID), classID, methodID)
		return false
	}

	if ch.closed {
		if classID == ClassChannel && methodID == MethodChannelCloseOk {
			c.broker.mu.Lock()
			delete(c.channels, chID)
			c.broker.mu.Unlock()
		}
		return true
	}

	if ch.pendingPub != nil && !(classID == ClassChannel && (methodID == MethodChannelClose || methodID == MethodChannelCloseOk)) {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyUnexpectedFrame, "expected content header or body frame", classID, methodID)
		return false
	}

	var opErr error
	switch classID {
	case ClassChannel:
		opErr = c.handleChannelMethod(ch, methodID, r)
	case ClassExchange:
		opErr = c.handleExchangeMethod(ch, methodID, r)
	case ClassQueue:
		opErr = c.handleQueueMethod(ch, methodID, r)
	case ClassBasic:
		opErr = c.handleBasicMethod(ch, methodID, r)
	case ClassConfirm:
		opErr = c.handleConfirmMethod(ch, methodID, r)
	default:
		opErr = newConnectionError(ReplyNotImplemented, fmt.Sprintf("unsupported class %d", classID), classID, methodID)
	}

	if opErr != nil {
		return c.handleProtocolError(ch, opErr)
	}
	return true
}

func (c *amqpConn) handleProtocolError(ch *amqpChannel, err error) bool {
	c.broker.errorCount.Add(1)
	var amqpErr *AMQPError
	if !errors.As(err, &amqpErr) {
		amqpErr = newConnectionError(ReplyInternalError, err.Error(), 0, 0)
	}
	if amqpErr.Connection {
		_ = c.sendConnectionClose(amqpErr.Code, amqpErr.Text, amqpErr.ClassID, amqpErr.MethodID)
		return false
	}
	// Channel exception: clean up channel state and send Channel.Close.
	c.broker.mu.Lock()
	ch.closed = true
	c.broker.mu.Unlock()
	c.broker.CloseChannel(ch)
	return c.sendChannelClose(ch.id, amqpErr.Code, amqpErr.Text, amqpErr.ClassID, amqpErr.MethodID) == nil
}

func (c *amqpConn) handleChannelMethod(ch *amqpChannel, methodID uint16, r *Reader) error {
	switch methodID {
	case MethodChannelFlow:
		active, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed channel.flow", ClassChannel, methodID)
		}
		c.broker.SetChannelFlow(ch, active)
		var w Writer
		w.MethodHeader(ClassChannel, MethodChannelFlowOk)
		w.Bool(active)
		return c.sendMethod(ch.id, w.Bytes())

	case MethodChannelFlowOk:
		return nil

	case MethodChannelClose:
		_, _ = r.U16()      // reply-code
		_, _ = r.ShortStr() // reply-text
		_, _ = r.U16()      // class-id
		_, _ = r.U16()      // method-id
		c.broker.CloseChannel(ch)
		c.broker.mu.Lock()
		delete(c.channels, ch.id)
		c.broker.mu.Unlock()
		var w Writer
		w.MethodHeader(ClassChannel, MethodChannelCloseOk)
		return c.sendMethod(ch.id, w.Bytes())

	case MethodChannelCloseOk:
		c.broker.CloseChannel(ch)
		c.broker.mu.Lock()
		delete(c.channels, ch.id)
		c.broker.mu.Unlock()
		return nil

	default:
		return newConnectionError(ReplyCommandInvalid, fmt.Sprintf("unsupported channel method %d", methodID), ClassChannel, methodID)
	}
}

func (c *amqpConn) handleExchangeMethod(ch *amqpChannel, methodID uint16, r *Reader) error {
	switch methodID {
	case MethodExchangeDeclare:
		if _, err := r.U16(); err != nil { // reserved-1
			return newConnectionError(ReplyFrameError, "malformed exchange.declare", ClassExchange, methodID)
		}
		name, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.declare", ClassExchange, methodID)
		}
		exType, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.declare", ClassExchange, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.declare", ClassExchange, methodID)
		}
		passive := bits&(1<<0) != 0
		durable := bits&(1<<1) != 0
		autoDelete := bits&(1<<2) != 0
		internal := bits&(1<<3) != 0
		noWait := bits&(1<<4) != 0
		args, err := r.Table()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.declare arguments", ClassExchange, methodID)
		}

		if err := c.broker.DeclareExchange(name, exType, passive, durable, autoDelete, internal, args); err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassExchange, MethodExchangeDeclareOk)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	case MethodExchangeDelete:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.delete", ClassExchange, methodID)
		}
		name, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.delete", ClassExchange, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed exchange.delete", ClassExchange, methodID)
		}
		ifUnused := bits&(1<<0) != 0
		noWait := bits&(1<<1) != 0
		if err := c.broker.DeleteExchange(name, ifUnused); err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassExchange, MethodExchangeDeleteOk)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	default:
		return newConnectionError(ReplyNotImplemented, fmt.Sprintf("unsupported exchange method %d", methodID), ClassExchange, methodID)
	}
}

func (c *amqpConn) handleQueueMethod(ch *amqpChannel, methodID uint16, r *Reader) error {
	switch methodID {
	case MethodQueueDeclare:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.declare", ClassQueue, methodID)
		}
		name, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.declare", ClassQueue, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.declare", ClassQueue, methodID)
		}
		passive := bits&(1<<0) != 0
		durable := bits&(1<<1) != 0
		exclusive := bits&(1<<2) != 0
		autoDelete := bits&(1<<3) != 0
		noWait := bits&(1<<4) != 0
		args, err := r.Table()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.declare arguments", ClassQueue, methodID)
		}

		qName, msgCnt, consCnt, err := c.broker.DeclareQueue(c.id, name, passive, durable, exclusive, autoDelete, args)
		if err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassQueue, MethodQueueDeclareOk)
			w.ShortStr(qName)
			w.U32(msgCnt)
			w.U32(consCnt)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	case MethodQueueBind:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind", ClassQueue, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind", ClassQueue, methodID)
		}
		exchangeName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind", ClassQueue, methodID)
		}
		routingKey, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind", ClassQueue, methodID)
		}
		noWait, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind", ClassQueue, methodID)
		}
		args, err := r.Table()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.bind arguments", ClassQueue, methodID)
		}

		if err := c.broker.BindQueue(c.id, queueName, exchangeName, routingKey, args); err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassQueue, MethodQueueBindOk)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	case MethodQueueUnbind:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.unbind", ClassQueue, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.unbind", ClassQueue, methodID)
		}
		exchangeName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.unbind", ClassQueue, methodID)
		}
		routingKey, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.unbind", ClassQueue, methodID)
		}
		args, err := r.Table()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.unbind arguments", ClassQueue, methodID)
		}
		if err := c.broker.UnbindQueue(c.id, queueName, exchangeName, routingKey, args); err != nil {
			return err
		}
		var w Writer
		w.MethodHeader(ClassQueue, MethodQueueUnbindOk)
		return c.sendMethod(ch.id, w.Bytes())

	case MethodQueuePurge:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.purge", ClassQueue, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.purge", ClassQueue, methodID)
		}
		noWait, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.purge", ClassQueue, methodID)
		}
		purged, err := c.broker.PurgeQueue(c.id, queueName)
		if err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassQueue, MethodQueuePurgeOk)
			w.U32(purged)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	case MethodQueueDelete:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.delete", ClassQueue, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.delete", ClassQueue, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed queue.delete", ClassQueue, methodID)
		}
		ifUnused := bits&(1<<0) != 0
		ifEmpty := bits&(1<<1) != 0
		noWait := bits&(1<<2) != 0

		purged, err := c.broker.DeleteQueue(c.id, queueName, ifUnused, ifEmpty)
		if err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassQueue, MethodQueueDeleteOk)
			w.U32(purged)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	default:
		return newConnectionError(ReplyNotImplemented, fmt.Sprintf("unsupported queue method %d", methodID), ClassQueue, methodID)
	}
}

func (c *amqpConn) handleBasicMethod(ch *amqpChannel, methodID uint16, r *Reader) error {
	switch methodID {
	case MethodBasicQos:
		_, err := r.U32() // prefetch-size (ignored per RabbitMQ)
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.qos", ClassBasic, methodID)
		}
		prefetchCount, err := r.U16()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.qos", ClassBasic, methodID)
		}
		global, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.qos", ClassBasic, methodID)
		}
		c.broker.SetQos(ch, prefetchCount, global)
		var w Writer
		w.MethodHeader(ClassBasic, MethodBasicQosOk)
		return c.sendMethod(ch.id, w.Bytes())

	case MethodBasicConsume:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.consume", ClassBasic, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.consume", ClassBasic, methodID)
		}
		consumerTag, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.consume", ClassBasic, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.consume", ClassBasic, methodID)
		}
		noAck := bits&(1<<1) != 0
		exclusive := bits&(1<<2) != 0
		noWait := bits&(1<<3) != 0
		if _, err := r.Table(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.consume arguments", ClassBasic, methodID)
		}

		tag, notify, err := c.broker.Consume(ch, queueName, consumerTag, noAck, exclusive, noWait)
		if err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassBasic, MethodBasicConsumeOk)
			w.ShortStr(tag)
			if err := c.sendMethod(ch.id, w.Bytes()); err != nil {
				return err
			}
			// Activate only after Basic.Consume-Ok is on the wire so no Basic.Deliver can overtake it.
			c.broker.ActivateConsumer(ch, tag)
		} else {
			flushConns(notify)
		}
		return nil

	case MethodBasicCancel:
		consumerTag, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.cancel", ClassBasic, methodID)
		}
		noWait, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.cancel", ClassBasic, methodID)
		}
		if err := c.broker.Cancel(ch, consumerTag); err != nil {
			return err
		}
		if !noWait {
			var w Writer
			w.MethodHeader(ClassBasic, MethodBasicCancelOk)
			w.ShortStr(consumerTag)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil

	case MethodBasicPublish:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.publish", ClassBasic, methodID)
		}
		exchange, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.publish", ClassBasic, methodID)
		}
		routingKey, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.publish", ClassBasic, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.publish", ClassBasic, methodID)
		}
		ch.pendingPub = &publishState{
			exchange:   exchange,
			routingKey: routingKey,
			mandatory:  bits&(1<<0) != 0,
			immediate:  bits&(1<<1) != 0,
		}
		return nil

	case MethodBasicGet:
		if _, err := r.U16(); err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.get", ClassBasic, methodID)
		}
		queueName, err := r.ShortStr()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.get", ClassBasic, methodID)
		}
		noAck, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.get", ClassBasic, methodID)
		}
		msg, dtag, remaining, notify, err := c.broker.Get(ch, queueName, noAck)
		if err != nil {
			return err
		}
		flushConns(notify)
		if msg == nil {
			var w Writer
			w.MethodHeader(ClassBasic, MethodBasicGetEmpty)
			w.ShortStr("")
			return c.sendMethod(ch.id, w.Bytes())
		}
		return c.sendBasicGetOk(ch.id, dtag, msg, remaining)

	case MethodBasicAck:
		deliveryTag, err := r.U64()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.ack", ClassBasic, methodID)
		}
		multiple, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.ack", ClassBasic, methodID)
		}
		return c.broker.Ack(ch, deliveryTag, multiple)

	case MethodBasicNack:
		deliveryTag, err := r.U64()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.nack", ClassBasic, methodID)
		}
		bits, err := r.U8()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.nack", ClassBasic, methodID)
		}
		multiple := bits&(1<<0) != 0
		requeue := bits&(1<<1) != 0
		return c.broker.Nack(ch, deliveryTag, multiple, requeue, MethodBasicNack)

	case MethodBasicReject:
		deliveryTag, err := r.U64()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.reject", ClassBasic, methodID)
		}
		requeue, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed basic.reject", ClassBasic, methodID)
		}
		return c.broker.Nack(ch, deliveryTag, false, requeue, MethodBasicReject)

	case MethodBasicRecover:
		_, _ = r.Bool() // requeue
		affected := c.broker.RecoverPrepare(ch, true)
		var w Writer
		w.MethodHeader(ClassBasic, MethodBasicRecoverOk)
		if err := c.sendMethod(ch.id, w.Bytes()); err != nil {
			c.broker.RecoverFinish(ch, affected)
			return err
		}
		c.broker.RecoverFinish(ch, affected)
		return nil

	case MethodBasicRecoverAsync:
		_, _ = r.Bool() // requeue
		affected := c.broker.RecoverPrepare(ch, false)
		c.broker.RecoverFinish(ch, affected)
		return nil

	default:
		return newConnectionError(ReplyNotImplemented, fmt.Sprintf("unsupported basic method %d", methodID), ClassBasic, methodID)
	}
}

func (c *amqpConn) handleConfirmMethod(ch *amqpChannel, methodID uint16, r *Reader) error {
	switch methodID {
	case MethodConfirmSelect:
		noWait, err := r.Bool()
		if err != nil {
			return newConnectionError(ReplyFrameError, "malformed confirm.select", ClassConfirm, methodID)
		}
		ch.confirmMode = true
		if !noWait {
			var w Writer
			w.MethodHeader(ClassConfirm, MethodConfirmSelectOk)
			return c.sendMethod(ch.id, w.Bytes())
		}
		return nil
	default:
		return newConnectionError(ReplyNotImplemented, fmt.Sprintf("unsupported confirm method %d", methodID), ClassConfirm, methodID)
	}
}

func (c *amqpConn) handleHeaderFrame(chID uint16, payload []byte) bool {
	if chID == 0 {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyChannelError, "content header on channel 0", 0, 0)
		return false
	}
	ch, ok := c.channels[chID]
	if !ok {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyChannelError, fmt.Sprintf("channel %d is not open", chID), 0, 0)
		return false
	}
	if ch.closed {
		return true
	}
	if ch.pendingPub == nil || ch.pendingPub.hasHeader {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyUnexpectedFrame, "unexpected content header frame", 0, 0)
		return false
	}
	classID, bodySize, props, err := DecodeHeaderPayload(payload)
	if err != nil {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyFrameError, "malformed content header: "+err.Error(), 0, 0)
		return false
	}
	if classID != ClassBasic {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyUnexpectedFrame, fmt.Sprintf("unexpected content header class %d", classID), classID, 0)
		return false
	}
	ch.pendingPub.hasHeader = true
	ch.pendingPub.bodySize = bodySize
	ch.pendingPub.props = props
	if bodySize > 0 {
		if bodySize > 64*1024*1024 {
			c.broker.errorCount.Add(1)
			_ = c.sendConnectionClose(ReplyContentTooLarge, "message body exceeds 64 MiB limit", ClassBasic, MethodBasicPublish)
			return false
		}
		initCap := bodySize
		if initCap > 64*1024 {
			initCap = 64 * 1024
		}
		ch.pendingPub.body = make([]byte, 0, initCap)
		return true
	}
	return c.finishPublish(ch)
}

func (c *amqpConn) handleBodyFrame(chID uint16, payload []byte) bool {
	if chID == 0 {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyChannelError, "content body on channel 0", 0, 0)
		return false
	}
	ch, ok := c.channels[chID]
	if !ok {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyChannelError, fmt.Sprintf("channel %d is not open", chID), 0, 0)
		return false
	}
	if ch.closed {
		return true
	}
	if ch.pendingPub == nil || !ch.pendingPub.hasHeader {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyUnexpectedFrame, "unexpected content body frame", 0, 0)
		return false
	}
	ch.pendingPub.body = append(ch.pendingPub.body, payload...)
	if uint64(len(ch.pendingPub.body)) < ch.pendingPub.bodySize {
		return true
	}
	if uint64(len(ch.pendingPub.body)) > ch.pendingPub.bodySize {
		c.broker.errorCount.Add(1)
		_ = c.sendConnectionClose(ReplyFrameError, "content body exceeded declared body size", 0, 0)
		return false
	}
	return c.finishPublish(ch)
}

func (c *amqpConn) finishPublish(ch *amqpChannel) bool {
	pub := ch.pendingPub
	ch.pendingPub = nil

	routed, notify, err := c.broker.PublishCollect(pub.exchange, pub.routingKey, pub.body, pub.props, c.remoteAddr)
	if err != nil {
		return c.handleProtocolError(ch, err)
	}

	if pub.mandatory && routed == 0 {
		if err := c.sendBasicReturn(ch.id, ReplyNoRoute, "NO_ROUTE", pub.exchange, pub.routingKey, pub.props, pub.body); err != nil {
			return false
		}
	}

	if ch.confirmMode {
		ch.publishSeq++
		var ackW Writer
		ackW.MethodHeader(ClassBasic, MethodBasicAck)
		ackW.U64(ch.publishSeq)
		ackW.Bool(false)
		if err := c.sendMethod(ch.id, ackW.Bytes()); err != nil {
			return false
		}
	}
	flushConns(notify)
	return true
}
