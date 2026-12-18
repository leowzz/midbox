package rabbitmq

import (
	"errors"
	"fmt"
)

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
