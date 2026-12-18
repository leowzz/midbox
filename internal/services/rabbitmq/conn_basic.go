package rabbitmq

import "fmt"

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
