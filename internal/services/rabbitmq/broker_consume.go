package rabbitmq

import (
	"fmt"
	"sort"
	"time"
)

// --- Consume / Cancel / Get / Ack / Nack / Reject / Recover ---

func (b *Broker) Consume(ch *amqpChannel, queueName, consumerTag string, noAck, exclusive, activateNow bool) (string, []*amqpConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return "", nil, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassBasic, MethodBasicConsume)
	}
	if q.Exclusive && q.OwnerConnID != ch.conn.id {
		return "", nil, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassBasic, MethodBasicConsume)
	}
	if exclusive && len(q.Consumers) > 0 {
		return "", nil, newChannelError(ReplyAccessRefused, fmt.Sprintf("queue %q already has consumers", queueName), ClassBasic, MethodBasicConsume)
	}
	for _, existing := range q.Consumers {
		if existing.Exclusive {
			return "", nil, newChannelError(ReplyAccessRefused, fmt.Sprintf("queue %q has an exclusive consumer", queueName), ClassBasic, MethodBasicConsume)
		}
	}

	if consumerTag == "" {
		b.nextGenID++
		consumerTag = fmt.Sprintf("amq.ctag-%d-%d", ch.conn.id, b.nextGenID)
	}
	if _, dup := ch.consumers[consumerTag]; dup {
		return "", nil, newChannelError(ReplyNotImplemented, fmt.Sprintf("duplicate consumer tag %q", consumerTag), ClassBasic, MethodBasicConsume)
	}

	cons := &Consumer{
		Tag:       consumerTag,
		QueueName: queueName,
		Conn:      ch.conn,
		Channel:   ch,
		NoAck:     noAck,
		Exclusive: exclusive,
		Active:    activateNow,
	}
	q.Consumers = append(q.Consumers, cons)
	q.HadConsumer = true
	ch.consumers[consumerTag] = cons

	var notify []*amqpConn
	if activateNow {
		notify = b.collectDeliveriesLocked(q)
	}
	return consumerTag, notify, nil
}

// ActivateConsumer enables a newly registered consumer after Basic.Consume-Ok has been sent,
// guaranteeing no Basic.Deliver can overtake Basic.Consume-Ok on the wire.
func (b *Broker) ActivateConsumer(ch *amqpChannel, consumerTag string) {
	b.mu.Lock()
	var notify []*amqpConn
	if cons, ok := ch.consumers[consumerTag]; ok {
		cons.Active = true
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = b.collectDeliveriesLocked(q)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) Cancel(ch *amqpChannel, consumerTag string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	cons, ok := ch.consumers[consumerTag]
	if !ok {
		return nil // idempotent
	}
	delete(ch.consumers, consumerTag)
	if q, ok := b.queues[cons.QueueName]; ok {
		removeConsumerFromQueue(q, cons)
		if q.AutoDelete && q.HadConsumer && len(q.Consumers) == 0 {
			durable := q.Durable && !q.Exclusive
			b.deleteQueueInternalLocked(q.Name)
			if durable {
				_ = b.saveTopologyLocked()
			}
		}
	}
	return nil
}

func (b *Broker) Get(ch *amqpChannel, queueName string, noAck bool) (*Message, uint64, uint32, []*amqpConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q, ok := b.queues[queueName]
	if !ok {
		return nil, 0, 0, nil, newChannelError(ReplyNotFound, fmt.Sprintf("no queue %q in vhost %q", queueName, b.cfg.VHost), ClassBasic, MethodBasicGet)
	}
	if q.Exclusive && q.OwnerConnID != ch.conn.id {
		return nil, 0, 0, nil, newChannelError(ReplyResourceLocked, fmt.Sprintf("queue %q is exclusive to another connection", queueName), ClassBasic, MethodBasicGet)
	}

	notify := b.expireQueueHeadLocked(q, time.Now())
	if len(q.Ready) == 0 {
		return nil, 0, 0, notify, nil
	}

	msg := q.Ready[0]
	q.Ready = q.Ready[1:]
	rem := uint32(len(q.Ready))

	ch.deliveryTag++
	tag := ch.deliveryTag
	if noAck {
		if q.Durable && !q.Exclusive {
			if needCompact, _ := b.store.AppendAck(q.Name, msg.ID); needCompact {
				_ = b.compactLocked()
			}
		}
	} else {
		q.UnackedCnt++
		ch.unacked[tag] = &unackedEntry{
			DeliveryTag: tag,
			QueueName:   q.Name,
			Message:     msg,
		}
	}
	b.deliveredTotal.Add(1)
	snap := &Message{
		ID:          msg.ID,
		Exchange:    msg.Exchange,
		RoutingKey:  msg.RoutingKey,
		Body:        append([]byte(nil), msg.Body...),
		Properties:  msg.Properties.Clone(),
		Redelivered: msg.Redelivered,
	}
	return snap, tag, rem, notify, nil
}

func (b *Broker) Ack(ch *amqpChannel, deliveryTag uint64, multiple bool) error {
	b.mu.Lock()
	entries, err := selectUnackedLocked(ch, deliveryTag, multiple, ClassBasic, MethodBasicAck)
	if err != nil {
		b.mu.Unlock()
		return err
	}

	var notify []*amqpConn
	affected := make(map[string]struct{})
	for _, entry := range entries {
		delete(ch.unacked, entry.DeliveryTag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		if q, ok := b.queues[entry.QueueName]; ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			if q.Durable && !q.Exclusive {
				if needCompact, _ := b.store.AppendAck(q.Name, entry.Message.ID); needCompact {
					_ = b.compactLocked()
				}
			}
			affected[q.Name] = struct{}{}
		}
		b.ackedTotal.Add(1)
	}

	for qName := range affected {
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()

	flushConns(notify)
	return nil
}

func (b *Broker) Nack(ch *amqpChannel, deliveryTag uint64, multiple, requeue bool, methodID uint16) error {
	b.mu.Lock()
	entries, err := selectUnackedLocked(ch, deliveryTag, multiple, ClassBasic, methodID)
	if err != nil {
		b.mu.Unlock()
		return err
	}

	var notify []*amqpConn
	affected := make(map[string]struct{})
	requeueByQueue := make(map[string][]*Message)

	for _, entry := range entries {
		delete(ch.unacked, entry.DeliveryTag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		q, ok := b.queues[entry.QueueName]
		if ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			affected[q.Name] = struct{}{}
			if requeue {
				entry.Message.Redelivered = true
				requeueByQueue[q.Name] = append(requeueByQueue[q.Name], entry.Message)
			} else {
				if q.Durable && !q.Exclusive {
					if needCompact, _ := b.store.AppendAck(q.Name, entry.Message.ID); needCompact {
						_ = b.compactLocked()
					}
				}
				notify = append(notify, b.deadLetterLocked(q, entry.Message, "rejected")...)
			}
		}
		b.nackedTotal.Add(1)
	}

	for qName, msgs := range requeueByQueue {
		if q, ok := b.queues[qName]; ok {
			q.Ready = append(msgs, q.Ready...)
		}
	}
	for qName := range affected {
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()

	flushConns(notify)
	return nil
}

// RecoverPrepare requeues all unacked messages on ch while pausing ch deliveries
// until Basic.Recover-Ok has been sent to the wire.
func (b *Broker) RecoverPrepare(ch *amqpChannel, pauseChannel bool) []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	if pauseChannel {
		ch.pausedForReply = true
	}
	if len(ch.unacked) == 0 {
		return nil
	}
	tags := make([]uint64, 0, len(ch.unacked))
	for tag := range ch.unacked {
		tags = append(tags, tag)
	}
	sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })

	byQueue := make(map[string][]*Message)
	for _, tag := range tags {
		entry := ch.unacked[tag]
		delete(ch.unacked, tag)
		if cons, ok := ch.consumers[entry.ConsumerTag]; ok && cons.UnackedCount > 0 {
			cons.UnackedCount--
		}
		if q, ok := b.queues[entry.QueueName]; ok {
			if q.UnackedCnt > 0 {
				q.UnackedCnt--
			}
			entry.Message.Redelivered = true
			byQueue[q.Name] = append(byQueue[q.Name], entry.Message)
		}
	}

	affected := make([]string, 0, len(byQueue))
	for qName, msgs := range byQueue {
		if q, ok := b.queues[qName]; ok {
			q.Ready = append(msgs, q.Ready...)
			affected = append(affected, qName)
		}
	}
	return affected
}

// RecoverFinish unpauses ch and dispatches queued messages on all affected queues.
func (b *Broker) RecoverFinish(ch *amqpChannel, affectedQueues []string) {
	b.mu.Lock()
	ch.pausedForReply = false
	var notify []*amqpConn
	seen := make(map[string]struct{}, len(affectedQueues))
	for _, qName := range affectedQueues {
		seen[qName] = struct{}{}
		if q, ok := b.queues[qName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	for _, cons := range ch.consumers {
		if _, dup := seen[cons.QueueName]; dup {
			continue
		}
		seen[cons.QueueName] = struct{}{}
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) SetQos(ch *amqpChannel, prefetchCount uint16, global bool) {
	b.mu.Lock()
	if global {
		ch.channelPrefetch = prefetchCount
	} else {
		ch.consumerPrefetch = prefetchCount
	}
	var notify []*amqpConn
	seen := make(map[string]struct{})
	for _, cons := range ch.consumers {
		if _, dup := seen[cons.QueueName]; dup {
			continue
		}
		seen[cons.QueueName] = struct{}{}
		if q, ok := b.queues[cons.QueueName]; ok {
			notify = append(notify, b.collectDeliveriesLocked(q)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) SetChannelFlow(ch *amqpChannel, active bool) {
	b.mu.Lock()
	ch.flowActive = active
	var notify []*amqpConn
	if active {
		seen := make(map[string]struct{})
		for _, cons := range ch.consumers {
			if _, dup := seen[cons.QueueName]; dup {
				continue
			}
			seen[cons.QueueName] = struct{}{}
			if q, ok := b.queues[cons.QueueName]; ok {
				notify = append(notify, b.collectDeliveriesLocked(q)...)
			}
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) CloseChannel(ch *amqpChannel) {
	b.mu.Lock()
	var affected []*Queue
	seen := make(map[string]struct{})
	b.cleanupChannelLocked(ch, func(q *Queue) {
		if _, ok := seen[q.Name]; !ok {
			seen[q.Name] = struct{}{}
			affected = append(affected, q)
		}
	})
	var notify []*amqpConn
	for _, q := range affected {
		if cur, ok := b.queues[q.Name]; ok {
			notify = append(notify, b.collectDeliveriesLocked(cur)...)
		}
	}
	b.mu.Unlock()
	flushConns(notify)
}

func selectUnackedLocked(ch *amqpChannel, deliveryTag uint64, multiple bool, classID, methodID uint16) ([]*unackedEntry, error) {
	if !multiple {
		entry, ok := ch.unacked[deliveryTag]
		if !ok {
			return nil, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("unknown delivery tag %d", deliveryTag), classID, methodID)
		}
		return []*unackedEntry{entry}, nil
	}
	// Per AMQP 0-9-1: multiple=true with deliveryTag=0 selects all unacked deliveries;
	// any non-zero deliveryTag must exist in the channel's unacked set.
	if deliveryTag != 0 {
		if _, ok := ch.unacked[deliveryTag]; !ok {
			return nil, newChannelError(ReplyPreconditionFailed, fmt.Sprintf("unknown delivery tag %d", deliveryTag), classID, methodID)
		}
	}
	tags := make([]uint64, 0, len(ch.unacked))
	for tag := range ch.unacked {
		if deliveryTag == 0 || tag <= deliveryTag {
			tags = append(tags, tag)
		}
	}
	sort.Slice(tags, func(i, j int) bool { return tags[i] < tags[j] })
	out := make([]*unackedEntry, 0, len(tags))
	for _, tag := range tags {
		out = append(out, ch.unacked[tag])
	}
	return out, nil
}

// collectDeliveriesLocked pops ready messages from q, enqueues immutable deliveries
// onto each target connection's FIFO outbox under b.mu -> c.outMu, and returns the
// connections to flush once b.mu is released.
func (b *Broker) collectDeliveriesLocked(q *Queue) []*amqpConn {
	now := time.Now()
	notify := b.expireQueueHeadLocked(q, now)

	for len(q.Ready) > 0 && len(q.Consumers) > 0 {
		if q.Ready[0].isExpired(now) {
			notify = append(notify, b.expireQueueHeadLocked(q, now)...)
			continue
		}

		cons := nextEligibleConsumer(q)
		if cons == nil {
			break
		}

		msg := q.Ready[0]
		q.Ready = q.Ready[1:]

		ch := cons.Channel
		ch.deliveryTag++
		dtag := ch.deliveryTag

		if cons.NoAck {
			if q.Durable && !q.Exclusive {
				if needCompact, _ := b.store.AppendAck(q.Name, msg.ID); needCompact {
					_ = b.compactLocked()
				}
			}
		} else {
			q.UnackedCnt++
			cons.UnackedCount++
			ch.unacked[dtag] = &unackedEntry{
				DeliveryTag: dtag,
				QueueName:   q.Name,
				ConsumerTag: cons.Tag,
				Message:     msg,
			}
		}
		b.deliveredTotal.Add(1)
		cons.Conn.enqueueDelivery(pendingDelivery{
			Conn:        cons.Conn,
			ChannelID:   ch.id,
			ConsumerTag: cons.Tag,
			DeliveryTag: dtag,
			Redelivered: msg.Redelivered,
			Exchange:    msg.Exchange,
			RoutingKey:  msg.RoutingKey,
			Properties:  msg.Properties.Clone(),
			Body:        append([]byte(nil), msg.Body...),
		})
		notify = append(notify, cons.Conn)
	}
	return notify
}

func nextEligibleConsumer(q *Queue) *Consumer {
	n := len(q.Consumers)
	if n == 0 {
		return nil
	}
	for i := 0; i < n; i++ {
		idx := (q.RRIdx + i) % n
		c := q.Consumers[idx]
		if consumerCanReceive(c) {
			q.RRIdx = (idx + 1) % n
			return c
		}
	}
	return nil
}

func consumerCanReceive(c *Consumer) bool {
	if c == nil || c.Channel == nil || c.Conn == nil {
		return false
	}
	if !c.Active || c.Conn.closed.Load() {
		return false
	}
	if !c.Channel.flowActive || c.Channel.closed || c.Channel.pausedForReply {
		return false
	}
	if c.NoAck {
		return true
	}
	if c.Channel.consumerPrefetch > 0 && c.UnackedCount >= int(c.Channel.consumerPrefetch) {
		return false
	}
	if c.Channel.channelPrefetch > 0 && len(c.Channel.unacked) >= int(c.Channel.channelPrefetch) {
		return false
	}
	return true
}

func flushConns(conns []*amqpConn) {
	if len(conns) == 0 {
		return
	}
	if len(conns) == 1 {
		conns[0].flushDeliveries()
		return
	}
	seen := make(map[*amqpConn]struct{}, len(conns))
	for _, c := range conns {
		if c == nil {
			continue
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		c.flushDeliveries()
	}
}
