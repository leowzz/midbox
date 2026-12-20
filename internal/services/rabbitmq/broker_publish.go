package rabbitmq

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// --- Publish / Route / Dead-Letter / TTL ---

// Publish routes a message through the specified exchange and dispatches to eligible consumers.
// Returns routedCount (number of queues that received the message) and any protocol error.
func (b *Broker) Publish(exchangeName, routingKey string, body []byte, props BasicProperties, clientLabel string) (int, error) {
	routed, notify, err := b.PublishCollect(exchangeName, routingKey, body, props, clientLabel)
	if err != nil {
		return 0, err
	}
	flushConns(notify)
	return routed, nil
}

// PublishCollect routes a message and returns affected connections without flushing yet,
// allowing the caller to emit Basic.Return / publisher confirm Basic.Ack before flushing Basic.Deliver.
func (b *Broker) PublishCollect(exchangeName, routingKey string, body []byte, props BasicProperties, clientLabel string) (int, []*amqpConn, error) {
	b.mu.Lock()
	routed, notify, err := b.publishLocked(exchangeName, routingKey, body, props, 0, clientLabel)
	b.mu.Unlock()
	return routed, notify, err
}

func (b *Broker) publishLocked(exchangeName, routingKey string, body []byte, props BasicProperties, deathDepth int, clientLabel string) (int, []*amqpConn, error) {
	ex, ok := b.exchanges[exchangeName]
	if !ok {
		return 0, nil, newChannelError(ReplyNotFound, fmt.Sprintf("no exchange %q in vhost %q", exchangeName, b.cfg.VHost), ClassBasic, MethodBasicPublish)
	}

	var matchedQueues []*Queue
	if exchangeName == "" {
		// Default direct exchange implicitly routes routingKey -> queue with same name.
		if q, ok := b.queues[routingKey]; ok {
			matchedQueues = append(matchedQueues, q)
		}
	} else {
		seen := make(map[string]struct{})
		for _, bind := range b.bindings {
			if bind.Exchange != exchangeName {
				continue
			}
			if _, dup := seen[bind.Queue]; dup {
				continue
			}
			if MatchBinding(ex.Type, bind.RoutingKey, bind.Arguments, routingKey, props.Headers) {
				if q, ok := b.queues[bind.Queue]; ok {
					seen[bind.Queue] = struct{}{}
					matchedQueues = append(matchedQueues, q)
				}
			}
		}
	}

	now := time.Now()
	b.publishedTotal.Add(1)

	evName := "publish"
	if deathDepth > 0 {
		evName = "dlx"
	}
	var firstQueue string
	if len(matchedQueues) == 1 {
		firstQueue = matchedQueues[0].Name
	} else if len(matchedQueues) > 1 {
		firstQueue = fmt.Sprintf("%s (+%d)", matchedQueues[0].Name, len(matchedQueues)-1)
	}
	b.recordActivity(ActivityEvent{
		Timestamp:    now.UnixMilli(),
		Event:        evName,
		Exchange:     exchangeName,
		RoutingKey:   routingKey,
		Queue:        firstQueue,
		Payload:      string(body),
		Size:         len(body),
		IsBinary:     !utf8.Valid(body),
		ContentType:  props.ContentType,
		DeliveryMode: props.DeliveryMode,
		Headers:      map[string]any(props.Headers),
		Client:       clientLabel,
	})

	if len(matchedQueues) == 0 {
		return 0, nil, nil
	}

	var notify []*amqpConn
	for _, q := range matchedQueues {
		b.nextMsgID++
		msg := &Message{
			ID:         b.nextMsgID,
			Exchange:   exchangeName,
			RoutingKey: routingKey,
			Body:       append([]byte(nil), body...),
			Properties: props.Clone(),
			EnqueuedAt: now,
			ExpiresAt:  computeExpiresAt(now, q.MessageTTLMs, props.Expiration),
			DeathCount: deathDepth,
		}

		// Enforce max_queue_messages by dropping oldest head message if full.
		if len(q.Ready) >= b.cfg.MaxQueueMessages {
			dropped := q.Ready[0]
			q.Ready = q.Ready[1:]
			if q.Durable && !q.Exclusive {
				_, _ = b.store.AppendAck(q.Name, dropped.ID)
			}
		}

		q.Ready = append(q.Ready, msg)
		if q.Durable && !q.Exclusive {
			needCompact, werr := b.store.AppendEnqueue(q.Name, msg.toPersisted())
			if werr != nil {
				q.Ready = q.Ready[:len(q.Ready)-1]
				return 0, nil, werr
			}
			if needCompact {
				_ = b.compactLocked()
			}
		}
		notify = append(notify, b.collectDeliveriesLocked(q)...)
	}
	return len(matchedQueues), notify, nil
}

func computeExpiresAt(now time.Time, queueTTLMs int64, msgExpStr string) time.Time {
	var minTTL int64 = -1
	if queueTTLMs > 0 {
		minTTL = queueTTLMs
	} else if queueTTLMs == 0 {
		// 0 means unset unless explicitly configured as 0; treat > 0 as active TTL.
	}
	if msgExpStr != "" {
		if ms, err := strconv.ParseInt(strings.TrimSpace(msgExpStr), 10, 64); err == nil && ms >= 0 {
			if minTTL < 0 || ms < minTTL {
				minTTL = ms
			}
		}
	}
	if minTTL < 0 {
		return time.Time{}
	}
	return now.Add(time.Duration(minTTL) * time.Millisecond)
}

func (b *Broker) deadLetterLocked(q *Queue, msg *Message, reason string) []*amqpConn {
	if !q.HasDLX || msg.DeathCount >= maxDLXDepth {
		return nil
	}
	if _, ok := b.exchanges[q.DeadLetterExchange]; !ok {
		return nil
	}
	rk := msg.RoutingKey
	if q.DeadLetterRoutingKey != "" {
		rk = q.DeadLetterRoutingKey
	}
	props := msg.Properties.Clone()
	props.Expiration = "" // prevent immediate re-expiration in DLQ
	if props.Headers == nil {
		props.Headers = make(FieldTable)
	}
	if _, exists := props.Headers["x-first-death-reason"]; !exists {
		props.Headers["x-first-death-exchange"] = msg.Exchange
		props.Headers["x-first-death-queue"] = q.Name
		props.Headers["x-first-death-reason"] = reason
	}
	deathEntry := FieldTable{
		"queue":        q.Name,
		"reason":       reason,
		"exchange":     msg.Exchange,
		"routing-keys": []any{msg.RoutingKey},
		"count":        int64(msg.DeathCount + 1),
		"time":         time.Now().UTC(),
	}
	if existing, ok := props.Headers["x-death"].([]any); ok {
		props.Headers["x-death"] = append([]any{deathEntry}, existing...)
	} else {
		props.Headers["x-death"] = []any{deathEntry}
	}

	b.dlxTotal.Add(1)
	if b.logger.Active() {
		b.logger.WarnLimited("dlx.routed", fmt.Sprintf("routed dead-letter from queue %q to %q (%s)", q.Name, q.DeadLetterExchange, reason), map[string]any{
			"queue":       q.Name,
			"dlx":         q.DeadLetterExchange,
			"routing_key": rk,
			"reason":      reason,
		})
	}
	_, notify, _ := b.publishLocked(q.DeadLetterExchange, rk, msg.Body, props, msg.DeathCount+1, "dlx:"+q.Name)
	return notify
}

func (b *Broker) SweepExpired() {
	b.mu.Lock()
	var notify []*amqpConn
	now := time.Now()
	for _, q := range b.queues {
		notify = append(notify, b.expireQueueHeadLocked(q, now)...)
	}
	b.mu.Unlock()
	flushConns(notify)
}

func (b *Broker) expireQueueHeadLocked(q *Queue, now time.Time) []*amqpConn {
	var notify []*amqpConn
	expiredCount := 0
	for len(q.Ready) > 0 && q.Ready[0].isExpired(now) {
		expired := q.Ready[0]
		q.Ready = q.Ready[1:]
		expiredCount++
		if q.Durable && !q.Exclusive {
			if needCompact, _ := b.store.AppendAck(q.Name, expired.ID); needCompact {
				_ = b.compactLocked()
			}
		}
		notify = append(notify, b.deadLetterLocked(q, expired, "expired")...)
	}
	if expiredCount > 0 {
		b.logTTLExpiredLocked(q.Name, expiredCount, now)
	}
	return notify
}

func (b *Broker) logTTLExpiredLocked(queueName string, expired int, now time.Time) {
	if !b.logger.Active() {
		return
	}
	if !b.ttlLogInit {
		b.ttlLogInit = true
		b.ttlLogTokens = ttlLogRateBurst - 1
		b.ttlLogLastRefill = now
	} else {
		if now.After(b.ttlLogLastRefill) {
			if added := int(now.Sub(b.ttlLogLastRefill) / ttlLogRateRefill); added > 0 {
				b.ttlLogTokens += added
				if b.ttlLogTokens >= ttlLogRateBurst {
					b.ttlLogTokens = ttlLogRateBurst
					b.ttlLogLastRefill = now
				} else {
					b.ttlLogLastRefill = b.ttlLogLastRefill.Add(time.Duration(added) * ttlLogRateRefill)
				}
			}
		}
		if b.ttlLogTokens <= 0 {
			b.ttlLogSuppressed++
			return
		}
		if b.ttlLogTokens == ttlLogRateBurst {
			b.ttlLogLastRefill = now
		}
		b.ttlLogTokens--
	}
	attrs := map[string]any{
		"queue":   queueName,
		"expired": expired,
	}
	if b.ttlLogSuppressed > 0 {
		attrs["midbox.suppressed_count"] = b.ttlLogSuppressed
		b.ttlLogSuppressed = 0
	}
	b.logger.Info("ttl.expired", fmt.Sprintf("expired %d messages from queue %q due to TTL", expired, queueName), attrs)
}
