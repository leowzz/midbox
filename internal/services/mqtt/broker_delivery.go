package mqtt

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func (b *Broker) handleInboundPublish(c *clientConn, pkt *PublishPacket) bool {
	// Resolve MQTT 5.0 Topic Alias.
	if c.protoVersion == Proto5 && pkt.Props != nil && pkt.Props.TopicAlias != nil {
		alias := *pkt.Props.TopicAlias
		if alias == 0 || alias > topicAliasMax {
			c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
			b.errorCount.Add(1)
			b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT invalid topic alias in PUBLISH", fmt.Sprintf("topic alias %d out of range", alias))
			return false
		}
		if pkt.Topic != "" {
			c.topicAliasesIn[alias] = pkt.Topic
		} else {
			resolved, ok := c.topicAliasesIn[alias]
			if !ok {
				c.send(&DisconnectPacket{ReasonCode: ReasonProtocolError})
				b.errorCount.Add(1)
				b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT unregistered topic alias in PUBLISH", fmt.Sprintf("unknown topic alias %d", alias))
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
		b.logProtocolError(c.session.ClientID, connRemoteAddr(c.conn), "MQTT invalid publish topic", err.Error())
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
		shouldMark := c.session.persisted && !dup
		c.session.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		if !dup {
			b.Publish(clientID, pkt, true)
		}
		c.send(&AckPacket{Kind: PacketPubRec, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	}
	return true
}

func (b *Broker) handleInboundAck(c *clientConn, pkt *AckPacket) {
	sess := c.session
	now := time.Now()
	switch pkt.Kind {
	case PacketPubAck:
		var drained []Packet
		sess.mu.Lock()
		_, existed := sess.InflightOut[pkt.PacketID]
		delete(sess.InflightOut, pkt.PacketID)
		if sess.ActiveClient == c {
			drained = drainOfflineLocked(sess, c, now)
		}
		shouldMark := sess.persisted && (existed || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(c, drained)
	case PacketPubRec:
		if c.protoVersion == Proto5 && pkt.ReasonCode >= 0x80 {
			// MQTT 5.0 §4.3.3: PUBREC error reason code terminates the QoS 2 flow; do not send PUBREL.
			var drained []Packet
			sess.mu.Lock()
			_, existed := sess.InflightOut[pkt.PacketID]
			delete(sess.InflightOut, pkt.PacketID)
			if sess.ActiveClient == c {
				drained = drainOfflineLocked(sess, c, now)
			}
			shouldMark := sess.persisted && (existed || len(drained) > 0)
			sess.mu.Unlock()
			if shouldMark {
				b.sessionStore.MarkDirty()
			}
			b.sendPackets(c, drained)
			return
		}
		sess.mu.Lock()
		updated := false
		if inf, ok := sess.InflightOut[pkt.PacketID]; ok {
			inf.state = inflightWaitPubComp
			inf.sentAt = now
			updated = true
		}
		shouldMark := sess.persisted && updated
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		c.send(&AckPacket{Kind: PacketPubRel, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubRel:
		sess.mu.Lock()
		_, existed := sess.InflightIn[pkt.PacketID]
		delete(sess.InflightIn, pkt.PacketID)
		shouldMark := sess.persisted && existed
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		c.send(&AckPacket{Kind: PacketPubComp, PacketID: pkt.PacketID, ReasonCode: ReasonSuccess})
	case PacketPubComp:
		var drained []Packet
		sess.mu.Lock()
		_, existed := sess.InflightOut[pkt.PacketID]
		delete(sess.InflightOut, pkt.PacketID)
		if sess.ActiveClient == c {
			drained = drainOfflineLocked(sess, c, now)
		}
		shouldMark := sess.persisted && (existed || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(c, drained)
	}
}

func (b *Broker) handleSubscribe(c *clientConn, pkt *SubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Subscriptions))
	var retainedToDeliver []*queuedPublish
	subsChanged := false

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
		if sess.persisted {
			subsChanged = true
		}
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
					if sec == 0 {
						sec = 1
					}
					props.MessageExpiryInterval = &sec
				}
				if props.IsEmpty() {
					props = nil
				}
			}
			var expCopy *time.Time
			if rm.ExpiresAt != nil {
				t := *rm.ExpiresAt
				expCopy = &t
			}
			retainedToDeliver = append(retainedToDeliver, &queuedPublish{
				pkt: &PublishPacket{
					Topic:   rm.Topic,
					Payload: append([]byte(nil), rm.Payload...),
					QoS:     effQoS,
					Retain:  true,
					Props:   props,
				},
				expiresAt: expCopy,
			})
		}
	}

	if subsChanged {
		b.sessionStore.MarkDirty()
	}

	c.send(&SubAckPacket{
		PacketID:    pkt.PacketID,
		ReasonCodes: codes,
	})

	for _, item := range retainedToDeliver {
		b.deliverToSession(sess, item.pkt, item.expiresAt)
	}
}

func (b *Broker) handleUnsubscribe(c *clientConn, pkt *UnsubscribePacket) {
	sess := c.session
	codes := make([]byte, len(pkt.Filters))
	subsChanged := false
	for i, filter := range pkt.Filters {
		sess.mu.Lock()
		_, existed := sess.Subs[filter]
		delete(sess.Subs, filter)
		if existed && sess.persisted {
			subsChanged = true
		}
		sess.mu.Unlock()
		removed := b.router.Unsubscribe(sess.ClientID, filter)
		if existed || removed {
			codes[i] = ReasonSuccess
		} else {
			codes[i] = ReasonNoSubscriptionExisted
		}
	}
	if subsChanged {
		b.sessionStore.MarkDirty()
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
		if b.deliverToSession(target, out, expiresAt) {
			delivered++
		}
	}
	return seq, delivered
}

func (b *Broker) deliverToSession(sess *Session, pkt *PublishPacket, expiresAt *time.Time) bool {
	now := time.Now()
	sess.mu.Lock()
	active := sess.ActiveClient
	if active != nil {
		if pkt.QoS == 0 {
			out := *pkt
			if active.protoVersion != Proto5 {
				out.Props = nil
			}
			sess.mu.Unlock()
			if active.send(&out) {
				b.messagesSent.Add(1)
				return true
			}
			return false
		}

		receiveMax := int(active.receiveMaximum)
		if receiveMax <= 0 {
			receiveMax = int(defaultReceiveMaximum)
		}

		if len(sess.InflightOut) < receiveMax && len(sess.OfflineQueue) == 0 {
			out := clonePublishPacket(pkt)
			if active.protoVersion != Proto5 {
				out.Props = nil
			}
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:       out,
				state:     st,
				sentAt:    now,
				expiresAt: cloneTimePtr(expiresAt),
			}
			shouldMark := sess.persisted
			sess.mu.Unlock()
			if shouldMark {
				b.sessionStore.MarkDirty()
			}
			if active.send(out) {
				b.messagesSent.Add(1)
				return true
			}
			return false
		}

		// ReceiveMaximum reached (or pending queue already non-empty): preserve FIFO order.
		queued := false
		if len(sess.OfflineQueue) < maxOfflineQueue {
			sess.OfflineQueue = append(sess.OfflineQueue, &queuedPublish{
				pkt:       clonePublishPacket(pkt),
				expiresAt: cloneTimePtr(expiresAt),
			})
			queued = true
		}
		drained := drainOfflineLocked(sess, active, now)
		shouldMark := sess.persisted && (queued || len(drained) > 0)
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		b.sendPackets(active, drained)
		return queued || len(drained) > 0
	}

	// Client is offline with a persistent session: queue QoS 1 & 2 messages.
	if pkt.QoS > 0 && len(sess.OfflineQueue) < maxOfflineQueue {
		sess.OfflineQueue = append(sess.OfflineQueue, &queuedPublish{
			pkt:       clonePublishPacket(pkt),
			expiresAt: cloneTimePtr(expiresAt),
		})
		shouldMark := sess.persisted
		sess.mu.Unlock()
		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		return true
	}
	sess.mu.Unlock()
	return false
}

func (b *Broker) sendPackets(c *clientConn, pkts []Packet) {
	for _, pkt := range pkts {
		if c.send(pkt) {
			if _, ok := pkt.(*PublishPacket); ok {
				b.messagesSent.Add(1)
			}
		}
	}
}

func clonePublishPacket(pkt *PublishPacket) *PublishPacket {
	cp := *pkt
	if pkt.Payload != nil {
		cp.Payload = append([]byte(nil), pkt.Payload...)
	}
	if pkt.Props != nil {
		cp.Props = pkt.Props.Clone()
	}
	return &cp
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func preparePublishForSend(pkt *PublishPacket, expiresAt *time.Time, proto byte, dup bool, now time.Time) (*PublishPacket, bool) {
	if expiresAt != nil && now.After(*expiresAt) {
		return nil, false
	}
	out := *pkt
	out.Dup = dup
	if proto != Proto5 {
		out.Props = nil
		return &out, true
	}
	if out.Props != nil {
		out.Props = out.Props.Clone()
	}
	if expiresAt != nil {
		rem := expiresAt.Sub(now)
		sec := uint32(rem / time.Second)
		if sec == 0 && rem > 0 {
			sec = 1
		}
		if out.Props == nil {
			out.Props = &Properties{}
		}
		out.Props.MessageExpiryInterval = &sec
	}
	return &out, true
}

// drainOfflineLocked pops pending QoS 1/2 messages from sess.OfflineQueue while
// len(sess.InflightOut) < c.receiveMaximum. Caller must hold sess.mu.
func drainOfflineLocked(sess *Session, c *clientConn, now time.Time) []Packet {
	if len(sess.OfflineQueue) == 0 || c == nil {
		return nil
	}
	receiveMax := int(c.receiveMaximum)
	if receiveMax <= 0 {
		receiveMax = int(defaultReceiveMaximum)
	}
	var toSend []Packet
	consumed := 0
	for consumed < len(sess.OfflineQueue) {
		if len(sess.InflightOut) >= receiveMax {
			break
		}
		q := sess.OfflineQueue[consumed]
		consumed++
		if q == nil || q.pkt == nil {
			continue
		}
		out, ok := preparePublishForSend(q.pkt, q.expiresAt, c.protoVersion, false, now)
		if !ok {
			continue
		}
		if out.QoS > 0 {
			pid := sess.nextPacketIDLocked()
			out.PacketID = pid
			st := inflightWaitPubAck
			if out.QoS == 2 {
				st = inflightWaitPubRec
			}
			sess.InflightOut[pid] = &inflightOut{
				pkt:       out,
				state:     st,
				sentAt:    now,
				expiresAt: cloneTimePtr(q.expiresAt),
			}
		}
		toSend = append(toSend, out)
	}
	if consumed > 0 {
		if consumed == len(sess.OfflineQueue) {
			for i := range sess.OfflineQueue {
				sess.OfflineQueue[i] = nil
			}
			sess.OfflineQueue = sess.OfflineQueue[:0]
		} else {
			n := copy(sess.OfflineQueue, sess.OfflineQueue[consumed:])
			for i := n; i < len(sess.OfflineQueue); i++ {
				sess.OfflineQueue[i] = nil
			}
			sess.OfflineQueue = sess.OfflineQueue[:n]
		}
	}
	return toSend
}
