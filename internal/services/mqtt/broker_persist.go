package mqtt

import (
	"fmt"
	"sort"
	"time"
)

// ---- Persistent Session Load & Snapshot ----

func (b *Broker) loadPersistedSessions() error {
	list, err := b.sessionStore.Load()
	if err != nil || len(list) == 0 {
		return err
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	pruned := false
	var expiredIDs []string

	b.sessionsMu.Lock()
	for _, ps := range list {
		if ps.ClientID == "" {
			pruned = true
			continue
		}
		proto := ps.Proto
		if proto != Proto311 && proto != Proto5 {
			proto = Proto311
		}
		expiry := ps.SessionExpiryInterval
		if proto == Proto311 {
			expiry = sessionExpiryInfinite
		}
		if expiry == 0 {
			pruned = true
			continue
		}
		disconnAt := ps.DisconnectedAt
		if disconnAt > 0 && expiry != sessionExpiryInfinite && nowMs-disconnAt >= int64(expiry)*1000 {
			pruned = true
			expiredIDs = append(expiredIDs, ps.ClientID)
			continue
		}
		if disconnAt == 0 {
			disconnAt = nowMs
		}

		sess := newSession(ps.ClientID, false)
		sess.ProtocolVersion = proto
		sess.SessionExpiryInterval = expiry
		sess.DisconnectedAt = disconnAt
		sess.LastActive = time.UnixMilli(disconnAt)
		sess.persisted = true
		if ps.NextPacketID > 0 {
			sess.NextPacketID = ps.NextPacketID
		}

		for _, sub := range ps.Subscriptions {
			if err := b.router.Subscribe(ps.ClientID, sub); err == nil {
				sess.Subs[sub.Filter] = sub
			}
		}
		for _, pq := range ps.OfflineQueue {
			if len(sess.OfflineQueue) >= maxOfflineQueue {
				break
			}
			qp := persistedToQueued(pq, now)
			if qp == nil {
				pruned = true
				continue
			}
			sess.OfflineQueue = append(sess.OfflineQueue, qp)
		}
		for _, pi := range ps.InflightOut {
			pid, inf := persistedToInflight(pi, now)
			if inf == nil || pid == 0 {
				pruned = true
				continue
			}
			sess.InflightOut[pid] = inf
		}
		for _, pid := range ps.InflightIn {
			if pid > 0 {
				sess.InflightIn[pid] = &PublishPacket{PacketID: pid, QoS: 2}
			}
		}
		b.sessions[ps.ClientID] = sess
	}
	b.sessionsMu.Unlock()

	for _, cid := range expiredIDs {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT persisted session expired for client %q", cid), map[string]any{
			"client_id": cid,
		})
	}
	if pruned {
		b.sessionStore.MarkDirty()
	}
	return nil
}

func (b *Broker) snapshotPersistentSessions() []PersistedSession {
	now := time.Now()

	b.sessionsMu.RLock()
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.sessionsMu.RUnlock()

	out := make([]PersistedSession, 0, len(sessions))
	for _, s := range sessions {
		s.mu.Lock()
		if !s.isPersistentLocked() || (s.ActiveClient == nil && s.isExpiredLocked(now)) {
			s.mu.Unlock()
			continue
		}
		subs := make([]SubOption, 0, len(s.Subs))
		for _, sub := range s.Subs {
			subs = append(subs, sub)
		}
		sort.Slice(subs, func(i, j int) bool { return subs[i].Filter < subs[j].Filter })

		var offline []PersistedPublish
		if len(s.OfflineQueue) > 0 {
			offline = make([]PersistedPublish, 0, len(s.OfflineQueue))
			for _, q := range s.OfflineQueue {
				if q == nil || q.pkt == nil {
					continue
				}
				if q.expiresAt != nil && now.After(*q.expiresAt) {
					continue
				}
				offline = append(offline, queuedToPersisted(q))
			}
		}

		var inflight []PersistedInflight
		if len(s.InflightOut) > 0 {
			pids := make([]uint16, 0, len(s.InflightOut))
			for pid := range s.InflightOut {
				pids = append(pids, pid)
			}
			sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
			inflight = make([]PersistedInflight, 0, len(pids))
			for _, pid := range pids {
				inf := s.InflightOut[pid]
				if inf == nil || inf.pkt == nil {
					continue
				}
				if inf.expiresAt != nil && now.After(*inf.expiresAt) {
					continue
				}
				inflight = append(inflight, inflightToPersisted(pid, inf))
			}
		}

		var inflightIn []uint16
		if len(s.InflightIn) > 0 {
			inflightIn = make([]uint16, 0, len(s.InflightIn))
			for pid := range s.InflightIn {
				inflightIn = append(inflightIn, pid)
			}
			sort.Slice(inflightIn, func(i, j int) bool { return inflightIn[i] < inflightIn[j] })
		}

		ps := PersistedSession{
			ClientID:              s.ClientID,
			Proto:                 s.ProtocolVersion,
			SessionExpiryInterval: s.SessionExpiryInterval,
			DisconnectedAt:        s.DisconnectedAt,
			Subscriptions:         subs,
			OfflineQueue:          offline,
			InflightOut:           inflight,
			InflightIn:            inflightIn,
			NextPacketID:          s.NextPacketID,
		}
		s.mu.Unlock()
		out = append(out, ps)
	}
	return out
}

func propertiesToPersisted(p *Properties) *PersistedProperties {
	if p == nil || p.IsEmpty() {
		return nil
	}
	pp := &PersistedProperties{
		ContentType:   p.ContentType,
		ResponseTopic: p.ResponseTopic,
	}
	if p.PayloadFormatIndicator != nil {
		v := *p.PayloadFormatIndicator
		pp.PayloadFormatIndicator = &v
	}
	if p.MessageExpiryInterval != nil {
		v := *p.MessageExpiryInterval
		pp.MessageExpiryInterval = &v
	}
	if len(p.CorrelationData) > 0 {
		pp.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if p.SubscriptionIdentifier != nil {
		v := *p.SubscriptionIdentifier
		pp.SubscriptionIdentifier = &v
	}
	if len(p.UserProperties) > 0 {
		pp.UserProperties = append([]UserProperty(nil), p.UserProperties...)
	}
	if pp.PayloadFormatIndicator == nil && pp.MessageExpiryInterval == nil &&
		pp.ContentType == "" && pp.ResponseTopic == "" &&
		len(pp.CorrelationData) == 0 && pp.SubscriptionIdentifier == nil &&
		len(pp.UserProperties) == 0 {
		return nil
	}
	return pp
}

func persistedToProperties(pp *PersistedProperties) *Properties {
	if pp == nil {
		return nil
	}
	p := &Properties{
		ContentType:   pp.ContentType,
		ResponseTopic: pp.ResponseTopic,
	}
	if pp.PayloadFormatIndicator != nil {
		v := *pp.PayloadFormatIndicator
		p.PayloadFormatIndicator = &v
	}
	if pp.MessageExpiryInterval != nil {
		v := *pp.MessageExpiryInterval
		p.MessageExpiryInterval = &v
	}
	if len(pp.CorrelationData) > 0 {
		p.CorrelationData = append([]byte(nil), pp.CorrelationData...)
	}
	if pp.SubscriptionIdentifier != nil {
		v := *pp.SubscriptionIdentifier
		p.SubscriptionIdentifier = &v
	}
	if len(pp.UserProperties) > 0 {
		p.UserProperties = append([]UserProperty(nil), pp.UserProperties...)
	}
	if p.IsEmpty() {
		return nil
	}
	return p
}

func queuedToPersisted(q *queuedPublish) PersistedPublish {
	pp := PersistedPublish{
		Topic:    q.pkt.Topic,
		Payload:  append([]byte(nil), q.pkt.Payload...),
		QoS:      q.pkt.QoS,
		Retain:   q.pkt.Retain,
		PacketID: q.pkt.PacketID,
		Props:    propertiesToPersisted(q.pkt.Props),
	}
	if q.expiresAt != nil {
		pp.ExpiresAtMs = q.expiresAt.UnixMilli()
	}
	return pp
}

func persistedToQueued(pp PersistedPublish, now time.Time) *queuedPublish {
	if pp.Topic == "" {
		return nil
	}
	var exp *time.Time
	if pp.ExpiresAtMs > 0 {
		t := time.UnixMilli(pp.ExpiresAtMs)
		if now.After(t) {
			return nil
		}
		exp = &t
	}
	return &queuedPublish{
		pkt: &PublishPacket{
			Topic:    pp.Topic,
			Payload:  append([]byte(nil), pp.Payload...),
			QoS:      pp.QoS,
			Retain:   pp.Retain,
			PacketID: pp.PacketID,
			Props:    persistedToProperties(pp.Props),
		},
		expiresAt: exp,
	}
}

func inflightToPersisted(pid uint16, inf *inflightOut) PersistedInflight {
	pi := PersistedInflight{
		PacketID: pid,
		State:    uint8(inf.state),
		Publish: queuedToPersisted(&queuedPublish{
			pkt:       inf.pkt,
			expiresAt: inf.expiresAt,
		}),
	}
	if !inf.sentAt.IsZero() {
		pi.SentAtMs = inf.sentAt.UnixMilli()
	}
	return pi
}

func persistedToInflight(pi PersistedInflight, now time.Time) (uint16, *inflightOut) {
	qp := persistedToQueued(pi.Publish, now)
	if qp == nil {
		return 0, nil
	}
	qp.pkt.PacketID = pi.PacketID
	st := inflightState(pi.State)
	if st != inflightWaitPubAck && st != inflightWaitPubRec && st != inflightWaitPubComp {
		st = inflightWaitPubAck
		if qp.pkt.QoS == 2 {
			st = inflightWaitPubRec
		}
	}
	sentAt := now
	if pi.SentAtMs > 0 {
		sentAt = time.UnixMilli(pi.SentAtMs)
	}
	return pi.PacketID, &inflightOut{
		pkt:       qp.pkt,
		state:     st,
		sentAt:    sentAt,
		expiresAt: qp.expiresAt,
	}
}
