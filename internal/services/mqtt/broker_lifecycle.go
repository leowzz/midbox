package mqtt

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// ---- Delayed Will Timers (MQTT 5.0 §3.1.3.2.2) ----

func (b *Broker) schedulePendingWill(clientID string, will *willMessage, delay time.Duration) {
	b.willMu.Lock()
	defer b.willMu.Unlock()
	if b.closed.Load() {
		return
	}
	if old := b.pendingWills[clientID]; old != nil {
		old.timer.Stop()
	}
	b.willGen++
	gen := b.willGen
	pw := &pendingWill{
		gen:  gen,
		will: will,
	}
	pw.timer = time.AfterFunc(delay, func() {
		b.firePendingWill(clientID, gen)
	})
	b.pendingWills[clientID] = pw
}

func (b *Broker) firePendingWill(clientID string, gen uint64) {
	b.willMu.Lock()
	if b.closed.Load() {
		b.willMu.Unlock()
		return
	}
	pw := b.pendingWills[clientID]
	if pw == nil || pw.gen != gen {
		b.willMu.Unlock()
		return
	}
	delete(b.pendingWills, clientID)
	will := pw.will
	b.willMu.Unlock()

	b.publishWill(clientID, will)
}

func (b *Broker) cancelPendingWill(clientID string) {
	b.willMu.Lock()
	if pw := b.pendingWills[clientID]; pw != nil {
		pw.timer.Stop()
		delete(b.pendingWills, clientID)
	}
	b.willMu.Unlock()
}

func (b *Broker) popPendingWill(clientID string) *willMessage {
	b.willMu.Lock()
	defer b.willMu.Unlock()
	pw := b.pendingWills[clientID]
	if pw == nil {
		return nil
	}
	pw.timer.Stop()
	delete(b.pendingWills, clientID)
	return pw.will
}

func (b *Broker) cancelAllPendingWills() {
	b.willMu.Lock()
	for cid, pw := range b.pendingWills {
		pw.timer.Stop()
		delete(b.pendingWills, cid)
	}
	b.willMu.Unlock()
}

func (b *Broker) publishWill(clientID string, w *willMessage) {
	if w == nil || b.closed.Load() {
		return
	}
	willPkt := &PublishPacket{
		Topic:   w.Topic,
		Payload: append([]byte(nil), w.Payload...),
		QoS:     w.QoS,
		Retain:  w.Retain,
		Props:   w.Props.Clone(),
	}
	b.Publish(clientID, willPkt, true)
	b.logger.Info("lwt.published", fmt.Sprintf("MQTT published LWT for client %q on topic %q", clientID, w.Topic), map[string]any{
		"client_id": clientID,
		"topic":     w.Topic,
		"qos":       int(w.QoS),
		"retain":    w.Retain,
	})
}

// ---- Background Loops: Session Expiry Reaper, QoS Retry & Debounced Persistence ----

func (b *Broker) reapLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	nextTick := func() time.Duration {
		iv := time.Duration(b.reapIntervalNs.Load())
		if iv < 20*time.Millisecond {
			iv = 20 * time.Millisecond
		}
		return iv
	}
	timer := time.NewTimer(nextTick())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			b.reapExpiredSessions(time.Now())
			timer.Reset(nextTick())
		case <-b.reapResetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nextTick())
		case <-stopCh:
			return
		}
	}
}

func (b *Broker) reapExpiredSessions(now time.Time) int {
	type expiredWill struct {
		clientID string
		will     *willMessage
	}
	var wills []expiredWill
	var expiredIDs []string
	reaped := 0
	markDirty := false

	b.sessionsMu.Lock()
	for cid, sess := range b.sessions {
		sess.mu.Lock()
		if sess.ActiveClient == nil && sess.isExpiredLocked(now) {
			for filter := range sess.Subs {
				b.router.Unsubscribe(cid, filter)
			}
			delete(b.sessions, cid)
			reaped++
			expiredIDs = append(expiredIDs, cid)
			if sess.persisted {
				markDirty = true
			}
			if w := b.popPendingWill(cid); w != nil {
				wills = append(wills, expiredWill{clientID: cid, will: w})
			}
		}
		sess.mu.Unlock()
	}
	b.sessionsMu.Unlock()

	if markDirty {
		b.sessionStore.MarkDirty()
	}
	for _, cid := range expiredIDs {
		b.logger.Info("session.expired", fmt.Sprintf("MQTT session expired for client %q", cid), map[string]any{
			"client_id": cid,
		})
	}
	for _, ew := range wills {
		b.publishWill(ew.clientID, ew.will)
	}
	return reaped
}

func (b *Broker) retryLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	nextTick := func() time.Duration {
		iv := time.Duration(b.retryIntervalNs.Load())
		tick := iv / 2
		if tick < 10*time.Millisecond {
			tick = 10 * time.Millisecond
		}
		if tick > time.Second {
			tick = time.Second
		}
		return tick
	}
	timer := time.NewTimer(nextTick())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			b.retryInflight(time.Now())
			timer.Reset(nextTick())
		case <-b.retryResetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nextTick())
		case <-stopCh:
			return
		}
	}
}

func (b *Broker) retryInflight(now time.Time) {
	retryIv := time.Duration(b.retryIntervalNs.Load())
	if retryIv <= 0 {
		retryIv = defaultRetryInterval
	}

	b.sessionsMu.RLock()
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.sessionsMu.RUnlock()

	for _, sess := range sessions {
		var toSend []Packet
		sess.mu.Lock()
		active := sess.ActiveClient
		if active == nil || len(sess.InflightOut) == 0 {
			sess.mu.Unlock()
			continue
		}
		pids := make([]uint16, 0, len(sess.InflightOut))
		for pid, inf := range sess.InflightOut {
			if now.Sub(inf.sentAt) >= retryIv {
				pids = append(pids, pid)
			}
		}
		expiredAny := false
		if len(pids) > 0 {
			sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
			for _, pid := range pids {
				inf := sess.InflightOut[pid]
				if inf.state == inflightWaitPubComp {
					inf.sentAt = now
					toSend = append(toSend, &AckPacket{Kind: PacketPubRel, PacketID: pid, ReasonCode: ReasonSuccess})
					continue
				}
				dup, ok := preparePublishForSend(inf.pkt, inf.expiresAt, active.protoVersion, true, now)
				if !ok {
					delete(sess.InflightOut, pid)
					expiredAny = true
					continue
				}
				inf.sentAt = now
				toSend = append(toSend, dup)
			}
			if expiredAny {
				toSend = append(toSend, drainOfflineLocked(sess, active, now)...)
			}
		}
		shouldMark := expiredAny && sess.persisted
		sess.mu.Unlock()

		if shouldMark {
			b.sessionStore.MarkDirty()
		}
		if len(toSend) > 0 {
			b.sendPackets(active, toSend)
		}
	}
}

func (b *Broker) sessionPersistLoop(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	var debounce *time.Timer
	var debounceC <-chan time.Time
	defer func() {
		if debounce != nil {
			debounce.Stop()
		}
	}()
	for {
		select {
		case <-b.sessionStore.NotifyCh():
			if debounce == nil {
				debounce = time.NewTimer(sessionPersistDebounce)
				debounceC = debounce.C
			}
		case <-debounceC:
			debounce = nil
			debounceC = nil
			if err := b.FlushSessions(false); err != nil {
				debounce = time.NewTimer(time.Second)
				debounceC = debounce.C
			}
		case <-stopCh:
			return
		}
	}
}
