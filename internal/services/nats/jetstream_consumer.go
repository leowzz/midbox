package nats

import (
	"sort"
	"strconv"
	"time"
)

type jsPendingMsg struct {
	streamSeq   uint64
	consumerSeq uint64
	delivered   int
	sentAt      time.Time
	deadline    time.Time
	redeliverAt time.Time
	queued      bool
}

type jsPullWaiter struct {
	replyTo       string
	remaining     int
	maxBytes      int
	bytesSent     int
	expiresAt     time.Time
	idleHeartbeat time.Duration
	lastActivity  time.Time
}

type jsConsumer struct {
	stream  string
	name    string
	created time.Time
	cfg     ConsumerConfig

	nextSeq         uint64
	initialSeqs     []uint64 // used by deliver_policy == "last_per_subject"
	delivered       SequenceInfo
	ackFloor        SequenceInfo
	pending         map[uint64]*jsPendingMsg
	ackedAboveFloor map[uint64]uint64 // streamSeq -> consumerSeq
	redeliverQueue  []uint64
	waiters         []*jsPullWaiter
	numRedelivered  int
}

func newJSConsumer(s *jsStream, name string, cfg ConsumerConfig, now time.Time) *jsConsumer {
	c := &jsConsumer{
		stream:          s.cfg.Name,
		name:            name,
		created:         now,
		cfg:             cfg,
		pending:         make(map[uint64]*jsPendingMsg),
		ackedAboveFloor: make(map[uint64]uint64),
	}

	switch cfg.DeliverPolicy {
	case "new":
		c.nextSeq = s.lastSeq + 1
	case "last":
		var lastSeq uint64
		for i := len(s.msgs) - 1; i >= 0; i-- {
			if c.matchesSubject(s.msgs[i].Subject) {
				lastSeq = s.msgs[i].Seq
				break
			}
		}
		if lastSeq > 0 {
			c.nextSeq = lastSeq
		} else {
			c.nextSeq = s.lastSeq + 1
		}
	case "by_start_sequence":
		c.nextSeq = cfg.OptStartSeq
		if c.nextSeq < s.firstSeq {
			c.nextSeq = s.firstSeq
		}
		if c.nextSeq == 0 {
			c.nextSeq = 1
		}
	case "by_start_time":
		c.nextSeq = s.lastSeq + 1
		if cfg.OptStartTime != nil {
			for _, m := range s.msgs {
				if !m.Timestamp.Before(*cfg.OptStartTime) && c.matchesSubject(m.Subject) {
					c.nextSeq = m.Seq
					break
				}
			}
		}
	case "last_per_subject":
		var seqs []uint64
		for subj, list := range s.bySubject {
			if len(list) == 0 || !c.matchesSubject(subj) {
				continue
			}
			seqs = append(seqs, list[len(list)-1])
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		c.initialSeqs = seqs
		c.nextSeq = s.lastSeq + 1
	default: // "all"
		c.nextSeq = s.firstSeq
		if c.nextSeq == 0 {
			c.nextSeq = 1
		}
	}
	return c
}

func restoreJSConsumer(s *jsStream, st *persistedConsumerState) *jsConsumer {
	c := &jsConsumer{
		stream:          s.cfg.Name,
		name:            st.Name,
		created:         st.Created,
		cfg:             st.Config,
		nextSeq:         st.NextSeq,
		delivered:       st.Delivered,
		ackFloor:        st.AckFloor,
		pending:         make(map[uint64]*jsPendingMsg),
		ackedAboveFloor: make(map[uint64]uint64),
	}
	// Redeliver any unacked messages between ackFloor and delivered on restart.
	if c.cfg.AckPolicy != "none" && c.ackFloor.Stream < c.delivered.Stream {
		c.nextSeq = c.ackFloor.Stream + 1
	}
	if c.nextSeq < s.firstSeq {
		c.nextSeq = s.firstSeq
	}
	if c.nextSeq == 0 {
		c.nextSeq = 1
	}
	return c
}

func (c *jsConsumer) matchesSubject(subject string) bool {
	if len(c.cfg.FilterSubjects) > 0 {
		for _, pat := range c.cfg.FilterSubjects {
			if MatchSubject(pat, subject) {
				return true
			}
		}
		return false
	}
	if c.cfg.FilterSubject != "" {
		return MatchSubject(c.cfg.FilterSubject, subject)
	}
	return true
}

func (c *jsConsumer) isPull() bool {
	return c.cfg.DeliverSubject == ""
}

func (c *jsConsumer) canDeliverNew() bool {
	if c.cfg.AckPolicy == "none" || c.cfg.MaxAckPending <= 0 {
		return true
	}
	return len(c.pending) < c.cfg.MaxAckPending
}

func (c *jsConsumer) numPendingLocked(s *jsStream) uint64 {
	var count uint64
	for _, seq := range c.initialSeqs {
		if _, ok := s.bySeq[seq]; ok {
			count++
		}
	}
	if len(s.msgs) > 0 && c.nextSeq <= s.lastSeq {
		idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq >= c.nextSeq })
		for i := idx; i < len(s.msgs); i++ {
			if c.matchesSubject(s.msgs[i].Subject) {
				count++
			}
		}
	}
	return count
}

func (c *jsConsumer) infoLocked(s *jsStream, respType string, router *SubjectRouter) ConsumerInfo {
	pushBound := false
	if c.cfg.DeliverSubject != "" && router != nil {
		pushBound = router.HasSubscriberInGroup(c.cfg.DeliverSubject, c.cfg.DeliverGroup)
	}
	return ConsumerInfo{
		JSApiResponse:  JSApiResponse{Type: respType},
		Stream:         s.cfg.Name,
		Name:           c.name,
		Created:        c.created,
		Config:         c.cfg,
		Delivered:      c.delivered,
		AckFloor:       c.ackFloor,
		NumAckPending:  len(c.pending),
		NumRedelivered: c.numRedelivered,
		NumWaiting:     len(c.waiters),
		NumPending:     c.numPendingLocked(s),
		PushBound:      pushBound,
	}
}

type candidateSource uint8

const (
	srcNone candidateSource = iota
	srcRedeliver
	srcInitial
	srcStream
)

// nextCandidateLocked pops the next message ready for delivery (redeliver first, then initialSeqs, then stream scan).
func (c *jsConsumer) nextCandidateLocked(s *jsStream, now time.Time) (msg *jsMessage, deliveredCount int, src candidateSource) {
	c.enqueueExpiredPendingLocked(s, now)

	// 1. Check redelivery queue
	for len(c.redeliverQueue) > 0 {
		seq := c.redeliverQueue[0]
		c.redeliverQueue = c.redeliverQueue[1:]
		p, ok := c.pending[seq]
		if !ok {
			continue
		}
		p.queued = false
		m := s.bySeq[seq]
		if m == nil {
			delete(c.pending, seq)
			continue
		}
		if c.cfg.MaxDeliver > 0 && p.delivered >= c.cfg.MaxDeliver {
			delete(c.pending, seq)
			continue
		}
		p.delivered++
		p.sentAt = now
		p.deadline = now.Add(c.ackWait())
		p.redeliverAt = time.Time{}
		return m, p.delivered, srcRedeliver
	}

	if !c.canDeliverNew() {
		return nil, 0, srcNone
	}

	// 2. Check initialSeqs (for last_per_subject)
	for len(c.initialSeqs) > 0 {
		seq := c.initialSeqs[0]
		c.initialSeqs = c.initialSeqs[1:]
		m := s.bySeq[seq]
		if m == nil {
			continue
		}
		return m, 1, srcInitial
	}

	// 3. Scan stream from nextSeq
	if len(s.msgs) == 0 || c.nextSeq > s.lastSeq {
		return nil, 0, srcNone
	}
	idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq >= c.nextSeq })
	for i := idx; i < len(s.msgs); i++ {
		m := s.msgs[i]
		c.nextSeq = m.Seq + 1
		if c.matchesSubject(m.Subject) {
			return m, 1, srcStream
		}
	}
	return nil, 0, srcNone
}

func (c *jsConsumer) rewindCandidateLocked(seq uint64, src candidateSource) {
	switch src {
	case srcRedeliver:
		if p, ok := c.pending[seq]; ok && p.delivered > 1 {
			p.delivered--
			p.queued = true
		}
		c.redeliverQueue = append([]uint64{seq}, c.redeliverQueue...)
	case srcInitial:
		c.initialSeqs = append([]uint64{seq}, c.initialSeqs...)
	case srcStream:
		c.nextSeq = seq
	}
}

func (c *jsConsumer) ackWait() time.Duration {
	if c.cfg.AckWait > 0 {
		return c.cfg.AckWait
	}
	return jsDefaultAckWait
}

func (c *jsConsumer) buildDeliveryLocked(s *jsStream, m *jsMessage, deliveredCount int, isRedelivery bool, routeSubject string, now time.Time) outboundDelivery {
	c.delivered.Consumer++
	c.delivered.Stream = m.Seq
	tsCopy := now
	c.delivered.Last = &tsCopy

	if isRedelivery {
		if p, ok := c.pending[m.Seq]; ok {
			p.consumerSeq = c.delivered.Consumer
		}
		c.numRedelivered++
	} else if c.cfg.AckPolicy == "none" {
		oldFloor := c.ackFloor.Stream
		c.ackFloor = c.delivered
		c.applyRetentionOnAckLocked(s, m.Seq, oldFloor, c.ackFloor.Stream)
	} else {
		c.pending[m.Seq] = &jsPendingMsg{
			streamSeq:   m.Seq,
			consumerSeq: c.delivered.Consumer,
			delivered:   deliveredCount,
			sentAt:      now,
			deadline:    now.Add(c.ackWait()),
		}
	}

	pending := c.numPendingLocked(s)
	ackSubj := jsAckSubject(s.cfg.Name, c.name, deliveredCount, m.Seq, c.delivered.Consumer, m.Timestamp, pending)

	var rawHdrs, payload []byte
	if c.cfg.HeadersOnly {
		hdrs := cloneHeaderMap(m.RawHeaders)
		hdrs[hdrMsgSize] = strconv.Itoa(len(m.Payload))
		rawHdrs = BuildHeaderBlock(hdrs, "")
		payload = nil
	} else {
		rawHdrs = append([]byte(nil), m.RawHeaders...)
		payload = append([]byte(nil), m.Payload...)
	}

	var deliverGroup string
	if !c.isPull() {
		deliverGroup = c.cfg.DeliverGroup
	}
	return outboundDelivery{
		routeSubject: routeSubject,
		deliverGroup: deliverGroup,
		wireSubject:  m.Subject,
		replyTo:      ackSubj,
		rawHeaders:   rawHdrs,
		payload:      payload,
	}
}

func (c *jsConsumer) deliverPushLocked(s *jsStream, router *SubjectRouter, now time.Time) []outboundDelivery {
	if c.isPull() {
		return nil
	}
	if router != nil && !router.HasSubscriberInGroup(c.cfg.DeliverSubject, c.cfg.DeliverGroup) {
		return nil
	}
	var out []outboundDelivery
	for {
		m, delivCount, src := c.nextCandidateLocked(s, now)
		if m == nil {
			break
		}
		out = append(out, c.buildDeliveryLocked(s, m, delivCount, src == srcRedeliver, c.cfg.DeliverSubject, now))
	}
	return out
}

func (c *jsConsumer) satisfyWaitersLocked(s *jsStream, now time.Time) []outboundDelivery {
	if !c.isPull() || len(c.waiters) == 0 {
		return nil
	}
	var out []outboundDelivery
	var kept []*jsPullWaiter
	for _, w := range c.waiters {
		for w.remaining > 0 {
			m, delivCount, src := c.nextCandidateLocked(s, now)
			if m == nil {
				break
			}
			msgBytes := len(m.Payload) + len(m.RawHeaders)
			if w.maxBytes > 0 && w.bytesSent > 0 && w.bytesSent+msgBytes > w.maxBytes {
				c.rewindCandidateLocked(m.Seq, src)
				w.remaining = 0
				break
			}
			w.bytesSent += msgBytes
			w.remaining--
			w.lastActivity = now
			out = append(out, c.buildDeliveryLocked(s, m, delivCount, src == srcRedeliver, w.replyTo, now))
		}
		if w.remaining > 0 {
			kept = append(kept, w)
		}
	}
	c.waiters = kept
	return out
}

func (c *jsConsumer) onNewMessageLocked(s *jsStream, router *SubjectRouter, now time.Time) []outboundDelivery {
	if c.isPull() {
		return c.satisfyWaitersLocked(s, now)
	}
	return c.deliverPushLocked(s, router, now)
}

func (c *jsConsumer) enqueueExpiredPendingLocked(s *jsStream, now time.Time) bool {
	if c.cfg.AckPolicy == "none" || len(c.pending) == 0 {
		return false
	}
	var ready []uint64
	for seq, p := range c.pending {
		if p.queued {
			continue
		}
		if !p.redeliverAt.IsZero() {
			if !now.Before(p.redeliverAt) {
				ready = append(ready, seq)
			}
		} else if !p.deadline.IsZero() && !now.Before(p.deadline) {
			ready = append(ready, seq)
		}
	}
	if len(ready) == 0 {
		return false
	}
	sort.Slice(ready, func(i, j int) bool { return ready[i] < ready[j] })
	queuedAny := false
	for _, seq := range ready {
		p := c.pending[seq]
		if c.cfg.MaxDeliver > 0 && p.delivered >= c.cfg.MaxDeliver {
			delete(c.pending, seq)
			oldFloor, newFloor := c.advanceAckFloorLocked(seq, p.consumerSeq, now)
			c.applyRetentionOnAckLocked(s, seq, oldFloor, newFloor)
			continue
		}
		p.queued = true
		c.redeliverQueue = append(c.redeliverQueue, seq)
		queuedAny = true
	}
	return queuedAny
}

func (c *jsConsumer) tickLocked(s *jsStream, router *SubjectRouter, now time.Time) []outboundDelivery {
	var out []outboundDelivery

	// 1. Check pending messages for ack_wait expiry or delayed -NAK
	if c.enqueueExpiredPendingLocked(s, now) {
		if c.isPull() {
			out = append(out, c.satisfyWaitersLocked(s, now)...)
		} else {
			out = append(out, c.deliverPushLocked(s, router, now)...)
		}
	}

	// 2. Check waiting pull requests for timeout or idle heartbeat
	if len(c.waiters) > 0 {
		var active []*jsPullWaiter
		for _, w := range c.waiters {
			if !w.expiresAt.IsZero() && !now.Before(w.expiresAt) {
				hdrs := map[string]string{hdrPendingMessages: strconv.Itoa(w.remaining)}
				out = append(out, outboundDelivery{
					routeSubject: w.replyTo,
					wireSubject:  w.replyTo,
					rawHeaders:   BuildHeaderBlock(hdrs, "408 Request Timeout"),
				})
				continue
			}
			if w.idleHeartbeat > 0 && now.Sub(w.lastActivity) >= w.idleHeartbeat {
				w.lastActivity = now
				out = append(out, outboundDelivery{
					routeSubject: w.replyTo,
					wireSubject:  w.replyTo,
					rawHeaders:   BuildHeaderBlock(nil, "100 Idle Heartbeat"),
				})
			}
			active = append(active, w)
		}
		c.waiters = active
	}
	return out
}

func (c *jsConsumer) drainWaitersLocked(status string) []outboundDelivery {
	if len(c.waiters) == 0 {
		return nil
	}
	out := make([]outboundDelivery, 0, len(c.waiters))
	for _, w := range c.waiters {
		out = append(out, outboundDelivery{
			routeSubject: w.replyTo,
			wireSubject:  w.replyTo,
			rawHeaders:   BuildHeaderBlock(nil, status),
		})
	}
	c.waiters = nil
	return out
}

func (c *jsConsumer) advanceAckFloorLocked(streamSeq, consumerSeq uint64, now time.Time) (oldFloor, newFloor uint64) {
	oldFloor = c.ackFloor.Stream
	if streamSeq > c.ackFloor.Stream {
		c.ackedAboveFloor[streamSeq] = consumerSeq
	}
	var lowestPending uint64
	for seq := range c.pending {
		if lowestPending == 0 || seq < lowestPending {
			lowestPending = seq
		}
	}
	tsCopy := now
	for seq, cseq := range c.ackedAboveFloor {
		if lowestPending == 0 || seq < lowestPending {
			if seq > c.ackFloor.Stream {
				c.ackFloor.Stream = seq
				c.ackFloor.Consumer = cseq
				c.ackFloor.Last = &tsCopy
			}
			delete(c.ackedAboveFloor, seq)
		}
	}
	return oldFloor, c.ackFloor.Stream
}

func (c *jsConsumer) applyRetentionOnAckLocked(s *jsStream, sseq, oldFloor, newFloor uint64) {
	switch s.cfg.Retention {
	case "workqueue":
		s.deleteSeqLocked(sseq)
	case "interest":
		if newFloor <= oldFloor {
			return
		}
		var toDelete []uint64
		idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq > oldFloor })
		for i := idx; i < len(s.msgs) && s.msgs[i].Seq <= newFloor; i++ {
			m := s.msgs[i]
			allAcked := true
			for _, other := range s.consumers {
				if !other.matchesSubject(m.Subject) {
					continue
				}
				if other.ackFloor.Stream < m.Seq {
					allAcked = false
					break
				}
			}
			if allAcked {
				toDelete = append(toDelete, m.Seq)
			}
		}
		for _, seq := range toDelete {
			s.deleteSeqLocked(seq)
		}
	}
}
