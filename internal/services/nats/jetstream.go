package nats

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// JetStream implements an embedded pure-Go NATS JetStream subset (streams, consumers, KV).
type JetStream struct {
	broker  *Broker
	enabled bool
	dataDir string

	mu      sync.RWMutex
	streams map[string]*jsStream

	apiTotal  atomic.Uint64
	apiErrors atomic.Uint64

	persistMu    sync.Mutex
	dirtyMeta    atomic.Bool
	dirtyMu      sync.Mutex
	dirtyStreams map[string]struct{}
	notifyCh     chan struct{}
	storageBytes atomic.Int64
}

func newJetStream(broker *Broker, enabled bool, dataDir string) (*JetStream, error) {
	js := &JetStream{
		broker:       broker,
		enabled:      enabled,
		dataDir:      dataDir,
		streams:      make(map[string]*jsStream),
		dirtyStreams: make(map[string]struct{}),
		notifyCh:     make(chan struct{}, 1),
	}
	if enabled && dataDir != "" {
		if err := js.Load(); err != nil {
			return nil, fmt.Errorf("load jetstream state: %w", err)
		}
	}
	return js, nil
}

func (js *JetStream) Enabled() bool {
	return js != nil && js.enabled
}

func (js *JetStream) StorageBytes() int64 {
	if js == nil {
		return 0
	}
	return js.storageBytes.Load()
}

func (js *JetStream) startBackground(stopCh <-chan struct{}, wg *sync.WaitGroup) {
	if !js.Enabled() {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		var flushTimer *time.Timer
		var flushC <-chan time.Time
		defer func() {
			if flushTimer != nil {
				flushTimer.Stop()
			}
		}()

		for {
			select {
			case <-tick.C:
				deliveries := js.tick(time.Now().UTC())
				js.sendDeliveries(deliveries)
			case <-js.notifyCh:
				if flushTimer == nil {
					flushTimer = time.NewTimer(100 * time.Millisecond)
					flushC = flushTimer.C
				}
			case <-flushC:
				flushTimer = nil
				flushC = nil
				if err := js.Flush(false); err != nil {
					// Retry shortly if a transient write error occurred.
					flushTimer = time.NewTimer(time.Second)
					flushC = flushTimer.C
				}
			case <-stopCh:
				_ = js.Flush(true)
				return
			}
		}
	}()
}

func (js *JetStream) tick(now time.Time) []outboundDelivery {
	js.mu.Lock()
	defer js.mu.Unlock()

	var out []outboundDelivery
	for _, s := range js.streams {
		if s.expireOldLocked(now) {
			js.markDirtyStream(s.cfg.Name)
		}
		for _, c := range s.consumers {
			prevFloor := c.ackFloor.Stream
			prevDelivered := c.delivered.Stream
			prevNext := c.nextSeq
			d := c.tickLocked(s, js.broker.router, now)
			out = append(out, d...)
			if len(d) > 0 || c.ackFloor.Stream != prevFloor || c.delivered.Stream != prevDelivered || c.nextSeq != prevNext {
				js.markDirtyMeta()
			}
		}
	}
	return out
}

// OnSubscribe triggers push consumers bound to a matching subject (and queue group) when a client subscribes.
func (js *JetStream) OnSubscribe(subPattern, queueGroup string) {
	if !js.Enabled() {
		return
	}
	js.mu.Lock()
	var out []outboundDelivery
	now := time.Now().UTC()
	for _, s := range js.streams {
		for _, c := range s.consumers {
			if c.cfg.DeliverSubject == "" || !MatchSubject(subPattern, c.cfg.DeliverSubject) {
				continue
			}
			if c.cfg.DeliverGroup != "" && c.cfg.DeliverGroup != queueGroup {
				continue
			}
			d := c.deliverPushLocked(s, js.broker.router, now)
			if len(d) > 0 {
				js.markDirtyMeta()
				out = append(out, d...)
			}
		}
	}
	js.mu.Unlock()
	js.sendDeliveries(out)
}

// HandlePublish intercepts $JS.API.*, $JS.ACK.*, and publishes matching any stream's subjects.
// Returns handled=true when JetStream processed the message (suppressing 503 No Responders)
// and continueCore=true when normal Core NATS fan-out should still run.
func (js *JetStream) HandlePublish(subject, replyTo string, rawHeaders, payload []byte) (handled bool, continueCore bool) {
	if !js.Enabled() {
		return false, true
	}
	if strings.HasPrefix(subject, "$JS.API.") {
		js.handleAPI(subject, replyTo, rawHeaders, payload)
		return true, false
	}
	if strings.HasPrefix(subject, "$JS.ACK.") {
		js.handleAck(subject, replyTo, payload)
		return true, false
	}
	if js.handleStreamPublish(subject, replyTo, rawHeaders, payload) {
		return true, true
	}
	return false, true
}

func (js *JetStream) handleStreamPublish(subject, replyTo string, rawHeaders, payload []byte) bool {
	now := time.Now().UTC()

	js.mu.Lock()
	stream := js.findMatchingStreamLocked(subject)
	if stream == nil {
		js.mu.Unlock()
		return false
	}

	ack, deliveries := js.ingestLocked(stream, subject, rawHeaders, payload, now)
	storageMode := stream.cfg.Storage
	noAck := stream.cfg.NoAck
	js.mu.Unlock()

	// Ensure file-backed JetStream publishes are durably flushed before returning PubAck.
	if replyTo != "" && !noAck && ack.Error == nil && storageMode != "memory" && js.dataDir != "" {
		if err := js.Flush(false); err != nil {
			ack = pubAckErr(500, jsErrCodeBadRequest, "failed to persist stream message: "+err.Error())
		}
	}

	if replyTo != "" && !noAck {
		js.sendJSON(replyTo, ack)
	}
	js.sendDeliveries(deliveries)
	return true
}

func (js *JetStream) findMatchingStreamLocked(subject string) *jsStream {
	for _, s := range js.streams {
		for _, pat := range s.cfg.Subjects {
			if MatchSubject(pat, subject) {
				return s
			}
		}
	}
	return nil
}

func (js *JetStream) ingestLocked(s *jsStream, subject string, rawHeaders, payload []byte, now time.Time) (PubAck, []outboundDelivery) {
	if s.cfg.Sealed {
		return pubAckErr(400, jsErrCodeOperationNotAllowed, "stream is sealed"), nil
	}
	if s.cfg.MaxMsgSize > 0 && len(payload) > int(s.cfg.MaxMsgSize) {
		return pubAckErr(400, jsErrCodeMaxMsgSize, "message size exceeds stream max_msg_size"), nil
	}

	s.expireOldLocked(now)
	_, hdrs, _ := ParseHeaderBlock(rawHeaders)

	// 1. Expected stream check
	if expStream := getHeaderCI(hdrs, hdrExpectedStream); expStream != "" && expStream != s.cfg.Name {
		return pubAckErr(400, jsErrCodeStreamNotMatch, fmt.Sprintf("expected stream %q, got %q", expStream, s.cfg.Name)), nil
	}

	// 2. Expected last msg ID check
	if expMsgID := getHeaderCI(hdrs, hdrExpectedLastMsgID); expMsgID != "" && s.lastMsgID != expMsgID {
		return pubAckErr(400, jsErrCodeWrongLastMsgID, fmt.Sprintf("wrong last msg ID: %s", s.lastMsgID)), nil
	}

	// 3. Expected last sequence check
	if expSeqStr := getHeaderCI(hdrs, hdrExpectedLastSeq); expSeqStr != "" {
		expSeq, err := strconv.ParseUint(strings.TrimSpace(expSeqStr), 10, 64)
		if err != nil {
			return pubAckErr(400, jsErrCodeBadRequest, "invalid Nats-Expected-Last-Sequence header"), nil
		}
		if s.lastSeq != expSeq {
			return pubAckErr(400, jsErrCodeWrongLastSeq, fmt.Sprintf("wrong last sequence: %d", s.lastSeq)), nil
		}
	}

	// 4. Expected last subject sequence check (CAS for KV Create/Update)
	if expSubjSeqStr := getHeaderCI(hdrs, hdrExpectedSubjSeq); expSubjSeqStr != "" {
		expSeq, err := strconv.ParseUint(strings.TrimSpace(expSubjSeqStr), 10, 64)
		if err != nil {
			return pubAckErr(400, jsErrCodeBadRequest, "invalid Nats-Expected-Last-Subject-Sequence header"), nil
		}
		curSubjSeq := s.lastSubjectSeqLocked(subject)
		if curSubjSeq != expSeq {
			return pubAckErr(400, jsErrCodeWrongLastSeq, fmt.Sprintf("wrong last sequence: %d", curSubjSeq)), nil
		}
	}

	// 5. Deduplication via Nats-Msg-Id within duplicate_window
	msgID := getHeaderCI(hdrs, hdrMsgID)
	s.pruneDedupLocked(now)
	if msgID != "" {
		if dup, exists := s.dedup[msgID]; exists {
			return PubAck{Stream: s.cfg.Name, Seq: dup.Seq, Duplicate: true}, nil
		}
	}

	// 6. Per-message TTL header
	var expiresAt time.Time
	if ttlVal := getHeaderCI(hdrs, hdrMsgTTL); ttlVal != "" && s.cfg.AllowMsgTTL {
		if d, err := time.ParseDuration(strings.TrimSpace(ttlVal)); err == nil && d > 0 {
			expiresAt = now.Add(d)
		}
	}

	// 7. Rollup header validation (apply only after discard checks pass)
	rollup := strings.ToLower(strings.TrimSpace(getHeaderCI(hdrs, hdrRollup)))
	if rollup != "" {
		if !s.cfg.AllowRollup {
			return pubAckErr(400, jsErrCodeRollupNotAllowed, "rollup not permitted on stream"), nil
		}
		if rollup != "sub" && rollup != "all" {
			return pubAckErr(400, jsErrCodeBadRequest, fmt.Sprintf("invalid Nats-Rollup header %q", rollup)), nil
		}
	}

	msg := &jsMessage{
		Subject:    subject,
		RawHeaders: append([]byte(nil), rawHeaders...),
		Payload:    append([]byte(nil), payload...),
		Timestamp:  now,
		ExpiresAt:  expiresAt,
	}

	// 8. Check DiscardNew limits BEFORE mutating stream
	if s.cfg.Discard == "new" {
		if s.cfg.MaxMsgs > 0 && int64(len(s.msgs)) >= s.cfg.MaxMsgs && rollup != "all" {
			return pubAckErr(400, jsErrCodeDiscardNew, "maximum messages exceeded"), nil
		}
		if s.cfg.MaxBytes > 0 && int64(s.totalBytes+msg.sizeBytes()) > s.cfg.MaxBytes && rollup != "all" {
			return pubAckErr(400, jsErrCodeDiscardNew, "maximum bytes exceeded"), nil
		}
		if s.cfg.DiscardNewPerSubject && s.cfg.MaxMsgsPerSubject > 0 && rollup == "" {
			if int64(len(s.bySubject[subject])) >= s.cfg.MaxMsgsPerSubject {
				return pubAckErr(400, jsErrCodeDiscardNew, "maximum messages per subject exceeded"), nil
			}
		}
	}

	// 9. Apply Rollup before appending new message
	if rollup == "sub" {
		s.purgeSubjectLocked(subject)
	} else if rollup == "all" {
		s.purgeAllLocked()
	}

	// 10. Assign sequence and append
	s.lastSeq++
	msg.Seq = s.lastSeq
	if s.firstSeq == 0 || len(s.msgs) == 0 {
		s.firstSeq = msg.Seq
	}
	s.msgs = append(s.msgs, msg)
	s.bySeq[msg.Seq] = msg
	s.bySubject[subject] = append(s.bySubject[subject], msg.Seq)
	s.totalBytes += msg.sizeBytes()
	s.lastMsgID = msgID
	if msgID != "" {
		s.dedup[msgID] = jsDedupEntry{Seq: msg.Seq, Ts: now}
	}

	// 11. Enforce rolling limits (per-subject, max_msgs, max_bytes)
	s.enforceLimitsLocked(subject)

	// 12. Interest retention: drop immediately if no consumer matches subject
	var deliveries []outboundDelivery
	if s.cfg.Retention == "interest" && !s.hasConsumerInterestLocked(subject) {
		s.deleteSeqLocked(msg.Seq)
	} else {
		for _, c := range s.consumers {
			if c.matchesSubject(subject) {
				deliveries = append(deliveries, c.onNewMessageLocked(s, js.broker.router, now)...)
			}
		}
	}

	if s.cfg.Storage != "memory" {
		js.markDirtyStream(s.cfg.Name)
	}
	return PubAck{Stream: s.cfg.Name, Seq: msg.Seq}, deliveries
}

func pubAckErr(code int, errCode uint16, desc string) PubAck {
	return PubAck{
		Type: jsTypePubAck,
		Error: &JSApiError{
			Code:        code,
			ErrCode:     errCode,
			Description: desc,
		},
	}
}

func (js *JetStream) sendJSON(replyTo string, v any) {
	if replyTo == "" {
		return
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	js.broker.deliverWithWireSubject(replyTo, "", replyTo, "", nil, raw)
}

func (js *JetStream) sendDeliveries(deliveries []outboundDelivery) {
	for _, d := range deliveries {
		js.broker.deliverWithWireSubject(d.routeSubject, d.deliverGroup, d.wireSubject, d.replyTo, d.rawHeaders, d.payload)
	}
}

func (js *JetStream) sendStatusHMSG(replyTo, status string, extra map[string]string) {
	if replyTo == "" {
		return
	}
	rawHdr := BuildHeaderBlock(extra, status)
	js.broker.deliverWithWireSubject(replyTo, "", replyTo, "", rawHdr, nil)
}

// SubjectsOverlap reports whether two NATS subject patterns (with '*' / '>') can match a common subject.
func SubjectsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	var bufA, bufB [16]string
	tokA := splitSubjectTokens(a, bufA[:])
	tokB := splitSubjectTokens(b, bufB[:])
	minLen := len(tokA)
	if len(tokB) < minLen {
		minLen = len(tokB)
	}
	for i := 0; i < minLen; i++ {
		ta, tb := tokA[i], tokB[i]
		if ta == ">" || tb == ">" {
			return true
		}
		if ta == "*" || tb == "*" || ta == tb {
			continue
		}
		return false
	}
	return len(tokA) == len(tokB)
}

func validateJSName(name string) bool {
	if name == "" || len(name) > 256 {
		return false
	}
	for i := 0; i < len(name); i++ {
		switch name[i] {
		case ' ', '\t', '\r', '\n', '.', '*', '>', '/', '\\':
			return false
		}
	}
	return true
}

func getHeaderCI(hdrs map[string]string, key string) string {
	if len(hdrs) == 0 {
		return ""
	}
	if v, ok := hdrs[key]; ok {
		return v
	}
	for k, v := range hdrs {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

func cloneHeaderMap(rawHeaders []byte) map[string]string {
	_, hdrs, _ := ParseHeaderBlock(rawHeaders)
	if hdrs == nil {
		return make(map[string]string)
	}
	out := make(map[string]string, len(hdrs))
	for k, v := range hdrs {
		out[k] = v
	}
	return out
}

func trimPayload(b []byte) []byte {
	return bytes.TrimSpace(b)
}
