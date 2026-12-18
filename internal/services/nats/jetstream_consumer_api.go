package nats

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (js *JetStream) handleConsumerAPI(suffix, replyTo string, payload []byte) {
	switch {
	case strings.HasPrefix(suffix, "CREATE."):
		js.apiConsumerCreate(strings.TrimPrefix(suffix, "CREATE."), false, replyTo, payload)
	case strings.HasPrefix(suffix, "DURABLE.CREATE."):
		js.apiConsumerCreate(strings.TrimPrefix(suffix, "DURABLE.CREATE."), true, replyTo, payload)
	case strings.HasPrefix(suffix, "INFO."):
		js.apiConsumerInfo(strings.TrimPrefix(suffix, "INFO."), replyTo)
	case strings.HasPrefix(suffix, "DELETE."):
		js.apiConsumerDelete(strings.TrimPrefix(suffix, "DELETE."), replyTo)
	case strings.HasPrefix(suffix, "NAMES."):
		js.apiConsumerNames(strings.TrimPrefix(suffix, "NAMES."), replyTo, payload)
	case strings.HasPrefix(suffix, "LIST."):
		js.apiConsumerList(strings.TrimPrefix(suffix, "LIST."), replyTo, payload)
	case strings.HasPrefix(suffix, "MSG.NEXT."):
		js.apiConsumerMsgNext(strings.TrimPrefix(suffix, "MSG.NEXT."), replyTo, payload)
	default:
		js.sendAPIError(replyTo, "", 404, jsErrCodeBadRequest, fmt.Sprintf("unsupported consumer API %q", suffix))
	}
}

func normalizeConsumerConfig(cfg *ConsumerConfig, nameFromSubj, filterFromSubj string, durableEndpoint bool) (string, error) {
	if cfg.DeliverPolicy == "" {
		cfg.DeliverPolicy = "all"
	}
	switch cfg.DeliverPolicy {
	case "all", "last", "new", "by_start_sequence", "by_start_time", "last_per_subject":
	default:
		return "", fmt.Errorf("invalid deliver_policy %q", cfg.DeliverPolicy)
	}
	if cfg.AckPolicy == "" {
		cfg.AckPolicy = "explicit"
	}
	switch cfg.AckPolicy {
	case "explicit", "none", "all":
	default:
		return "", fmt.Errorf("invalid ack_policy %q", cfg.AckPolicy)
	}
	if cfg.ReplayPolicy == "" {
		cfg.ReplayPolicy = "instant"
	}
	if cfg.AckPolicy != "none" && cfg.AckWait <= 0 {
		cfg.AckWait = jsDefaultAckWait
	}
	if cfg.MaxDeliver == 0 {
		cfg.MaxDeliver = -1
	}
	if cfg.AckPolicy != "none" && cfg.MaxAckPending == 0 {
		cfg.MaxAckPending = jsDefaultMaxAckPending
	}
	if cfg.DeliverSubject == "" && cfg.MaxWaiting == 0 {
		cfg.MaxWaiting = jsDefaultMaxWaiting
	}
	if filterFromSubj != "" && cfg.FilterSubject == "" && len(cfg.FilterSubjects) == 0 {
		cfg.FilterSubject = filterFromSubj
	}
	if cfg.FilterSubject != "" {
		if err := ValidateSubscribeSubject(cfg.FilterSubject); err != nil {
			return "", fmt.Errorf("invalid filter_subject %q: %w", cfg.FilterSubject, err)
		}
	}
	for _, fs := range cfg.FilterSubjects {
		if err := ValidateSubscribeSubject(fs); err != nil {
			return "", fmt.Errorf("invalid filter_subjects entry %q: %w", fs, err)
		}
	}

	name := nameFromSubj
	if name == "" {
		if cfg.Name != "" {
			name = cfg.Name
		} else if cfg.Durable != "" {
			name = cfg.Durable
		} else {
			name = generateEphemeralName()
		}
	}
	if durableEndpoint && cfg.Durable == "" {
		cfg.Durable = name
	}
	if !validateJSName(name) {
		return "", fmt.Errorf("invalid consumer name %q", name)
	}
	return name, nil
}

func generateEphemeralName() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("c%d", time.Now().UnixNano())
	}
	return "c" + hex.EncodeToString(b[:])
}

func (js *JetStream) apiConsumerCreate(rest string, durableEndpoint bool, replyTo string, payload []byte) {
	tokens := strings.Split(rest, ".")
	var streamName, consumerFromSubj, filterFromSubj string
	switch len(tokens) {
	case 0:
		js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeBadRequest, "missing stream name")
		return
	case 1:
		streamName = tokens[0]
	case 2:
		streamName = tokens[0]
		consumerFromSubj = tokens[1]
	default:
		streamName = tokens[0]
		consumerFromSubj = tokens[1]
		filterFromSubj = strings.Join(tokens[2:], ".")
	}

	var req CreateConsumerRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeBadRequest, "invalid JSON consumer request")
			return
		}
	}
	name, err := normalizeConsumerConfig(&req.Config, consumerFromSubj, filterFromSubj, durableEndpoint)
	if err != nil {
		js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeConsumerCreate, err.Error())
		return
	}

	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerCreate, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	s.expireOldLocked(now)

	existing, exists := s.consumers[name]
	if exists {
		if req.Action == "create" {
			js.mu.Unlock()
			js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeConsumerAlreadyExists, "consumer already exists")
			return
		}
		existing.cfg = req.Config
		if s.cfg.Storage != "memory" && existing.cfg.Durable != "" {
			js.markDirtyMeta()
		}
		info := existing.infoLocked(s, jsTypeConsumerCreate, js.broker.router)
		deliveries := existing.deliverPushLocked(s, js.broker.router, now)
		js.mu.Unlock()
		js.sendJSON(replyTo, info)
		js.sendDeliveries(deliveries)
		return
	}

	if req.Action == "update" {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeConsumerDoesNotExist, "consumer does not exist")
		return
	}
	if s.cfg.MaxConsumers > 0 && len(s.consumers) >= s.cfg.MaxConsumers {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerCreate, 400, jsErrCodeConsumerCreate, "maximum consumers limit reached")
		return
	}

	c := newJSConsumer(s, name, req.Config, now)
	s.consumers[name] = c
	if s.cfg.Storage != "memory" && c.cfg.Durable != "" {
		js.markDirtyMeta()
	}
	info := c.infoLocked(s, jsTypeConsumerCreate, js.broker.router)
	deliveries := c.deliverPushLocked(s, js.broker.router, now)
	js.mu.Unlock()

	js.sendJSON(replyTo, info)
	js.sendDeliveries(deliveries)
}

func splitStreamConsumer(rest string) (string, string, bool) {
	idx := strings.IndexByte(rest, '.')
	if idx <= 0 || idx >= len(rest)-1 {
		return "", "", false
	}
	return rest[:idx], rest[idx+1:], true
}

func (js *JetStream) apiConsumerInfo(rest, replyTo string) {
	streamName, consName, ok := splitStreamConsumer(rest)
	if !ok {
		js.sendAPIError(replyTo, jsTypeConsumerInfo, 400, jsErrCodeBadRequest, "invalid consumer info subject")
		return
	}
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerInfo, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	s.expireOldLocked(time.Now().UTC())
	c, exists := s.consumers[consName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerInfo, 404, jsErrCodeConsumerNotFound, "consumer not found")
		return
	}
	info := c.infoLocked(s, jsTypeConsumerInfo, js.broker.router)
	js.mu.Unlock()

	js.sendJSON(replyTo, info)
}

func (js *JetStream) apiConsumerDelete(rest, replyTo string) {
	streamName, consName, ok := splitStreamConsumer(rest)
	if !ok {
		js.sendAPIError(replyTo, jsTypeConsumerDelete, 400, jsErrCodeBadRequest, "invalid consumer delete subject")
		return
	}
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerDelete, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	c, exists := s.consumers[consName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerDelete, 404, jsErrCodeConsumerNotFound, "consumer not found")
		return
	}
	notifications := c.drainWaitersLocked("409 Consumer Deleted")
	delete(s.consumers, consName)
	if s.cfg.Storage != "memory" && c.cfg.Durable != "" {
		js.markDirtyMeta()
	}
	js.mu.Unlock()

	js.sendDeliveries(notifications)
	js.sendJSON(replyTo, ConsumerDeleteResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeConsumerDelete},
		Success:       true,
	})
}

func (js *JetStream) apiConsumerNames(streamName, replyTo string, payload []byte) {
	var req StreamListRequest
	if len(trimPayload(payload)) > 0 {
		_ = json.Unmarshal(payload, &req)
	}
	if req.Offset < 0 {
		req.Offset = 0
	}

	js.mu.RLock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.RUnlock()
		js.sendAPIError(replyTo, jsTypeConsumerNames, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	all := make([]string, 0, len(s.consumers))
	for name := range s.consumers {
		all = append(all, name)
	}
	js.mu.RUnlock()

	sort.Strings(all)
	total := len(all)
	var page []string
	if req.Offset < total {
		end := req.Offset + jsListPageLimit
		if end > total {
			end = total
		}
		page = all[req.Offset:end]
	}
	js.sendJSON(replyTo, ConsumerNamesResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeConsumerNames},
		Total:         total,
		Offset:        req.Offset,
		Limit:         jsListPageLimit,
		Consumers:     page,
	})
}

func (js *JetStream) apiConsumerList(streamName, replyTo string, payload []byte) {
	var req StreamListRequest
	if len(trimPayload(payload)) > 0 {
		_ = json.Unmarshal(payload, &req)
	}
	if req.Offset < 0 {
		req.Offset = 0
	}

	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeConsumerList, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	s.expireOldLocked(now)
	names := make([]string, 0, len(s.consumers))
	for name := range s.consumers {
		names = append(names, name)
	}
	sort.Strings(names)
	total := len(names)
	var list []*ConsumerInfo
	if req.Offset < total {
		end := req.Offset + jsListPageLimit
		if end > total {
			end = total
		}
		list = make([]*ConsumerInfo, 0, end-req.Offset)
		for _, name := range names[req.Offset:end] {
			info := s.consumers[name].infoLocked(s, "", js.broker.router)
			list = append(list, &info)
		}
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, ConsumerListResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeConsumerList},
		Total:         total,
		Offset:        req.Offset,
		Limit:         jsListPageLimit,
		Consumers:     list,
	})
}

func parseNextRequest(payload []byte) (NextRequest, error) {
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" {
		return NextRequest{Batch: 1}, nil
	}
	if n, err := strconv.Atoi(trimmed); err == nil {
		if n <= 0 {
			return NextRequest{}, fmt.Errorf("batch must be > 0")
		}
		return NextRequest{Batch: n}, nil
	}
	var req NextRequest
	if err := json.Unmarshal([]byte(trimmed), &req); err != nil {
		return NextRequest{}, err
	}
	if req.Batch <= 0 {
		req.Batch = 1
	}
	return req, nil
}

func (js *JetStream) apiConsumerMsgNext(rest, replyTo string, payload []byte) {
	if replyTo == "" {
		return
	}
	streamName, consName, ok := splitStreamConsumer(rest)
	if !ok {
		js.sendStatusHMSG(replyTo, "400 Bad Request", nil)
		return
	}
	req, err := parseNextRequest(payload)
	if err != nil {
		js.sendStatusHMSG(replyTo, "400 Bad Request", nil)
		return
	}
	js.execPullNext(streamName, consName, replyTo, req)
}

func (js *JetStream) execPullNext(streamName, consName, replyTo string, req NextRequest) {
	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendStatusHMSG(replyTo, "404 Stream Not Found", nil)
		return
	}
	s.expireOldLocked(now)
	c, exists := s.consumers[consName]
	if !exists {
		js.mu.Unlock()
		js.sendStatusHMSG(replyTo, "404 Consumer Not Found", nil)
		return
	}
	if !c.isPull() {
		js.mu.Unlock()
		js.sendStatusHMSG(replyTo, "409 Consumer is push based", nil)
		return
	}

	var out []outboundDelivery
	remaining := req.Batch
	bytesSent := 0
	for remaining > 0 {
		m, delivCount, src := c.nextCandidateLocked(s, now)
		if m == nil {
			break
		}
		msgBytes := len(m.Payload) + len(m.RawHeaders)
		if req.MaxBytes > 0 && bytesSent > 0 && bytesSent+msgBytes > req.MaxBytes {
			c.rewindCandidateLocked(m.Seq, src)
			remaining = 0
			break
		}
		if req.MaxBytes > 0 && bytesSent == 0 && msgBytes > req.MaxBytes {
			c.rewindCandidateLocked(m.Seq, src)
			js.mu.Unlock()
			js.sendStatusHMSG(replyTo, "409 Message Size Exceeds MaxBytes", nil)
			return
		}
		bytesSent += msgBytes
		remaining--
		out = append(out, c.buildDeliveryLocked(s, m, delivCount, src == srcRedeliver, replyTo, now))
	}

	if remaining > 0 {
		if req.NoWait {
			hdrs := map[string]string{hdrPendingMessages: strconv.Itoa(remaining)}
			out = append(out, outboundDelivery{
				routeSubject: replyTo,
				wireSubject:  replyTo,
				rawHeaders:   BuildHeaderBlock(hdrs, "404 No Messages"),
			})
		} else {
			w := &jsPullWaiter{
				replyTo:       replyTo,
				remaining:     remaining,
				maxBytes:      req.MaxBytes,
				bytesSent:     bytesSent,
				idleHeartbeat: req.IdleHeartbeat,
				lastActivity:  now,
			}
			if req.Expires > 0 {
				w.expiresAt = now.Add(req.Expires)
			}
			c.waiters = append(c.waiters, w)
		}
	}
	if len(out) > 0 && s.cfg.Storage != "memory" && c.cfg.Durable != "" {
		js.markDirtyMeta()
	}
	js.mu.Unlock()

	js.sendDeliveries(out)
}

func (js *JetStream) handleAck(subject, replyTo string, payload []byte) {
	tokens := strings.Split(subject, ".")
	var streamName, consName, sseqStr, cseqStr string
	switch {
	case len(tokens) == 9:
		streamName, consName, sseqStr, cseqStr = tokens[2], tokens[3], tokens[5], tokens[6]
	case len(tokens) >= 11:
		streamName, consName, sseqStr, cseqStr = tokens[4], tokens[5], tokens[7], tokens[8]
	default:
		return
	}
	sseq, err1 := strconv.ParseUint(sseqStr, 10, 64)
	_, err2 := strconv.ParseUint(cseqStr, 10, 64)
	if err1 != nil || err2 != nil {
		return
	}

	body := strings.TrimSpace(string(payload))
	now := time.Now().UTC()

	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		return
	}
	c, exists := s.consumers[consName]
	if !exists {
		js.mu.Unlock()
		return
	}

	var deliveries []outboundDelivery
	var sendSyncReply bool
	var nextReq *NextRequest

	switch {
	case body == "" || body == "+ACK" || strings.HasPrefix(body, "+NXT"):
		if strings.HasPrefix(body, "+NXT") && replyTo != "" {
			rest := strings.TrimSpace(strings.TrimPrefix(body, "+NXT"))
			if req, err := parseNextRequest([]byte(rest)); err == nil {
				nextReq = &req
			}
		} else if replyTo != "" {
			sendSyncReply = true
		}
		if c.cfg.AckPolicy == "all" {
			var toAck []uint64
			for seq := range c.pending {
				if seq <= sseq {
					toAck = append(toAck, seq)
				}
			}
			sort.Slice(toAck, func(i, j int) bool { return toAck[i] < toAck[j] })
			for _, seq := range toAck {
				p := c.pending[seq]
				delete(c.pending, seq)
				oldFloor, newFloor := c.advanceAckFloorLocked(seq, p.consumerSeq, now)
				c.applyRetentionOnAckLocked(s, seq, oldFloor, newFloor)
			}
		} else if p, ok := c.pending[sseq]; ok {
			delete(c.pending, sseq)
			oldFloor, newFloor := c.advanceAckFloorLocked(sseq, p.consumerSeq, now)
			c.applyRetentionOnAckLocked(s, sseq, oldFloor, newFloor)
		}
		deliveries = c.onNewMessageLocked(s, js.broker.router, now)
		if s.cfg.Storage != "memory" {
			js.markDirtyStream(streamName)
		}

	case strings.HasPrefix(body, "-NAK"):
		var delay time.Duration
		rest := strings.TrimSpace(strings.TrimPrefix(body, "-NAK"))
		if rest != "" {
			var np nakPayload
			if json.Unmarshal([]byte(rest), &np) == nil {
				delay = np.Delay
			}
		}
		if p, ok := c.pending[sseq]; ok {
			if c.cfg.MaxDeliver > 0 && p.delivered >= c.cfg.MaxDeliver {
				delete(c.pending, sseq)
				oldFloor, newFloor := c.advanceAckFloorLocked(sseq, p.consumerSeq, now)
				c.applyRetentionOnAckLocked(s, sseq, oldFloor, newFloor)
			} else if delay > 0 {
				p.redeliverAt = now.Add(delay)
				p.queued = false
			} else if !p.queued {
				p.queued = true
				c.redeliverQueue = append(c.redeliverQueue, sseq)
				deliveries = c.onNewMessageLocked(s, js.broker.router, now)
			}
		}

	case body == "+WPI":
		if p, ok := c.pending[sseq]; ok {
			p.deadline = now.Add(c.ackWait())
		}

	case strings.HasPrefix(body, "+TERM"):
		if replyTo != "" {
			sendSyncReply = true
		}
		if p, ok := c.pending[sseq]; ok {
			delete(c.pending, sseq)
			oldFloor, newFloor := c.advanceAckFloorLocked(sseq, p.consumerSeq, now)
			c.applyRetentionOnAckLocked(s, sseq, oldFloor, newFloor)
		}
		deliveries = c.onNewMessageLocked(s, js.broker.router, now)
		if s.cfg.Storage != "memory" {
			js.markDirtyStream(streamName)
		}
	}
	js.mu.Unlock()

	if sendSyncReply && replyTo != "" {
		js.broker.deliverWithWireSubject(replyTo, "", replyTo, "", nil, nil)
	}
	js.sendDeliveries(deliveries)
	if nextReq != nil && replyTo != "" {
		js.execPullNext(streamName, consName, replyTo, *nextReq)
	}
}
