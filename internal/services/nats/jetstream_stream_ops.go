package nats

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (js *JetStream) apiStreamPurge(streamName, replyTo string, payload []byte) {
	var req StreamPurgeRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamPurge, 400, jsErrCodeBadRequest, "invalid JSON purge request")
			return
		}
	}
	filter := req.Filter
	if filter == "" {
		filter = req.Subject
	}

	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamPurge, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	if s.cfg.DenyPurge || s.cfg.Sealed {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamPurge, 400, jsErrCodeOperationNotAllowed, "stream purge not allowed")
		return
	}

	var purged uint64
	if filter == "" && req.Seq == 0 && req.Keep == 0 {
		purged = s.purgeAllLocked()
	} else {
		var matched []uint64
		for _, m := range s.msgs {
			if filter != "" && !MatchSubject(filter, m.Subject) {
				continue
			}
			matched = append(matched, m.Seq)
		}
		var toDelete []uint64
		switch {
		case req.Seq > 0:
			for _, seq := range matched {
				if seq < req.Seq {
					toDelete = append(toDelete, seq)
				}
			}
		case req.Keep > 0:
			if uint64(len(matched)) > req.Keep {
				toDelete = matched[:uint64(len(matched))-req.Keep]
			}
		default:
			toDelete = matched
		}
		for _, seq := range toDelete {
			if s.deleteSeqLocked(seq) {
				purged++
			}
		}
	}

	if purged > 0 && s.cfg.Storage != "memory" {
		js.markDirtyStream(streamName)
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, StreamPurgeResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamPurge},
		Success:       true,
		Purged:        purged,
	})
}

func (js *JetStream) apiStreamMsgGet(streamName, replyTo string, payload []byte) {
	var req StreamMsgGetRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamMsgGet, 400, jsErrCodeBadRequest, "invalid JSON message get request")
			return
		}
	}

	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamMsgGet, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	s.expireOldLocked(now)

	var msg *jsMessage
	switch {
	case req.LastBySubj != "":
		msg = s.getLastBySubjLocked(req.LastBySubj)
	case req.NextBySubj != "":
		msg = s.getNextBySubjLocked(req.NextBySubj, req.Seq)
	case req.Seq > 0:
		msg = s.getBySeqLocked(req.Seq)
	default:
		msg = s.getNextBySubjLocked("", 1)
	}

	if msg == nil {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamMsgGet, 404, jsErrCodeNoMessageFound, "no message found")
		return
	}

	stored := &StoredMsg{
		Subject: msg.Subject,
		Seq:     msg.Seq,
		Header:  append([]byte(nil), msg.RawHeaders...),
		Data:    append([]byte(nil), msg.Payload...),
		Time:    msg.Timestamp,
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, StreamMsgGetResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamMsgGet},
		Message:       stored,
	})
}

func (js *JetStream) apiStreamMsgDelete(streamName, replyTo string, payload []byte) {
	var req StreamMsgDeleteRequest
	if err := json.Unmarshal(payload, &req); err != nil || req.Seq == 0 {
		js.sendAPIError(replyTo, jsTypeStreamMsgDelete, 400, jsErrCodeBadRequest, "invalid JSON message delete request")
		return
	}

	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamMsgDelete, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	if s.cfg.DenyDelete || s.cfg.Sealed {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamMsgDelete, 400, jsErrCodeOperationNotAllowed, "message deletion not allowed on stream")
		return
	}
	if !s.deleteSeqLocked(req.Seq) {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamMsgDelete, 404, jsErrCodeNoMessageFound, fmt.Sprintf("sequence %d not found", req.Seq))
		return
	}
	if s.cfg.Storage != "memory" {
		js.markDirtyStream(streamName)
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, StreamMsgDeleteResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamMsgDelete},
		Success:       true,
	})
}

func (js *JetStream) apiDirectGet(rest, replyTo string, payload []byte) {
	if replyTo == "" {
		return
	}
	now := time.Now().UTC()

	js.mu.Lock()
	var streamName, subjArg string
	if idx := strings.IndexByte(rest, '.'); idx < 0 {
		streamName = rest
	} else {
		first := rest[:idx]
		tail := rest[idx+1:]
		// Support both $JS.API.DIRECT.GET.LAST.<stream>.<subject> and $JS.API.DIRECT.GET.<stream>.<subject>
		if first == "LAST" {
			if _, isStream := js.streams["LAST"]; !isStream {
				if idx2 := strings.IndexByte(tail, '.'); idx2 > 0 {
					streamName = tail[:idx2]
					subjArg = tail[idx2+1:]
				}
			}
		}
		if streamName == "" {
			streamName = first
			subjArg = tail
		}
	}

	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.apiErrors.Add(1)
		js.sendStatusHMSG(replyTo, "404 Stream Not Found", nil)
		return
	}
	if !s.cfg.AllowDirect {
		js.mu.Unlock()
		js.apiErrors.Add(1)
		js.sendStatusHMSG(replyTo, "405 Direct Get Not Allowed", nil)
		return
	}
	s.expireOldLocked(now)

	var req StreamMsgGetRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.mu.Unlock()
			js.apiErrors.Add(1)
			js.sendStatusHMSG(replyTo, "400 Bad Request", nil)
			return
		}
	}
	if subjArg != "" && req.LastBySubj == "" && req.NextBySubj == "" && req.Seq == 0 {
		req.LastBySubj = subjArg
	}

	var matched []*jsMessage
	switch {
	case len(req.MultiLast) > 0:
		seen := make(map[uint64]struct{})
		for _, pat := range req.MultiLast {
			for subj, seqs := range s.bySubject {
				if len(seqs) == 0 || !MatchSubject(pat, subj) {
					continue
				}
				seq := seqs[len(seqs)-1]
				if _, dup := seen[seq]; !dup {
					seen[seq] = struct{}{}
					if m := s.bySeq[seq]; m != nil {
						matched = append(matched, m)
					}
				}
			}
		}
		sort.Slice(matched, func(i, j int) bool { return matched[i].Seq < matched[j].Seq })
	case req.Batch > 1:
		startSeq := req.Seq
		if startSeq < s.firstSeq {
			startSeq = s.firstSeq
		}
		idx := sort.Search(len(s.msgs), func(i int) bool { return s.msgs[i].Seq >= startSeq })
		for i := idx; i < len(s.msgs) && len(matched) < req.Batch; i++ {
			if req.NextBySubj == "" || MatchSubject(req.NextBySubj, s.msgs[i].Subject) {
				matched = append(matched, s.msgs[i])
			}
		}
	case req.LastBySubj != "":
		if m := s.getLastBySubjLocked(req.LastBySubj); m != nil {
			matched = []*jsMessage{m}
		}
	case req.NextBySubj != "":
		if m := s.getNextBySubjLocked(req.NextBySubj, req.Seq); m != nil {
			matched = []*jsMessage{m}
		}
	case req.Seq > 0:
		if m := s.getBySeqLocked(req.Seq); m != nil {
			matched = []*jsMessage{m}
		}
	default:
		if m := s.getNextBySubjLocked("", 1); m != nil {
			matched = []*jsMessage{m}
		}
	}

	if len(matched) == 0 {
		js.mu.Unlock()
		js.sendStatusHMSG(replyTo, "404 Message Not Found", nil)
		return
	}

	deliveries := make([]outboundDelivery, 0, len(matched))
	for i, m := range matched {
		hdrs := cloneHeaderMap(m.RawHeaders)
		hdrs[hdrStream] = s.cfg.Name
		hdrs[hdrSequence] = strconv.FormatUint(m.Seq, 10)
		hdrs[hdrTimeStamp] = m.Timestamp.UTC().Format(time.RFC3339Nano)
		hdrs[hdrSubject] = m.Subject
		if req.Batch > 1 || len(req.MultiLast) > 0 {
			hdrs[hdrPendingMessages] = strconv.Itoa(len(matched) - i - 1)
		}
		deliveries = append(deliveries, outboundDelivery{
			routeSubject: replyTo,
			wireSubject:  replyTo,
			rawHeaders:   BuildHeaderBlock(hdrs, ""),
			payload:      append([]byte(nil), m.Payload...),
		})
	}
	js.mu.Unlock()

	js.sendDeliveries(deliveries)
}
