package nats

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"
)

func (js *JetStream) handleAPI(subject, replyTo string, _ []byte, payload []byte) {
	js.apiTotal.Add(1)
	suffix := strings.TrimPrefix(subject, "$JS.API.")

	switch {
	case suffix == "INFO":
		js.apiAccountInfo(replyTo)
	case strings.HasPrefix(suffix, "STREAM.CREATE."):
		js.apiStreamCreate(strings.TrimPrefix(suffix, "STREAM.CREATE."), replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.UPDATE."):
		js.apiStreamUpdate(strings.TrimPrefix(suffix, "STREAM.UPDATE."), replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.INFO."):
		js.apiStreamInfo(strings.TrimPrefix(suffix, "STREAM.INFO."), replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.DELETE."):
		js.apiStreamDelete(strings.TrimPrefix(suffix, "STREAM.DELETE."), replyTo)
	case suffix == "STREAM.NAMES":
		js.apiStreamNames(replyTo, payload)
	case suffix == "STREAM.LIST":
		js.apiStreamList(replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.PURGE."):
		js.apiStreamPurge(strings.TrimPrefix(suffix, "STREAM.PURGE."), replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.MSG.GET."):
		js.apiStreamMsgGet(strings.TrimPrefix(suffix, "STREAM.MSG.GET."), replyTo, payload)
	case strings.HasPrefix(suffix, "STREAM.MSG.DELETE."):
		js.apiStreamMsgDelete(strings.TrimPrefix(suffix, "STREAM.MSG.DELETE."), replyTo, payload)
	case strings.HasPrefix(suffix, "DIRECT.GET."):
		js.apiDirectGet(strings.TrimPrefix(suffix, "DIRECT.GET."), replyTo, payload)
	case strings.HasPrefix(suffix, "CONSUMER."):
		js.handleConsumerAPI(strings.TrimPrefix(suffix, "CONSUMER."), replyTo, payload)
	default:
		js.apiErrors.Add(1)
		js.sendJSON(replyTo, jsErrResp("", 404, jsErrCodeBadRequest, fmt.Sprintf("unsupported JetStream API subject %q", subject)))
	}
}

func (js *JetStream) sendAPIError(replyTo, respType string, code int, errCode uint16, desc string) {
	js.apiErrors.Add(1)
	js.sendJSON(replyTo, jsErrResp(respType, code, errCode, desc))
}

func (js *JetStream) apiAccountInfo(replyTo string) {
	js.mu.RLock()
	var memBytes, storeBytes uint64
	consumers := 0
	for _, s := range js.streams {
		if s.cfg.Storage == "memory" {
			memBytes += s.totalBytes
		} else {
			storeBytes += s.totalBytes
		}
		consumers += len(s.consumers)
	}
	streamCount := len(js.streams)
	js.mu.RUnlock()

	resp := JSApiAccountInfoResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeAccountInfo},
		Memory:        memBytes,
		Storage:       storeBytes,
		Accounts:      1,
		Streams:       streamCount,
		Consumers:     consumers,
		API: JSAPIStats{
			Total:  js.apiTotal.Load(),
			Errors: js.apiErrors.Load(),
			Level:  1,
		},
		Limits: JSAccountLimits{
			MaxMemory:            -1,
			MaxStore:             -1,
			MaxStreams:           -1,
			MaxConsumers:         -1,
			MaxAckPending:        -1,
			MemoryMaxStreamBytes: -1,
			StoreMaxStreamBytes:  -1,
		},
	}
	js.sendJSON(replyTo, resp)
}

func normalizeStreamConfig(streamName string, cfg *StreamConfig) error {
	if !validateJSName(streamName) {
		return fmt.Errorf("invalid stream name %q", streamName)
	}
	if cfg.Name == "" {
		cfg.Name = streamName
	}
	if cfg.Name != streamName {
		return fmt.Errorf("stream name %q in config does not match subject %q", cfg.Name, streamName)
	}

	if cfg.Retention == "" {
		cfg.Retention = "limits"
	}
	switch cfg.Retention {
	case "limits", "interest", "workqueue":
	default:
		return fmt.Errorf("invalid retention policy %q", cfg.Retention)
	}

	if cfg.Storage == "" {
		cfg.Storage = "file"
	}
	switch cfg.Storage {
	case "file", "memory":
	default:
		return fmt.Errorf("invalid storage type %q", cfg.Storage)
	}

	if cfg.Discard == "" {
		cfg.Discard = "old"
	}
	switch cfg.Discard {
	case "old", "new":
	default:
		return fmt.Errorf("invalid discard policy %q", cfg.Discard)
	}

	if cfg.MaxConsumers == 0 {
		cfg.MaxConsumers = -1
	}
	if cfg.MaxMsgs == 0 {
		cfg.MaxMsgs = -1
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = -1
	}
	if cfg.MaxMsgsPerSubject == 0 {
		cfg.MaxMsgsPerSubject = -1
	}
	if cfg.MaxMsgSize == 0 {
		cfg.MaxMsgSize = -1
	}
	if cfg.Replicas <= 0 {
		cfg.Replicas = 1
	}
	if cfg.Duplicates == 0 {
		if cfg.MaxAge > 0 && cfg.MaxAge < jsDefaultDuplicateWindow {
			cfg.Duplicates = cfg.MaxAge
		} else {
			cfg.Duplicates = jsDefaultDuplicateWindow
		}
	}

	for _, subj := range cfg.Subjects {
		if err := ValidateSubscribeSubject(subj); err != nil {
			return fmt.Errorf("invalid stream subject %q: %w", subj, err)
		}
	}
	return nil
}

func (js *JetStream) checkSubjectOverlapLocked(excludeStream string, subjects []string) string {
	for _, subj := range subjects {
		for otherName, other := range js.streams {
			if otherName == excludeStream {
				continue
			}
			for _, otherSubj := range other.cfg.Subjects {
				if SubjectsOverlap(subj, otherSubj) {
					return otherName
				}
			}
		}
	}
	return ""
}

func (js *JetStream) apiStreamCreate(streamName, replyTo string, payload []byte) {
	var cfg StreamConfig
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &cfg); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamCreate, 400, jsErrCodeBadRequest, "invalid JSON stream configuration")
			return
		}
	}
	if err := normalizeStreamConfig(streamName, &cfg); err != nil {
		js.sendAPIError(replyTo, jsTypeStreamCreate, 400, jsErrCodeStreamInvalidConfig, err.Error())
		return
	}

	now := time.Now().UTC()
	js.mu.Lock()
	if existing, exists := js.streams[streamName]; exists {
		if reflect.DeepEqual(existing.cfg, cfg) {
			info := StreamInfo{
				JSApiResponse: JSApiResponse{Type: jsTypeStreamCreate},
				Config:        existing.cfg,
				Created:       existing.created,
				State:         existing.stateLocked("", false),
				DidCreate:     false,
			}
			js.mu.Unlock()
			js.sendJSON(replyTo, info)
			return
		}
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamCreate, 400, jsErrCodeStreamConfigConflict, "stream name already in use with a different configuration")
		return
	}

	if conflict := js.checkSubjectOverlapLocked("", cfg.Subjects); conflict != "" {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamCreate, 400, jsErrCodeSubjectOverlap, fmt.Sprintf("subjects overlap with an existing stream %q", conflict))
		return
	}

	s := newJSStream(cfg, now)
	js.streams[streamName] = s
	if cfg.Storage != "memory" {
		js.markDirtyStream(streamName)
	}
	info := StreamInfo{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamCreate},
		Config:        s.cfg,
		Created:       s.created,
		State:         s.stateLocked("", false),
		DidCreate:     true,
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, info)
}

func (js *JetStream) apiStreamUpdate(streamName, replyTo string, payload []byte) {
	var cfg StreamConfig
	if err := json.Unmarshal(payload, &cfg); err != nil {
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeBadRequest, "invalid JSON stream configuration")
		return
	}
	if err := normalizeStreamConfig(streamName, &cfg); err != nil {
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeStreamInvalidConfig, err.Error())
		return
	}

	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	if s.cfg.Storage != cfg.Storage {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeStreamConfigConflict, "stream storage type cannot be changed")
		return
	}
	if s.cfg.Retention != cfg.Retention {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeStreamConfigConflict, "stream retention policy cannot be changed")
		return
	}
	if s.cfg.Sealed && !cfg.Sealed {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeStreamConfigConflict, "sealed stream cannot be unsealed")
		return
	}
	if conflict := js.checkSubjectOverlapLocked(streamName, cfg.Subjects); conflict != "" {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamUpdate, 400, jsErrCodeSubjectOverlap, fmt.Sprintf("subjects overlap with an existing stream %q", conflict))
		return
	}

	s.cfg = cfg
	s.expireOldLocked(now)
	if s.cfg.MaxMsgsPerSubject > 0 {
		for subj := range s.bySubject {
			for int64(len(s.bySubject[subj])) > s.cfg.MaxMsgsPerSubject {
				s.deleteSeqLocked(s.bySubject[subj][0])
			}
		}
	}
	if s.cfg.Discard != "new" {
		if s.cfg.MaxMsgs > 0 {
			for int64(len(s.msgs)) > s.cfg.MaxMsgs {
				s.deleteSeqLocked(s.msgs[0].Seq)
			}
		}
		if s.cfg.MaxBytes > 0 {
			for len(s.msgs) > 0 && int64(s.totalBytes) > s.cfg.MaxBytes {
				s.deleteSeqLocked(s.msgs[0].Seq)
			}
		}
	}
	if s.cfg.Storage != "memory" {
		js.markDirtyStream(streamName)
	}
	info := StreamInfo{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamUpdate},
		Config:        s.cfg,
		Created:       s.created,
		State:         s.stateLocked("", false),
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, info)
}

func (js *JetStream) apiStreamInfo(streamName, replyTo string, payload []byte) {
	var req StreamInfoRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamInfo, 400, jsErrCodeBadRequest, "invalid JSON stream info request")
			return
		}
	}

	now := time.Now().UTC()
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamInfo, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	s.expireOldLocked(now)
	info := StreamInfo{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamInfo},
		Config:        s.cfg,
		Created:       s.created,
		State:         s.stateLocked(req.SubjectsFilter, req.DeletedDetails),
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, info)
}

func (js *JetStream) apiStreamDelete(streamName, replyTo string) {
	js.mu.Lock()
	s, exists := js.streams[streamName]
	if !exists {
		js.mu.Unlock()
		js.sendAPIError(replyTo, jsTypeStreamDelete, 404, jsErrCodeStreamNotFound, "stream not found")
		return
	}
	var notifications []outboundDelivery
	for _, c := range s.consumers {
		notifications = append(notifications, c.drainWaitersLocked("409 Consumer Deleted")...)
	}
	delete(js.streams, streamName)
	if s.cfg.Storage != "memory" {
		js.markDirtyStream(streamName)
	}
	js.mu.Unlock()

	js.sendDeliveries(notifications)
	js.sendJSON(replyTo, StreamDeleteResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamDelete},
		Success:       true,
	})
}

func (js *JetStream) matchedStreamNamesLocked(subjectFilter string) []string {
	names := make([]string, 0, len(js.streams))
	for name, s := range js.streams {
		if subjectFilter != "" {
			matched := false
			for _, pat := range s.cfg.Subjects {
				if SubjectsOverlap(pat, subjectFilter) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (js *JetStream) apiStreamNames(replyTo string, payload []byte) {
	var req StreamListRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamNames, 400, jsErrCodeBadRequest, "invalid JSON request")
			return
		}
	}
	if req.Offset < 0 {
		req.Offset = 0
	}

	js.mu.RLock()
	all := js.matchedStreamNamesLocked(req.Subject)
	js.mu.RUnlock()

	total := len(all)
	var page []string
	if req.Offset < total {
		end := req.Offset + jsListPageLimit
		if end > total {
			end = total
		}
		page = all[req.Offset:end]
	}
	js.sendJSON(replyTo, StreamNamesResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamNames},
		Total:         total,
		Offset:        req.Offset,
		Limit:         jsListPageLimit,
		Streams:       page,
	})
}

func (js *JetStream) apiStreamList(replyTo string, payload []byte) {
	var req StreamListRequest
	if len(trimPayload(payload)) > 0 {
		if err := json.Unmarshal(payload, &req); err != nil {
			js.sendAPIError(replyTo, jsTypeStreamList, 400, jsErrCodeBadRequest, "invalid JSON request")
			return
		}
	}
	if req.Offset < 0 {
		req.Offset = 0
	}

	now := time.Now().UTC()
	js.mu.Lock()
	all := js.matchedStreamNamesLocked(req.Subject)
	total := len(all)
	var list []*StreamInfo
	if req.Offset < total {
		end := req.Offset + jsListPageLimit
		if end > total {
			end = total
		}
		list = make([]*StreamInfo, 0, end-req.Offset)
		for _, name := range all[req.Offset:end] {
			s := js.streams[name]
			s.expireOldLocked(now)
			list = append(list, &StreamInfo{
				Config:  s.cfg,
				Created: s.created,
				State:   s.stateLocked("", false),
			})
		}
	}
	js.mu.Unlock()

	js.sendJSON(replyTo, StreamListResponse{
		JSApiResponse: JSApiResponse{Type: jsTypeStreamList},
		Total:         total,
		Offset:        req.Offset,
		Limit:         jsListPageLimit,
		Streams:       list,
	})
}
