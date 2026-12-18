package kafka

import (
	"errors"
	"fmt"
	"time"
)

// --- 0: Produce (v0-v9) ---

func (s *Service) handleProduce(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if rc.apiVersion >= 3 {
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // transactional_id
			return nil, false, err
		}
	}
	acks, err := r.readInt16()
	if err != nil {
		return nil, false, err
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, false, err
	}

	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}

	type partResp struct {
		index          int32
		errorCode      int16
		baseOffset     int64
		logStartOffset int64
		errMsg         *string
	}
	type topicResp struct {
		name       string
		partitions []partResp
	}

	resps := make([]topicResp, 0, safeCap(topicCount, r.remaining()))
	for i := 0; i < topicCount; i++ {
		topicName, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		partCount, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		tr := topicResp{
			name:       topicName,
			partitions: make([]partResp, 0, safeCap(partCount, r.remaining())),
		}
		for j := 0; j < partCount; j++ {
			partIdx, err := r.readInt32()
			if err != nil {
				return nil, false, err
			}
			rawRecords, err := r.readFlexBytes(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}

			if partIdx < 0 {
				msg := fmt.Sprintf("invalid partition %d", partIdx)
				tr.partitions = append(tr.partitions, partResp{
					index:     partIdx,
					errorCode: ErrUnknownTopicOrPartition,
					errMsg:    &msg,
				})
				continue
			}

			recs, code, decErr := decodeRecords(rawRecords)
			if decErr != nil {
				if code == ErrUnsupportedCompression {
					codec := -1
					var uce unsupportedCompressionError
					if errors.As(decErr, &uce) {
						codec = int(uce.codec)
					}
					s.logger.WarnLimited("compression.unsupported", decErr.Error(), map[string]any{
						"codec": codec,
						"topic": topicName,
					})
				}
				msg := decErr.Error()
				tr.partitions = append(tr.partitions, partResp{
					index:     partIdx,
					errorCode: code,
					errMsg:    &msg,
				})
				continue
			}

			_, baseOffset, appCode, appErr := s.logs.Append(topicName, partIdx, recs)
			if appCode != ErrNone {
				var msg *string
				if appErr != nil {
					m := appErr.Error()
					msg = &m
				}
				tr.partitions = append(tr.partitions, partResp{
					index:     partIdx,
					errorCode: appCode,
					errMsg:    msg,
				})
				continue
			}

			var logStart int64
			if t, ok := s.logs.GetTopic(topicName); ok && partIdx >= 0 && partIdx < t.NumPartitions {
				logStart, _, _, _ = t.Partitions[partIdx].Watermarks()
			}
			tr.partitions = append(tr.partitions, partResp{
				index:          partIdx,
				errorCode:      ErrNone,
				baseOffset:     baseOffset,
				logStartOffset: logStart,
			})
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		resps = append(resps, tr)
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	if acks == 0 {
		return nil, false, nil
	}

	w := beginResponse(rc, 256)
	w.writeArrayLen(rc.flex, len(resps))
	for _, tr := range resps {
		w.writeFlexString(rc.flex, tr.name)
		w.writeArrayLen(rc.flex, len(tr.partitions))
		for _, pr := range tr.partitions {
			w.writeInt32(pr.index)
			w.writeInt16(pr.errorCode)
			w.writeInt64(pr.baseOffset)
			if rc.apiVersion >= 2 {
				w.writeInt64(-1) // log_append_time_ms
			}
			if rc.apiVersion >= 5 {
				w.writeInt64(pr.logStartOffset)
			}
			if rc.apiVersion >= 8 {
				w.writeArrayLen(rc.flex, 0) // record_errors
				w.writeFlexNullableString(rc.flex, pr.errMsg)
			}
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 1: Fetch (v0-v11) ---

func (s *Service) handleFetch(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, err := r.readInt32(); err != nil { // replica_id
		return nil, false, err
	}
	maxWaitMs, err := r.readInt32()
	if err != nil {
		return nil, false, err
	}
	minBytes, err := r.readInt32()
	if err != nil {
		return nil, false, err
	}
	maxBytes := int32(1024 * 1024)
	if rc.apiVersion >= 3 {
		maxBytes, err = r.readInt32()
		if err != nil {
			return nil, false, err
		}
	}
	if rc.apiVersion >= 4 {
		if _, err := r.readInt8(); err != nil { // isolation_level
			return nil, false, err
		}
	}
	if rc.apiVersion >= 7 {
		if _, err := r.readInt32(); err != nil { // session_id
			return nil, false, err
		}
		if _, err := r.readInt32(); err != nil { // session_epoch
			return nil, false, err
		}
	}

	type fetchPartReq struct {
		partition   int32
		fetchOffset int64
		maxBytes    int32
	}
	type fetchTopicReq struct {
		topic      string
		partitions []fetchPartReq
	}

	topicCount, err := r.readArrayLen(false)
	if err != nil {
		return nil, false, err
	}
	reqs := make([]fetchTopicReq, 0, safeCap(topicCount, r.remaining()))
	for i := 0; i < topicCount; i++ {
		topicName, err := r.readString()
		if err != nil {
			return nil, false, err
		}
		partCount, err := r.readArrayLen(false)
		if err != nil {
			return nil, false, err
		}
		tr := fetchTopicReq{
			topic:      topicName,
			partitions: make([]fetchPartReq, 0, safeCap(partCount, r.remaining())),
		}
		for j := 0; j < partCount; j++ {
			partIdx, err := r.readInt32()
			if err != nil {
				return nil, false, err
			}
			if rc.apiVersion >= 9 {
				if _, err := r.readInt32(); err != nil { // current_leader_epoch
					return nil, false, err
				}
			}
			fetchOffset, err := r.readInt64()
			if err != nil {
				return nil, false, err
			}
			if rc.apiVersion >= 5 {
				if _, err := r.readInt64(); err != nil { // log_start_offset
					return nil, false, err
				}
			}
			partMaxBytes, err := r.readInt32()
			if err != nil {
				return nil, false, err
			}
			tr.partitions = append(tr.partitions, fetchPartReq{
				partition:   partIdx,
				fetchOffset: fetchOffset,
				maxBytes:    partMaxBytes,
			})
		}
		reqs = append(reqs, tr)
	}

	if rc.apiVersion >= 7 {
		forgotCount, err := r.readArrayLen(false)
		if err != nil {
			return nil, false, err
		}
		for i := 0; i < forgotCount; i++ {
			if _, err := r.readString(); err != nil {
				return nil, false, err
			}
			pCount, err := r.readArrayLen(false)
			if err != nil {
				return nil, false, err
			}
			for j := 0; j < pCount; j++ {
				if _, err := r.readInt32(); err != nil {
					return nil, false, err
				}
			}
		}
	}
	if rc.apiVersion >= 11 {
		if _, err := r.readString(); err != nil { // rack_id
			return nil, false, err
		}
	}

	type fetchPartResp struct {
		partition      int32
		errorCode      int16
		highWatermark  int64
		logStartOffset int64
		encodedRecords []byte
	}
	type fetchTopicResp struct {
		topic      string
		partitions []fetchPartResp
	}

	readPass := func() ([]fetchTopicResp, int, []<-chan struct{}, bool) {
		resps := make([]fetchTopicResp, len(reqs))
		totalBytes := 0
		var waitChs []<-chan struct{}
		hasError := false
		remainingBudget := int(maxBytes)
		if remainingBudget <= 0 {
			remainingBudget = 1024 * 1024
		}

		for i, tr := range reqs {
			resp := fetchTopicResp{
				topic:      tr.topic,
				partitions: make([]fetchPartResp, len(tr.partitions)),
			}
			t, exists := s.logs.GetTopic(tr.topic)
			for j, pr := range tr.partitions {
				if !exists || pr.partition < 0 || pr.partition >= t.NumPartitions {
					hasError = true
					resp.partitions[j] = fetchPartResp{
						partition: pr.partition,
						errorCode: ErrUnknownTopicOrPartition,
					}
					continue
				}
				pl := t.Partitions[pr.partition]
				_, _, _, notifyCh := pl.Watermarks()
				waitChs = append(waitChs, notifyCh)

				limit := int(pr.maxBytes)
				if limit <= 0 || limit > remainingBudget {
					limit = remainingBudget
				}
				recs, baseOff, nextOff, errCode := pl.Read(pr.fetchOffset, limit, 5000)
				if errCode != ErrNone {
					hasError = true
				}
				var encoded []byte
				if len(recs) > 0 {
					if rc.apiVersion >= 4 {
						encoded = encodeRecordBatchV2(recs)
					} else if rc.apiVersion >= 2 {
						encoded = encodeMessageSetLegacy(recs, 1)
					} else {
						encoded = encodeMessageSetLegacy(recs, 0)
					}
					totalBytes += len(encoded)
					remainingBudget -= len(encoded)
					if remainingBudget < 1024 {
						remainingBudget = 1024
					}
				}
				resp.partitions[j] = fetchPartResp{
					partition:      pr.partition,
					errorCode:      errCode,
					highWatermark:  nextOff,
					logStartOffset: baseOff,
					encodedRecords: encoded,
				}
			}
			resps[i] = resp
		}
		return resps, totalBytes, waitChs, hasError
	}

	resps, totalBytes, waitChs, hasError := readPass()

	// Long-polling up to maxWaitMs with immediate wake-on-append.
	// Per Kafka semantics, min_bytes <= 0 returns immediately without waiting.
	if !hasError && minBytes > 0 && maxWaitMs > 0 && len(waitChs) > 0 {
		targetMin := int(minBytes)
		if totalBytes < targetMin {
			waitDur := time.Duration(maxWaitMs) * time.Millisecond
			if waitDur > 30*time.Second {
				waitDur = 30 * time.Second
			}
			deadline := time.Now().Add(waitDur)
			for totalBytes < targetMin {
				rem := time.Until(deadline)
				if rem <= 0 {
					break
				}
				if !waitForAny(waitChs, rem, s.stopCh) {
					break
				}
				resps, totalBytes, waitChs, hasError = readPass()
				if hasError || totalBytes >= targetMin {
					break
				}
			}
		}
	}

	w := beginResponse(rc, 512+totalBytes)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	if rc.apiVersion >= 7 {
		w.writeInt16(ErrNone)
		w.writeInt32(0) // sessionless full fetch (KIP-227)
	}
	w.writeArrayLen(false, len(resps))
	for _, tr := range resps {
		w.writeString(tr.topic)
		w.writeArrayLen(false, len(tr.partitions))
		for _, pr := range tr.partitions {
			w.writeInt32(pr.partition)
			w.writeInt16(pr.errorCode)
			w.writeInt64(pr.highWatermark)
			if rc.apiVersion >= 4 {
				w.writeInt64(pr.highWatermark) // last_stable_offset
			}
			if rc.apiVersion >= 5 {
				w.writeInt64(pr.logStartOffset)
			}
			if rc.apiVersion >= 4 {
				w.writeArrayLen(false, 0) // aborted_transactions
			}
			if rc.apiVersion >= 11 {
				w.writeInt32(-1) // preferred_read_replica
			}
			if len(pr.encodedRecords) == 0 {
				w.writeInt32(0)
			} else {
				w.writeBytes(pr.encodedRecords)
			}
		}
	}
	return w.bytes(), true, nil
}

// waitForAny waits until any channel in chs closes, timeout expires, or stopCh closes.
// Returns true if awakened by a partition append, false on timeout/stop.
func waitForAny(chs []<-chan struct{}, timeout time.Duration, stopCh <-chan struct{}) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	if len(chs) == 1 {
		select {
		case <-chs[0]:
			return true
		case <-timer.C:
			return false
		case <-stopCh:
			return false
		}
	}

	woke := make(chan struct{}, 1)
	done := make(chan struct{})
	defer close(done)
	for _, ch := range chs {
		go func(c <-chan struct{}) {
			select {
			case <-c:
				select {
				case woke <- struct{}{}:
				default:
				}
			case <-done:
			}
		}(ch)
	}
	select {
	case <-woke:
		return true
	case <-timer.C:
		return false
	case <-stopCh:
		return false
	}
}

// --- 2: ListOffsets (v0-v5) ---

func (s *Service) handleListOffsets(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, err := r.readInt32(); err != nil { // replica_id
		return nil, false, err
	}
	if rc.apiVersion >= 2 {
		if _, err := r.readInt8(); err != nil { // isolation_level
			return nil, false, err
		}
	}
	topicCount, err := r.readArrayLen(false)
	if err != nil {
		return nil, false, err
	}

	type partResp struct {
		partition int32
		errorCode int16
		timestamp int64
		offset    int64
	}
	type topicResp struct {
		name       string
		partitions []partResp
	}

	resps := make([]topicResp, 0, safeCap(topicCount, r.remaining()))
	for i := 0; i < topicCount; i++ {
		topicName, err := r.readString()
		if err != nil {
			return nil, false, err
		}
		partCount, err := r.readArrayLen(false)
		if err != nil {
			return nil, false, err
		}
		tr := topicResp{
			name:       topicName,
			partitions: make([]partResp, 0, safeCap(partCount, r.remaining())),
		}
		t, exists := s.logs.GetTopic(topicName)
		for j := 0; j < partCount; j++ {
			partIdx, err := r.readInt32()
			if err != nil {
				return nil, false, err
			}
			if rc.apiVersion >= 4 {
				if _, err := r.readInt32(); err != nil { // current_leader_epoch
					return nil, false, err
				}
			}
			ts, err := r.readInt64()
			if err != nil {
				return nil, false, err
			}
			if rc.apiVersion == 0 {
				if _, err := r.readInt32(); err != nil { // max_num_offsets
					return nil, false, err
				}
			}

			if !exists || partIdx < 0 || partIdx >= t.NumPartitions {
				tr.partitions = append(tr.partitions, partResp{
					partition: partIdx,
					errorCode: ErrUnknownTopicOrPartition,
					timestamp: -1,
					offset:    -1,
				})
				continue
			}

			pl := t.Partitions[partIdx]
			baseOff, nextOff, _, _ := pl.Watermarks()
			var resOff, resTs int64
			switch ts {
			case -2: // earliest
				resOff = baseOff
				resTs = -1
			case -1: // latest
				resOff = nextOff
				resTs = -1
			default:
				resOff, resTs = pl.FindOffsetByTimestamp(ts)
			}
			tr.partitions = append(tr.partitions, partResp{
				partition: partIdx,
				errorCode: ErrNone,
				timestamp: resTs,
				offset:    resOff,
			})
		}
		resps = append(resps, tr)
	}

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 2 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(false, len(resps))
	for _, tr := range resps {
		w.writeString(tr.name)
		w.writeArrayLen(false, len(tr.partitions))
		for _, pr := range tr.partitions {
			w.writeInt32(pr.partition)
			w.writeInt16(pr.errorCode)
			if rc.apiVersion == 0 {
				if pr.errorCode == ErrNone && pr.offset >= 0 {
					w.writeArrayLen(false, 1)
					w.writeInt64(pr.offset)
				} else {
					w.writeArrayLen(false, 0)
				}
			} else {
				w.writeInt64(pr.timestamp)
				w.writeInt64(pr.offset)
				if rc.apiVersion >= 4 {
					w.writeInt32(0) // leader_epoch
				}
			}
		}
	}
	return w.bytes(), true, nil
}

// --- 22: InitProducerId (v0-v4) ---

func (s *Service) handleInitProducerID(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // transactional_id
		return nil, false, err
	}
	if _, err := r.readInt32(); err != nil { // transaction_timeout_ms
		return nil, false, err
	}
	if rc.apiVersion >= 3 {
		if _, err := r.readInt64(); err != nil { // producer_id
			return nil, false, err
		}
		if _, err := r.readInt16(); err != nil { // producer_epoch
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	pid := s.logs.NextProducerID()
	w := beginResponse(rc, 64)
	w.writeInt32(0) // throttle_time_ms
	w.writeInt16(ErrNone)
	w.writeInt64(pid)
	w.writeInt16(0) // producer_epoch
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}
