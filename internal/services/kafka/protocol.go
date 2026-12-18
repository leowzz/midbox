package kafka

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"
)

const (
	brokerNodeID    int32 = 1
	brokerClusterID       = "midbox-kafka-cluster"
)

type requestContext struct {
	apiKey        int16
	apiVersion    int16
	correlationID int32
	clientID      string
	clientHost    string
	flex          bool
}

// dispatchRequest parses a single Kafka wire request frame (without the 4-byte length prefix)
// and returns the full response frame payload (starting with correlation_id) or sendResp=false for acks=0 Produce.
func (s *Service) dispatchRequest(frame []byte, clientHost string) ([]byte, bool, error) {
	resp, sendResp, apiKey, stopping, err := s.dispatchRequestInner(frame, clientHost)
	if err != nil && !stopping {
		s.logger.WarnLimited("protocol.error", err.Error(), map[string]any{
			"api_key": int(apiKey),
			"err":     err.Error(),
		})
	}
	return resp, sendResp, err
}

func (s *Service) dispatchRequestInner(frame []byte, clientHost string) ([]byte, bool, int16, bool, error) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	if !s.running.Load() || s.logs == nil || s.groups == nil {
		return nil, false, -1, true, fmt.Errorf("kafka broker stopping")
	}
	if len(frame) < 8 {
		return nil, false, -1, false, errShortBuffer
	}
	r := newWireReader(frame)
	apiKey, err := r.readInt16()
	if err != nil {
		return nil, false, -1, false, err
	}
	apiVersion, err := r.readInt16()
	if err != nil {
		return nil, false, apiKey, false, err
	}
	corrID, err := r.readInt32()
	if err != nil {
		return nil, false, apiKey, false, err
	}

	// Special KIP-511 handling for ApiVersions with an unsupported version (e.g. v4 from newer clients):
	// return v0 response header + UNSUPPORTED_VERSION + supported API ranges so client downgrades cleanly.
	if apiKey == APIApiVersions && (apiVersion < 0 || apiVersion > 3) {
		w := newWireWriter(256)
		w.writeInt32(corrID)
		w.writeInt16(ErrUnsupportedVersion)
		w.writeArrayLen(false, len(supportedAPIs))
		for _, api := range supportedAPIs {
			w.writeInt16(api.Key)
			w.writeInt16(api.MinVersion)
			w.writeInt16(api.MaxVersion)
		}
		return w.bytes(), true, apiKey, false, nil
	}

	clientID, _, err := r.readNullableString()
	if err != nil {
		return nil, false, apiKey, false, err
	}
	flex := isFlexibleRequest(apiKey, apiVersion)
	if flex {
		if err := r.skipTaggedFields(); err != nil {
			return nil, false, apiKey, false, err
		}
	}

	rc := requestContext{
		apiKey:        apiKey,
		apiVersion:    apiVersion,
		correlationID: corrID,
		clientID:      clientID,
		clientHost:    clientHost,
		flex:          flex,
	}

	var (
		resp     []byte
		sendResp bool
	)
	switch apiKey {
	case APISaslHandshake:
		resp, sendResp, err = s.handleSaslHandshake(rc, r)
	case APISaslAuthenticate:
		resp, sendResp, err = s.handleSaslAuthenticate(rc, r)
	case APIApiVersions:
		resp, sendResp, err = s.handleApiVersions(rc, r)
	case APIMetadata:
		resp, sendResp, err = s.handleMetadata(rc, r)
	case APIProduce:
		resp, sendResp, err = s.handleProduce(rc, r)
	case APIFetch:
		resp, sendResp, err = s.handleFetch(rc, r)
	case APIListOffsets:
		resp, sendResp, err = s.handleListOffsets(rc, r)
	case APIFindCoordinator:
		resp, sendResp, err = s.handleFindCoordinator(rc, r)
	case APIJoinGroup:
		resp, sendResp, err = s.handleJoinGroup(rc, r)
	case APIHeartbeat:
		resp, sendResp, err = s.handleHeartbeat(rc, r)
	case APILeaveGroup:
		resp, sendResp, err = s.handleLeaveGroup(rc, r)
	case APISyncGroup:
		resp, sendResp, err = s.handleSyncGroup(rc, r)
	case APIOffsetCommit:
		resp, sendResp, err = s.handleOffsetCommit(rc, r)
	case APIOffsetFetch:
		resp, sendResp, err = s.handleOffsetFetch(rc, r)
	case APIDescribeGroups:
		resp, sendResp, err = s.handleDescribeGroups(rc, r)
	case APIListGroups:
		resp, sendResp, err = s.handleListGroups(rc, r)
	case APICreateTopics:
		resp, sendResp, err = s.handleCreateTopics(rc, r)
	case APIDeleteTopics:
		resp, sendResp, err = s.handleDeleteTopics(rc, r)
	case APIDeleteRecords:
		resp, sendResp, err = s.handleDeleteRecords(rc, r)
	case APIInitProducerID:
		resp, sendResp, err = s.handleInitProducerID(rc, r)
	case APIDescribeConfigs:
		resp, sendResp, err = s.handleDescribeConfigs(rc, r)
	case APIAlterConfigs:
		resp, sendResp, err = s.handleAlterConfigs(rc, r)
	case APICreatePartitions:
		resp, sendResp, err = s.handleCreatePartitions(rc, r)
	case APIDeleteGroups:
		resp, sendResp, err = s.handleDeleteGroups(rc, r)
	case APIIncrementalAlterConfigs:
		resp, sendResp, err = s.handleIncrementalAlterConfigs(rc, r)
	case APIDescribeCluster:
		resp, sendResp, err = s.handleDescribeCluster(rc, r)
	default:
		return nil, false, apiKey, false, fmt.Errorf("unsupported kafka api key %d (v%d)", apiKey, apiVersion)
	}
	return resp, sendResp, apiKey, false, err
}

func beginResponse(rc requestContext, capHint int) *wireWriter {
	w := newWireWriter(capHint)
	w.writeInt32(rc.correlationID)
	// Per Kafka KIP-482: ApiVersions ALWAYS uses ResponseHeader v0 (no header TAG_BUFFER).
	if rc.flex && rc.apiKey != APIApiVersions {
		w.writeByte(0)
	}
	return w
}

func safeCap(n, rem int) int {
	if n <= 0 {
		return 0
	}
	if n > rem {
		return rem
	}
	return n
}

func (s *Service) advertisedHost() string {
	h := s.opts.Host
	if h == "" || h == "0.0.0.0" || h == "::" {
		return "127.0.0.1"
	}
	return h
}

// --- 18: ApiVersions (v0-v3) ---

func (s *Service) handleApiVersions(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if rc.apiVersion >= 3 {
		if _, err := r.readCompactString(); err != nil { // client_software_name
			return nil, false, err
		}
		if _, err := r.readCompactString(); err != nil { // client_software_version
			return nil, false, err
		}
		if err := r.skipTaggedFields(); err != nil {
			return nil, false, err
		}
	}

	w := beginResponse(rc, 256)
	w.writeInt16(ErrNone)
	w.writeArrayLen(rc.flex, len(supportedAPIs))
	for _, api := range supportedAPIs {
		w.writeInt16(api.Key)
		w.writeInt16(api.MinVersion)
		w.writeInt16(api.MaxVersion)
		w.writeFlexTags(rc.flex)
	}
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 3: Metadata (v0-v9) ---

func (s *Service) handleMetadata(rc requestContext, r *wireReader) ([]byte, bool, error) {
	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	allTopics := topicCount < 0 || (rc.apiVersion == 0 && topicCount == 0)
	var reqTopics []string
	if topicCount > 0 {
		reqTopics = make([]string, 0, safeCap(topicCount, r.remaining()))
		for i := 0; i < topicCount; i++ {
			name, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if rc.flex {
				if err := r.skipTaggedFields(); err != nil {
					return nil, false, err
				}
			}
			reqTopics = append(reqTopics, name)
		}
	}

	allowAutoCreate := true
	if rc.apiVersion >= 4 {
		allowAutoCreate, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	if rc.apiVersion >= 8 {
		if _, err := r.readBool(); err != nil { // include_cluster_authorized_operations
			return nil, false, err
		}
		if _, err := r.readBool(); err != nil { // include_topic_authorized_operations
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	type topicResp struct {
		name  string
		code  int16
		topic *Topic
	}
	var resps []topicResp
	if allTopics {
		for _, t := range s.logs.ListTopics() {
			resps = append(resps, topicResp{name: t.Name, code: ErrNone, topic: t})
		}
	} else {
		for _, name := range reqTopics {
			t, code := s.logs.GetOrAutoCreateTopic(name, allowAutoCreate)
			resps = append(resps, topicResp{name: name, code: code, topic: t})
		}
	}

	w := beginResponse(rc, 512)
	if rc.apiVersion >= 3 {
		w.writeInt32(0) // throttle_time_ms
	}
	// Brokers array (single embedded broker)
	w.writeArrayLen(rc.flex, 1)
	w.writeInt32(brokerNodeID)
	w.writeFlexString(rc.flex, s.advertisedHost())
	w.writeInt32(int32(s.opts.Port))
	if rc.apiVersion >= 1 {
		w.writeFlexNullableString(rc.flex, nil) // rack
	}
	w.writeFlexTags(rc.flex)

	if rc.apiVersion >= 2 {
		w.writeFlexNullableString(rc.flex, strPtr(brokerClusterID))
	}
	if rc.apiVersion >= 1 {
		w.writeInt32(brokerNodeID) // controller_id
	}

	// Topics array
	w.writeArrayLen(rc.flex, len(resps))
	for _, tr := range resps {
		w.writeInt16(tr.code)
		w.writeFlexString(rc.flex, tr.name)
		if rc.apiVersion >= 1 {
			w.writeBool(false) // is_internal
		}
		if tr.topic == nil {
			w.writeArrayLen(rc.flex, 0)
		} else {
			w.writeArrayLen(rc.flex, int(tr.topic.NumPartitions))
			for p := int32(0); p < tr.topic.NumPartitions; p++ {
				w.writeInt16(ErrNone)
				w.writeInt32(p)
				w.writeInt32(brokerNodeID) // leader_id
				if rc.apiVersion >= 7 {
					w.writeInt32(0) // leader_epoch
				}
				// replica_nodes
				w.writeArrayLen(rc.flex, 1)
				w.writeInt32(brokerNodeID)
				// isr_nodes
				w.writeArrayLen(rc.flex, 1)
				w.writeInt32(brokerNodeID)
				if rc.apiVersion >= 5 {
					// offline_replicas
					w.writeArrayLen(rc.flex, 0)
				}
				w.writeFlexTags(rc.flex)
			}
		}
		if rc.apiVersion >= 8 {
			w.writeInt32(-2147483648) // topic_authorized_operations
		}
		w.writeFlexTags(rc.flex)
	}
	if rc.apiVersion >= 8 {
		w.writeInt32(-2147483648) // cluster_authorized_operations
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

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

// --- 10: FindCoordinator (v0-v3) ---

func (s *Service) handleFindCoordinator(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, err := r.readFlexString(rc.flex); err != nil { // key
		return nil, false, err
	}
	if rc.apiVersion >= 1 {
		if _, err := r.readInt8(); err != nil { // key_type
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 128)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(ErrNone)
	if rc.apiVersion >= 1 {
		w.writeFlexNullableString(rc.flex, nil) // error_message
	}
	w.writeInt32(brokerNodeID)
	w.writeFlexString(rc.flex, s.advertisedHost())
	w.writeInt32(int32(s.opts.Port))
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 11: JoinGroup (v0-v7) ---

func (s *Service) handleJoinGroup(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	sessionTimeoutMs, err := r.readInt32()
	if err != nil {
		return nil, false, err
	}
	if rc.apiVersion >= 1 {
		if _, err := r.readInt32(); err != nil { // rebalance_timeout_ms
			return nil, false, err
		}
	}
	memberID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	var groupInstanceID *string
	if rc.apiVersion >= 5 {
		gid, isNull, err := r.readFlexNullableString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		if !isNull {
			groupInstanceID = &gid
		}
	}
	protocolType, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	protoCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	protocols := make([]JoinProtocol, 0, safeCap(protoCount, r.remaining()))
	for i := 0; i < protoCount; i++ {
		name, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		meta, err := r.readFlexBytes(rc.flex)
		if err != nil {
			return nil, false, err
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		protocols = append(protocols, JoinProtocol{Name: name, Metadata: meta})
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	res := s.groups.JoinGroup(groupID, memberID, groupInstanceID, rc.clientID, rc.clientHost, protocolType, sessionTimeoutMs, protocols)

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 2 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(res.ErrorCode)
	w.writeInt32(res.GenerationID)
	if rc.apiVersion >= 7 {
		w.writeFlexNullableString(rc.flex, strPtr(res.ProtocolType))
		w.writeFlexNullableString(rc.flex, strPtr(res.ProtocolName))
	} else {
		w.writeFlexString(rc.flex, res.ProtocolName)
	}
	w.writeFlexString(rc.flex, res.LeaderID)
	w.writeFlexString(rc.flex, res.MemberID)
	w.writeArrayLen(rc.flex, len(res.Members))
	for _, m := range res.Members {
		w.writeFlexString(rc.flex, m.MemberID)
		if rc.apiVersion >= 5 {
			w.writeFlexNullableString(rc.flex, m.GroupInstanceID)
		}
		meta := m.ProtocolMetadata
		if meta == nil {
			meta = []byte{}
		}
		w.writeFlexBytes(rc.flex, meta)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 14: SyncGroup (v0-v5) ---

func (s *Service) handleSyncGroup(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	genID, err := r.readInt32()
	if err != nil {
		return nil, false, err
	}
	memberID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	if rc.apiVersion >= 3 {
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // group_instance_id
			return nil, false, err
		}
	}
	if rc.apiVersion >= 5 {
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // protocol_type
			return nil, false, err
		}
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // protocol_name
			return nil, false, err
		}
	}
	assignCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	assignments := make(map[string][]byte, safeCap(assignCount, r.remaining()))
	for i := 0; i < assignCount; i++ {
		mid, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		data, err := r.readFlexBytes(rc.flex)
		if err != nil {
			return nil, false, err
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		assignments[mid] = data
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	code, protoType, protoName, assign := s.groups.SyncGroup(groupID, genID, memberID, assignments, s.stopCh)
	if assign == nil {
		assign = []byte{}
	}

	w := beginResponse(rc, 128+len(assign))
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(code)
	if rc.apiVersion >= 5 {
		w.writeFlexNullableString(rc.flex, strPtr(protoType))
		w.writeFlexNullableString(rc.flex, strPtr(protoName))
	}
	w.writeFlexBytes(rc.flex, assign)
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 12: Heartbeat (v0-v4) ---

func (s *Service) handleHeartbeat(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	genID, err := r.readInt32()
	if err != nil {
		return nil, false, err
	}
	memberID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	if rc.apiVersion >= 3 {
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // group_instance_id
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	code := s.groups.Heartbeat(groupID, genID, memberID)
	w := beginResponse(rc, 32)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(code)
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 13: LeaveGroup (v0-v4) ---

func (s *Service) handleLeaveGroup(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type leaveMember struct {
		memberID        string
		groupInstanceID *string
	}
	var members []leaveMember
	if rc.apiVersion < 3 {
		mid, err := r.readString()
		if err != nil {
			return nil, false, err
		}
		members = []leaveMember{{memberID: mid}}
	} else {
		n, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		for i := 0; i < n; i++ {
			mid, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			gid, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			var ptr *string
			if !isNull {
				ptr = &gid
			}
			members = append(members, leaveMember{memberID: mid, groupInstanceID: ptr})
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	mids := make([]string, len(members))
	for i, m := range members {
		mids[i] = m.memberID
	}
	topCode, perMember := s.groups.LeaveGroup(groupID, mids)
	if rc.apiVersion < 3 && topCode == ErrNone && len(members) == 1 {
		topCode = perMember[members[0].memberID]
	}

	w := beginResponse(rc, 128)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(topCode)
	if rc.apiVersion >= 3 {
		w.writeArrayLen(rc.flex, len(members))
		for _, m := range members {
			w.writeFlexString(rc.flex, m.memberID)
			w.writeFlexNullableString(rc.flex, m.groupInstanceID)
			w.writeInt16(perMember[m.memberID])
			w.writeFlexTags(rc.flex)
		}
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 8: OffsetCommit (v0-v8) ---

func (s *Service) handleOffsetCommit(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	if rc.apiVersion >= 1 {
		if _, err := r.readInt32(); err != nil { // generation_id
			return nil, false, err
		}
		if _, err := r.readFlexString(rc.flex); err != nil { // member_id
			return nil, false, err
		}
	}
	if rc.apiVersion >= 7 {
		if _, _, err := r.readFlexNullableString(rc.flex); err != nil { // group_instance_id
			return nil, false, err
		}
	}
	if rc.apiVersion >= 2 && rc.apiVersion <= 4 {
		if _, err := r.readInt64(); err != nil { // retention_time_ms
			return nil, false, err
		}
	}

	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}

	type partResp struct {
		partition int32
		errorCode int16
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
			offset, err := r.readInt64()
			if err != nil {
				return nil, false, err
			}
			if rc.apiVersion == 1 {
				if _, err := r.readInt64(); err != nil { // commit_timestamp
					return nil, false, err
				}
			}
			if rc.apiVersion >= 6 {
				if _, err := r.readInt32(); err != nil { // committed_leader_epoch
					return nil, false, err
				}
			}
			meta, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if isNull {
				meta = ""
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			code := s.groups.CommitOffset(groupID, topicName, partIdx, offset, meta)
			tr.partitions = append(tr.partitions, partResp{
				partition: partIdx,
				errorCode: code,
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

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 3 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(rc.flex, len(resps))
	for _, tr := range resps {
		w.writeFlexString(rc.flex, tr.name)
		w.writeArrayLen(rc.flex, len(tr.partitions))
		for _, pr := range tr.partitions {
			w.writeInt32(pr.partition)
			w.writeInt16(pr.errorCode)
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 9: OffsetFetch (v0-v7) ---

func (s *Service) handleOffsetFetch(rc requestContext, r *wireReader) ([]byte, bool, error) {
	groupID, err := r.readFlexString(rc.flex)
	if err != nil {
		return nil, false, err
	}
	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}

	type partResp struct {
		partition int32
		offset    int64
		metadata  *string
		errorCode int16
	}
	type topicResp struct {
		name       string
		partitions []partResp
	}

	var resps []topicResp
	if topicCount < 0 {
		// Null topics array (v2+): return all committed offsets for this group.
		all := s.groups.FetchAllOffsets(groupID)
		topicNames := make([]string, 0, len(all))
		for name := range all {
			topicNames = append(topicNames, name)
		}
		sort.Strings(topicNames)
		for _, name := range topicNames {
			parts := all[name]
			pids := make([]int32, 0, len(parts))
			for p := range parts {
				pids = append(pids, p)
			}
			sort.Slice(pids, func(i, j int) bool { return pids[i] < pids[j] })
			tr := topicResp{name: name, partitions: make([]partResp, 0, len(pids))}
			for _, p := range pids {
				co := parts[p]
				var mp *string
				if co.Metadata != "" {
					m := co.Metadata
					mp = &m
				}
				tr.partitions = append(tr.partitions, partResp{
					partition: p,
					offset:    co.Offset,
					metadata:  mp,
					errorCode: ErrNone,
				})
			}
			resps = append(resps, tr)
		}
	} else {
		resps = make([]topicResp, 0, safeCap(topicCount, r.remaining()))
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
				off, meta, ok := s.groups.FetchOffset(groupID, topicName, partIdx)
				var mp *string
				if ok && meta != "" {
					m := meta
					mp = &m
				}
				tr.partitions = append(tr.partitions, partResp{
					partition: partIdx,
					offset:    off,
					metadata:  mp,
					errorCode: ErrNone,
				})
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			resps = append(resps, tr)
		}
	}

	if rc.apiVersion >= 7 {
		if _, err := r.readBool(); err != nil { // require_stable
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 3 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(rc.flex, len(resps))
	for _, tr := range resps {
		w.writeFlexString(rc.flex, tr.name)
		w.writeArrayLen(rc.flex, len(tr.partitions))
		for _, pr := range tr.partitions {
			w.writeInt32(pr.partition)
			w.writeInt64(pr.offset)
			if rc.apiVersion >= 5 {
				w.writeInt32(-1) // committed_leader_epoch
			}
			w.writeFlexNullableString(rc.flex, pr.metadata)
			w.writeInt16(pr.errorCode)
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	if rc.apiVersion >= 2 {
		w.writeInt16(ErrNone)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 15: DescribeGroups (v0-v5) ---

func (s *Service) handleDescribeGroups(rc requestContext, r *wireReader) ([]byte, bool, error) {
	n, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	gids := make([]string, 0, safeCap(n, r.remaining()))
	for i := 0; i < n; i++ {
		gid, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		gids = append(gids, gid)
	}
	if rc.apiVersion >= 3 {
		if _, err := r.readBool(); err != nil { // include_authorized_operations
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	snaps := s.groups.DescribeGroups(gids)
	w := beginResponse(rc, 256)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(rc.flex, len(snaps))
	for _, g := range snaps {
		w.writeInt16(ErrNone)
		w.writeFlexString(rc.flex, g.GroupID)
		w.writeFlexString(rc.flex, g.State)
		w.writeFlexString(rc.flex, g.ProtocolType)
		w.writeFlexString(rc.flex, g.ProtocolName)
		w.writeArrayLen(rc.flex, len(g.Members))
		for _, m := range g.Members {
			w.writeFlexString(rc.flex, m.MemberID)
			if rc.apiVersion >= 4 {
				w.writeFlexNullableString(rc.flex, m.GroupInstanceID)
			}
			w.writeFlexString(rc.flex, m.ClientID)
			w.writeFlexString(rc.flex, m.ClientHost)
			meta := m.ProtocolMetadata
			if meta == nil {
				meta = []byte{}
			}
			w.writeFlexBytes(rc.flex, meta)
			assign := m.Assignment
			if assign == nil {
				assign = []byte{}
			}
			w.writeFlexBytes(rc.flex, assign)
			w.writeFlexTags(rc.flex)
		}
		if rc.apiVersion >= 3 {
			w.writeInt32(-2147483648) // authorized_operations
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 16: ListGroups (v0-v4) ---

func (s *Service) handleListGroups(rc requestContext, r *wireReader) ([]byte, bool, error) {
	var stateFilter map[string]struct{}
	if rc.apiVersion >= 4 {
		n, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		if n > 0 {
			stateFilter = make(map[string]struct{}, safeCap(n, r.remaining()))
			for i := 0; i < n; i++ {
				st, err := r.readFlexString(rc.flex)
				if err != nil {
					return nil, false, err
				}
				stateFilter[st] = struct{}{}
			}
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	all := s.groups.DescribeGroups(nil)
	filtered := make([]GroupSnapshot, 0, len(all))
	for _, g := range all {
		if len(stateFilter) > 0 {
			if _, ok := stateFilter[g.State]; !ok {
				continue
			}
		}
		filtered = append(filtered, g)
	}

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeInt16(ErrNone)
	w.writeArrayLen(rc.flex, len(filtered))
	for _, g := range filtered {
		w.writeFlexString(rc.flex, g.GroupID)
		w.writeFlexString(rc.flex, g.ProtocolType)
		if rc.apiVersion >= 4 {
			w.writeFlexString(rc.flex, g.State)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 19: CreateTopics (v0-v5) ---

func (s *Service) handleCreateTopics(rc requestContext, r *wireReader) ([]byte, bool, error) {
	n, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type topicReq struct {
		name          string
		numPartitions int32
		replFactor    int16
		configs       map[string]string
	}
	reqs := make([]topicReq, 0, safeCap(n, r.remaining()))
	for i := 0; i < n; i++ {
		name, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		parts, err := r.readInt32()
		if err != nil {
			return nil, false, err
		}
		rf, err := r.readInt16()
		if err != nil {
			return nil, false, err
		}
		// assignments
		ac, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		for a := 0; a < ac; a++ {
			if _, err := r.readInt32(); err != nil {
				return nil, false, err
			}
			bc, err := r.readArrayLen(rc.flex)
			if err != nil {
				return nil, false, err
			}
			for b := 0; b < bc; b++ {
				if _, err := r.readInt32(); err != nil {
					return nil, false, err
				}
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
		}
		// configs
		cc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		var cfg map[string]string
		if cc > 0 {
			cfg = make(map[string]string, safeCap(cc, r.remaining()))
		}
		for c := 0; c < cc; c++ {
			ck, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			cv, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			if ck != "" && !isNull {
				cfg[ck] = cv
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, topicReq{name: name, numPartitions: parts, replFactor: rf, configs: cfg})
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, false, err
	}
	validateOnly := false
	if rc.apiVersion >= 1 {
		validateOnly, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 2 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(rc.flex, len(reqs))
	for _, tr := range reqs {
		var code int16
		var errMsg *string
		actualParts := tr.numPartitions
		if actualParts <= 0 {
			actualParts = s.logs.defaultParts
		}

		if validateOnly {
			if !isValidTopicName(tr.name) {
				code = ErrInvalidTopicException
				errMsg = strPtr("invalid topic name")
			} else if _, exists := s.logs.GetTopic(tr.name); exists {
				code = ErrTopicAlreadyExists
				errMsg = strPtr("topic already exists")
			} else if err := validateTopicConfigs(tr.configs); err != nil {
				code = ErrInvalidConfig
				m := err.Error()
				errMsg = &m
			}
		} else {
			t, c, cerr := s.logs.CreateTopicWithConfigs(tr.name, tr.numPartitions, tr.configs)
			code = c
			if cerr != nil {
				m := cerr.Error()
				errMsg = &m
			}
			if t != nil {
				actualParts = t.NumPartitions
			}
		}

		w.writeFlexString(rc.flex, tr.name)
		w.writeInt16(code)
		if rc.apiVersion >= 1 {
			w.writeFlexNullableString(rc.flex, errMsg)
		}
		if rc.apiVersion >= 5 {
			w.writeInt32(actualParts)
			w.writeInt16(1)             // replication_factor
			w.writeArrayLen(rc.flex, 0) // configs
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 20: DeleteTopics (v0-v5) ---

func (s *Service) handleDeleteTopics(rc requestContext, r *wireReader) ([]byte, bool, error) {
	n, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, safeCap(n, r.remaining()))
	for i := 0; i < n; i++ {
		name, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		names = append(names, name)
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	if rc.apiVersion >= 1 {
		w.writeInt32(0) // throttle_time_ms
	}
	w.writeArrayLen(rc.flex, len(names))
	for _, name := range names {
		code := s.logs.DeleteTopic(name)
		w.writeFlexString(rc.flex, name)
		w.writeInt16(code)
		if rc.apiVersion >= 5 {
			var errMsg *string
			if code != ErrNone {
				errMsg = strPtr("unknown topic")
			}
			w.writeFlexNullableString(rc.flex, errMsg)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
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

// --- 21: DeleteRecords (v0-v2, flex >= 2) ---

func (s *Service) handleDeleteRecords(rc requestContext, r *wireReader) ([]byte, bool, error) {
	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type partReq struct {
		partition int32
		offset    int64
	}
	type topicReq struct {
		name       string
		partitions []partReq
	}
	reqs := make([]topicReq, 0, safeCap(topicCount, r.remaining()))
	for i := 0; i < topicCount; i++ {
		name, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		pCount, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		tr := topicReq{
			name:       name,
			partitions: make([]partReq, 0, safeCap(pCount, r.remaining())),
		}
		for j := 0; j < pCount; j++ {
			partIdx, err := r.readInt32()
			if err != nil {
				return nil, false, err
			}
			off, err := r.readInt64()
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			tr.partitions = append(tr.partitions, partReq{partition: partIdx, offset: off})
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, tr)
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	for _, tr := range reqs {
		w.writeFlexString(rc.flex, tr.name)
		w.writeArrayLen(rc.flex, len(tr.partitions))
		for _, pr := range tr.partitions {
			lwm, code := s.logs.DeleteRecords(tr.name, pr.partition, pr.offset)
			w.writeInt32(pr.partition)
			w.writeInt64(lwm)
			w.writeInt16(code)
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 32: DescribeConfigs (v0-v4, flex >= 4) ---

const (
	configResourceTopic  int8 = 2
	configResourceBroker int8 = 4

	configSourceDynamicTopic  int8 = 1
	configSourceDynamicBroker int8 = 2
	configSourceStaticBroker  int8 = 4
	configSourceDefault       int8 = 5

	configTypeBoolean int8 = 1
	configTypeString  int8 = 2
	configTypeInt     int8 = 3
	configTypeLong    int8 = 5
)

type describeConfigEntry struct {
	name          string
	value         *string
	readOnly      bool
	isDefault     bool
	source        int8
	isSensitive   bool
	configType    int8
	documentation *string
}

func (s *Service) buildTopicDescribeConfigs(t *Topic) []describeConfigEntry {
	retMsVal := "-1"
	if s.retentionMs > 0 {
		retMsVal = strconv.FormatInt(s.retentionMs, 10)
	}
	byName := map[string]describeConfigEntry{
		"cleanup.policy": {
			name:          "cleanup.policy",
			value:         strPtr("delete"),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeString,
			documentation: strPtr("Log cleanup policy for old segments (delete or compact)."),
		},
		"retention.ms": {
			name:          "retention.ms",
			value:         strPtr(retMsVal),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeLong,
			documentation: strPtr("Maximum time in milliseconds to retain sealed segments before eviction (-1 = disabled)."),
		},
		"retention.bytes": {
			name:          "retention.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.retentionBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeLong,
			documentation: strPtr("Maximum size in bytes a partition log can grow before old segments are discarded."),
		},
		"segment.bytes": {
			name:          "segment.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.segmentMaxBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeInt,
			documentation: strPtr("Maximum size in bytes of a single partition log segment file."),
		},
		"num.partitions": {
			name:          "num.partitions",
			value:         strPtr(strconv.Itoa(int(t.NumPartitions))),
			readOnly:      true,
			isDefault:     int(t.NumPartitions) == s.numPartitions,
			source:        configSourceDefault,
			configType:    configTypeInt,
			documentation: strPtr("Number of partitions configured for this topic."),
		},
	}

	for k, v := range t.Configs {
		val := v
		if entry, exists := byName[k]; exists {
			entry.value = &val
			entry.isDefault = false
			entry.source = configSourceDynamicTopic
			byName[k] = entry
		} else {
			byName[k] = describeConfigEntry{
				name:       k,
				value:      &val,
				readOnly:   false,
				isDefault:  false,
				source:     configSourceDynamicTopic,
				configType: configTypeString,
			}
		}
	}

	out := make([]describeConfigEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (s *Service) buildBrokerDescribeConfigs() []describeConfigEntry {
	retMsVal := "-1"
	if s.retentionMs > 0 {
		retMsVal = strconv.FormatInt(s.retentionMs, 10)
	}
	byName := map[string]describeConfigEntry{
		"auto.create.topics.enable": {
			name:          "auto.create.topics.enable",
			value:         strPtr(strconv.FormatBool(s.autoCreateTopics)),
			readOnly:      true,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeBoolean,
			documentation: strPtr("Enable auto creation of topics on the broker."),
		},
		"cleanup.policy": {
			name:          "cleanup.policy",
			value:         strPtr("delete"),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceDefault,
			configType:    configTypeString,
			documentation: strPtr("Default log cleanup policy."),
		},
		"num.partitions": {
			name:          "num.partitions",
			value:         strPtr(strconv.Itoa(s.numPartitions)),
			readOnly:      true,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeInt,
			documentation: strPtr("Default number of log partitions per topic."),
		},
		"retention.bytes": {
			name:          "retention.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.retentionBytes, 10)),
			readOnly:      false,
			isDefault:     false,
			source:        configSourceStaticBroker,
			configType:    configTypeLong,
			documentation: strPtr("Default maximum log retention budget in bytes."),
		},
		"retention.ms": {
			name:          "retention.ms",
			value:         strPtr(retMsVal),
			readOnly:      false,
			isDefault:     s.retentionMs == 0,
			source:        configSourceStaticBroker,
			configType:    configTypeLong,
			documentation: strPtr("Default maximum segment retention age in milliseconds (-1 = disabled)."),
		},
		"segment.bytes": {
			name:          "segment.bytes",
			value:         strPtr(strconv.FormatInt(s.logs.segmentMaxBytes, 10)),
			readOnly:      false,
			isDefault:     true,
			source:        configSourceStaticBroker,
			configType:    configTypeInt,
			documentation: strPtr("Default maximum size of a single log segment file in bytes."),
		},
	}

	for k, v := range s.logs.BrokerConfigsSnapshot() {
		val := v
		if entry, exists := byName[k]; exists {
			entry.value = &val
			entry.isDefault = false
			entry.source = configSourceDynamicBroker
			byName[k] = entry
		} else {
			byName[k] = describeConfigEntry{
				name:       k,
				value:      &val,
				readOnly:   false,
				isDefault:  false,
				source:     configSourceDynamicBroker,
				configType: configTypeString,
			}
		}
	}

	out := make([]describeConfigEntry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func (s *Service) handleDescribeConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		keys    map[string]struct{} // nil = all configs
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		kc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		var keys map[string]struct{}
		if kc >= 0 {
			keys = make(map[string]struct{}, safeCap(kc, r.remaining()))
			for j := 0; j < kc; j++ {
				k, err := r.readFlexString(rc.flex)
				if err != nil {
					return nil, false, err
				}
				keys[k] = struct{}{}
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, keys: keys})
	}
	includeSynonyms := false
	if rc.apiVersion >= 1 {
		includeSynonyms, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	includeDocs := false
	if rc.apiVersion >= 3 {
		includeDocs, err = r.readBool()
		if err != nil {
			return nil, false, err
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 512)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	for _, req := range reqs {
		var code int16
		var errMsg *string
		var configs []describeConfigEntry

		switch req.resType {
		case configResourceTopic:
			t, ok := s.logs.GetTopic(req.resName)
			if !ok {
				code = ErrUnknownTopicOrPartition
				errMsg = strPtr(fmt.Sprintf("unknown topic %q", req.resName))
			} else {
				configs = s.buildTopicDescribeConfigs(t)
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				configs = s.buildBrokerDescribeConfigs()
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}

		if code == ErrNone && req.keys != nil {
			filtered := make([]describeConfigEntry, 0, len(req.keys))
			for _, c := range configs {
				if _, want := req.keys[c.name]; want {
					filtered = append(filtered, c)
				}
			}
			configs = filtered
		}

		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeArrayLen(rc.flex, len(configs))
		for _, c := range configs {
			w.writeFlexString(rc.flex, c.name)
			w.writeFlexNullableString(rc.flex, c.value)
			w.writeBool(c.readOnly)
			if rc.apiVersion == 0 {
				w.writeBool(c.isDefault)
			} else {
				w.writeInt8(c.source)
			}
			w.writeBool(c.isSensitive)
			if rc.apiVersion >= 1 {
				if includeSynonyms {
					w.writeArrayLen(rc.flex, 1)
					w.writeFlexString(rc.flex, c.name)
					w.writeFlexNullableString(rc.flex, c.value)
					w.writeInt8(c.source)
					w.writeFlexTags(rc.flex)
				} else {
					w.writeArrayLen(rc.flex, 0)
				}
			}
			if rc.apiVersion >= 3 {
				w.writeInt8(c.configType)
				if includeDocs {
					w.writeFlexNullableString(rc.flex, c.documentation)
				} else {
					w.writeFlexNullableString(rc.flex, nil)
				}
			}
			w.writeFlexTags(rc.flex)
		}
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 33: AlterConfigs (v0-v2, flex >= 2) ---

func (s *Service) handleAlterConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		configs map[string]*string
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cfgs := make(map[string]*string, safeCap(cc, r.remaining()))
		for j := 0; j < cc; j++ {
			k, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			v, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			if isNull {
				cfgs[k] = nil
			} else {
				val := v
				cfgs[k] = &val
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, configs: cfgs})
	}
	validateOnly, err := r.readBool()
	if err != nil {
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	mutated := false
	for _, req := range reqs {
		var code int16
		var errMsg *string
		switch req.resType {
		case configResourceTopic:
			c, cerr := s.logs.AlterTopicConfigs(req.resName, req.configs, validateOnly)
			code = c
			if cerr != nil {
				m := cerr.Error()
				errMsg = &m
			} else if !validateOnly {
				mutated = true
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				c, cerr := s.logs.AlterBrokerConfigs(req.configs, validateOnly)
				code = c
				if cerr != nil {
					m := cerr.Error()
					errMsg = &m
				}
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}
		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	if mutated {
		s.logs.EnforceTimeRetention(time.Now())
	}
	return w.bytes(), true, nil
}

// --- 37: CreatePartitions (v0-v3, flex >= 2) ---

func (s *Service) handleCreatePartitions(rc requestContext, r *wireReader) ([]byte, bool, error) {
	topicCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type partTopicReq struct {
		name  string
		count int32
	}
	reqs := make([]partTopicReq, 0, safeCap(topicCount, r.remaining()))
	for i := 0; i < topicCount; i++ {
		name, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		count, err := r.readInt32()
		if err != nil {
			return nil, false, err
		}
		// assignments (nullable array of {broker_ids: []int32})
		ac, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		for a := 0; a < ac; a++ {
			bc, err := r.readArrayLen(rc.flex)
			if err != nil {
				return nil, false, err
			}
			for b := 0; b < bc; b++ {
				if _, err := r.readInt32(); err != nil {
					return nil, false, err
				}
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, partTopicReq{name: name, count: count})
	}
	if _, err := r.readInt32(); err != nil { // timeout_ms
		return nil, false, err
	}
	validateOnly, err := r.readBool()
	if err != nil {
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	for _, req := range reqs {
		code, cerr := s.logs.CreatePartitions(req.name, req.count, validateOnly)
		var errMsg *string
		if cerr != nil {
			m := cerr.Error()
			errMsg = &m
		}
		w.writeFlexString(rc.flex, req.name)
		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 42: DeleteGroups (v0-v2, flex >= 2) ---

func (s *Service) handleDeleteGroups(rc requestContext, r *wireReader) ([]byte, bool, error) {
	n, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	gids := make([]string, 0, safeCap(n, r.remaining()))
	for i := 0; i < n; i++ {
		gid, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		gids = append(gids, gid)
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	codes := s.groups.DeleteGroups(gids)
	w := beginResponse(rc, 128)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(gids))
	for i, gid := range gids {
		w.writeFlexString(rc.flex, gid)
		w.writeInt16(codes[i])
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 44: IncrementalAlterConfigs (v0-v1, flex >= 1) ---

func (s *Service) handleIncrementalAlterConfigs(rc requestContext, r *wireReader) ([]byte, bool, error) {
	resCount, err := r.readArrayLen(rc.flex)
	if err != nil {
		return nil, false, err
	}
	type resReq struct {
		resType int8
		resName string
		ops     []ConfigAlterOp
	}
	reqs := make([]resReq, 0, safeCap(resCount, r.remaining()))
	for i := 0; i < resCount; i++ {
		rt, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		rn, err := r.readFlexString(rc.flex)
		if err != nil {
			return nil, false, err
		}
		cc, err := r.readArrayLen(rc.flex)
		if err != nil {
			return nil, false, err
		}
		ops := make([]ConfigAlterOp, 0, safeCap(cc, r.remaining()))
		for j := 0; j < cc; j++ {
			k, err := r.readFlexString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			opType, err := r.readInt8()
			if err != nil {
				return nil, false, err
			}
			v, isNull, err := r.readFlexNullableString(rc.flex)
			if err != nil {
				return nil, false, err
			}
			if err := r.skipFlexTags(rc.flex); err != nil {
				return nil, false, err
			}
			var vp *string
			if !isNull {
				val := v
				vp = &val
			}
			ops = append(ops, ConfigAlterOp{Name: k, Op: opType, Value: vp})
		}
		if err := r.skipFlexTags(rc.flex); err != nil {
			return nil, false, err
		}
		reqs = append(reqs, resReq{resType: rt, resName: rn, ops: ops})
	}
	validateOnly, err := r.readBool()
	if err != nil {
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeArrayLen(rc.flex, len(reqs))
	mutated := false
	for _, req := range reqs {
		var code int16
		var errMsg *string
		switch req.resType {
		case configResourceTopic:
			c, cerr := s.logs.IncrementalAlterTopicConfigs(req.resName, req.ops, validateOnly)
			code = c
			if cerr != nil {
				m := cerr.Error()
				errMsg = &m
			} else if !validateOnly {
				mutated = true
			}
		case configResourceBroker:
			if req.resName != "" && req.resName != strconv.Itoa(int(brokerNodeID)) {
				code = ErrBrokerNotAvailable
				errMsg = strPtr(fmt.Sprintf("unknown broker %q", req.resName))
			} else {
				c, cerr := s.logs.IncrementalAlterBrokerConfigs(req.ops, validateOnly)
				code = c
				if cerr != nil {
					m := cerr.Error()
					errMsg = &m
				}
			}
		default:
			code = ErrInvalidRequest
			errMsg = strPtr(fmt.Sprintf("unsupported config resource type %d", req.resType))
		}
		w.writeInt16(code)
		w.writeFlexNullableString(rc.flex, errMsg)
		w.writeInt8(req.resType)
		w.writeFlexString(rc.flex, req.resName)
		w.writeFlexTags(rc.flex)
	}
	w.writeFlexTags(rc.flex)
	if mutated {
		s.logs.EnforceTimeRetention(time.Now())
	}
	return w.bytes(), true, nil
}

// --- 60: DescribeCluster (v0-v1, flex >= 0) ---

func (s *Service) handleDescribeCluster(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, err := r.readBool(); err != nil { // include_cluster_authorized_operations
		return nil, false, err
	}
	endpointType := int8(1) // 1 = brokers
	if rc.apiVersion >= 1 {
		et, err := r.readInt8()
		if err != nil {
			return nil, false, err
		}
		if et > 0 {
			endpointType = et
		}
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}

	w := beginResponse(rc, 256)
	w.writeInt32(0) // throttle_time_ms
	w.writeInt16(ErrNone)
	w.writeFlexNullableString(rc.flex, nil) // error_message
	if rc.apiVersion >= 1 {
		w.writeInt8(endpointType)
	}
	w.writeFlexString(rc.flex, brokerClusterID)
	w.writeInt32(brokerNodeID) // controller_id (matches single embedded broker)
	w.writeArrayLen(rc.flex, 1)
	w.writeInt32(brokerNodeID)
	w.writeFlexString(rc.flex, s.advertisedHost())
	w.writeInt32(int32(s.opts.Port))
	w.writeFlexNullableString(rc.flex, nil) // rack
	w.writeFlexTags(rc.flex)
	w.writeInt32(-2147483648) // cluster_authorized_operations
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}

// --- 17: SaslHandshake (v0-v1, permissive dev mode) ---

func (s *Service) handleSaslHandshake(rc requestContext, r *wireReader) ([]byte, bool, error) {
	mech, err := r.readString()
	if err != nil {
		return nil, false, err
	}
	mechs := []string{"PLAIN", "OAUTHBEARER"}
	if mech != "" {
		found := false
		for _, m := range mechs {
			if m == mech {
				found = true
				break
			}
		}
		if !found {
			mechs = append([]string{mech}, mechs...)
		}
	}
	// MidBox dev mode enforces no authentication: accept any requested SASL mechanism.
	w := beginResponse(rc, 64)
	w.writeInt16(ErrNone)
	w.writeArrayLen(false, len(mechs))
	for _, m := range mechs {
		w.writeString(m)
	}
	return w.bytes(), true, nil
}

// --- 36: SaslAuthenticate (v0-v2, permissive dev mode) ---

func (s *Service) handleSaslAuthenticate(rc requestContext, r *wireReader) ([]byte, bool, error) {
	if _, err := r.readFlexBytes(rc.flex); err != nil { // auth_bytes (ignored)
		return nil, false, err
	}
	if err := r.skipFlexTags(rc.flex); err != nil {
		return nil, false, err
	}
	// MidBox dev mode enforces no authentication: ignore credentials and succeed.
	w := beginResponse(rc, 64)
	w.writeInt16(ErrNone)
	w.writeFlexNullableString(rc.flex, nil) // error_message
	w.writeFlexBytes(rc.flex, []byte{})     // auth_bytes (non-null empty)
	if rc.apiVersion >= 1 {
		w.writeInt64(0) // session_lifetime_ms
	}
	w.writeFlexTags(rc.flex)
	return w.bytes(), true, nil
}
