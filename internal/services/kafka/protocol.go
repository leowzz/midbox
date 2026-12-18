package kafka

import (
	"fmt"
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
