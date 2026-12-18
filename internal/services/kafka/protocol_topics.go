package kafka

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
