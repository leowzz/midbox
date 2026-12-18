package kafka

import (
	"sort"
)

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
