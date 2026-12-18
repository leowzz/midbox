package kafka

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
