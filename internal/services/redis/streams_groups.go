package redis

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// XGROUP CREATE key group id|$ [MKSTREAM]
// XGROUP DESTROY key group
// XGROUP SETID key group id|$
func (s *Store) cmdXGroup(ctx execContext, args []string) Reply {
	if len(args) < 1 {
		return wrongArgs("xgroup")
	}
	sub := strings.ToUpper(args[0])
	switch sub {
	case "CREATE":
		if len(args) < 4 || len(args) > 5 {
			return wrongArgs("xgroup|create")
		}
		key, group, idRaw := args[1], args[2], args[3]
		mkstream := false
		if len(args) == 5 {
			if !strings.EqualFold(args[4], "MKSTREAM") {
				return ErrorReply("ERR syntax error")
			}
			mkstream = true
		}
		var explicitID streamID
		if idRaw != "$" {
			id, err := parseStreamID(idRaw, 0)
			if err != nil {
				return ErrorReply(err.Error())
			}
			explicitID = id
		}

		now := time.Now().UnixMilli()
		s.mu.Lock()
		db := s.dbLocked(ctx.db)
		e, ok := s.getValidLocked(db, key, now)
		if !ok {
			if !mkstream {
				s.mu.Unlock()
				return ErrorReply("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
			}
			e = &entry{kind: kindStream, streamVal: newStreamValue()}
			db.data[key] = e
		} else if e.kind != kindStream {
			s.mu.Unlock()
			return replyWrong
		}
		st := e.streamVal
		if _, exists := st.groups[group]; exists {
			s.mu.Unlock()
			return ErrorReply("BUSYGROUP Consumer Group name already exists")
		}
		lastID := explicitID
		if idRaw == "$" {
			lastID = st.lastID
		}
		st.groups[group] = newStreamGroup(group, lastID)
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, []string{"XGROUP", "CREATE", key, group, lastID.String(), "MKSTREAM"})
		s.mu.Unlock()

		return replyOK

	case "DESTROY":
		if len(args) != 3 {
			return wrongArgs("xgroup|destroy")
		}
		key, group := args[1], args[2]
		now := time.Now().UnixMilli()
		s.mu.Lock()
		db := s.dbLocked(ctx.db)
		e, ok := s.getValidLocked(db, key, now)
		if !ok {
			s.mu.Unlock()
			return replyZero
		}
		if e.kind != kindStream {
			s.mu.Unlock()
			return replyWrong
		}
		if _, exists := e.streamVal.groups[group]; !exists {
			s.mu.Unlock()
			return replyZero
		}
		delete(e.streamVal.groups, group)
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, []string{"XGROUP", "DESTROY", key, group})
		s.mu.Unlock()

		return replyOne

	case "SETID":
		if len(args) != 4 {
			return wrongArgs("xgroup|setid")
		}
		key, group, idRaw := args[1], args[2], args[3]
		var explicitID streamID
		if idRaw != "$" {
			id, err := parseStreamID(idRaw, 0)
			if err != nil {
				return ErrorReply(err.Error())
			}
			explicitID = id
		}
		now := time.Now().UnixMilli()
		s.mu.Lock()
		db := s.dbLocked(ctx.db)
		e, ok := s.getValidLocked(db, key, now)
		if !ok {
			s.mu.Unlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
		}
		if e.kind != kindStream {
			s.mu.Unlock()
			return replyWrong
		}
		grp, exists := e.streamVal.groups[group]
		if !exists {
			s.mu.Unlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
		}
		lastID := explicitID
		if idRaw == "$" {
			lastID = e.streamVal.lastID
		}
		grp.lastDeliveredID = lastID
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, []string{"XGROUP", "SETID", key, group, lastID.String()})
		s.mu.Unlock()

		return replyOK

	default:
		return ErrorReply(fmt.Sprintf("ERR unknown subcommand '%s'", args[0]))
	}
}

type xreadGroupParsed struct {
	group    string
	consumer string
	count    int
	hasBlock bool
	blockMs  int64
	noack    bool
	keys     []string
	rawIDs   []string
	allNew   bool // true if every id is ">"
}

func parseXReadGroupArgs(args []string) (xreadGroupParsed, error) {
	var p xreadGroupParsed
	p.count = -1
	if len(args) < 6 || !strings.EqualFold(args[0], "GROUP") {
		return p, errors.New("ERR syntax error")
	}
	p.group = args[1]
	p.consumer = args[2]
	idx := 3
	for idx < len(args) {
		up := strings.ToUpper(args[idx])
		switch up {
		case "COUNT":
			if idx+1 >= len(args) {
				return p, errors.New("ERR syntax error")
			}
			c, err := strconv.Atoi(args[idx+1])
			if err != nil || c < 0 {
				return p, errors.New("ERR value is not an integer or out of range")
			}
			p.count = c
			idx += 2
		case "BLOCK":
			if idx+1 >= len(args) {
				return p, errors.New("ERR syntax error")
			}
			ms, err := strconv.ParseInt(args[idx+1], 10, 64)
			if err != nil || ms < 0 {
				return p, errors.New("ERR timeout is not an integer or out of range")
			}
			p.hasBlock = true
			p.blockMs = ms
			idx += 2
		case "NOACK":
			p.noack = true
			idx++
		case "STREAMS":
			idx++
			rem := args[idx:]
			if len(rem) < 2 || len(rem)%2 != 0 {
				return p, errors.New("ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified.")
			}
			half := len(rem) / 2
			p.keys = rem[:half]
			p.rawIDs = rem[half:]
			p.allNew = true
			for _, raw := range p.rawIDs {
				if raw != ">" {
					p.allNew = false
					if _, err := parseStreamID(raw, 0); err != nil {
						return p, err
					}
				}
			}
			return p, nil
		default:
			return p, errors.New("ERR syntax error")
		}
	}
	return p, errors.New("ERR syntax error")
}

func (s *Store) tryXReadGroupLocked(ctx execContext, p xreadGroupParsed) (Reply, bool) {
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)

	// Validate all streams & groups exist first.
	streams := make([]*streamValue, len(p.keys))
	groups := make([]*streamGroup, len(p.keys))
	for i, key := range p.keys {
		e, ok := s.getValidLocked(db, key, now)
		if !ok {
			s.mu.Unlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s' in XREADGROUP with GROUP option", key, p.group)), true
		}
		if e.kind != kindStream {
			s.mu.Unlock()
			return replyWrong, true
		}
		grp, ok := e.streamVal.groups[p.group]
		if !ok {
			s.mu.Unlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s' in XREADGROUP with GROUP option", key, p.group)), true
		}
		streams[i] = e.streamVal
		groups[i] = grp
	}

	var results []Reply
	type aofRec struct {
		key   string
		count int
	}
	var aofRecs []aofRec

	for i, key := range p.keys {
		st := streams[i]
		grp := groups[i]
		rawID := p.rawIDs[i]

		if rawID == ">" {
			idx := sort.Search(len(st.entries), func(j int) bool {
				return st.entries[j].id.Compare(grp.lastDeliveredID) > 0
			})
			if idx >= len(st.entries) || p.count == 0 {
				continue
			}
			end := len(st.entries)
			if p.count > 0 && idx+p.count < end {
				end = idx + p.count
			}
			delivered := st.entries[idx:end]
			if _, ok := grp.consumers[p.consumer]; !ok {
				grp.consumers[p.consumer] = make(map[streamID]struct{})
			}
			for _, se := range delivered {
				grp.lastDeliveredID = se.id
				if !p.noack {
					grp.pel[se.id] = &pelEntry{
						id:            se.id,
						consumer:      p.consumer,
						deliveryTime:  now,
						deliveryCount: 1,
					}
					grp.consumers[p.consumer][se.id] = struct{}{}
				}
			}
			s.touchKeyLocked(db, key)
			aofRecs = append(aofRecs, aofRec{key: key, count: len(delivered)})
			results = append(results, ArrayReply([]Reply{
				BulkString(key),
				formatStreamEntries(delivered),
			}))
		} else {
			// Re-read pending messages for this consumer with id > afterID
			afterID, _ := parseStreamID(rawID, 0)
			cPel := grp.consumers[p.consumer]
			ids := make([]streamID, 0, len(cPel))
			for id := range cPel {
				if id.Compare(afterID) > 0 {
					ids = append(ids, id)
				}
			}
			sort.Slice(ids, func(a, b int) bool {
				return ids[a].Compare(ids[b]) < 0
			})
			if p.count == 0 {
				ids = nil
			} else if p.count > 0 && len(ids) > p.count {
				ids = ids[:p.count]
			}
			entryReplies := make([]Reply, 0, len(ids))
			for _, id := range ids {
				if pe, ok := grp.pel[id]; ok {
					pe.deliveryCount++
					pe.deliveryTime = now
				}
				if se, ok := st.findEntry(id); ok {
					entryReplies = append(entryReplies, formatStreamEntry(se))
				} else {
					entryReplies = append(entryReplies, ArrayReply([]Reply{
						BulkString(id.String()),
						NullArray(),
					}))
				}
			}
			results = append(results, ArrayReply([]Reply{
				BulkString(key),
				ArrayReply(entryReplies),
			}))
		}
	}
	for _, rec := range aofRecs {
		cmd := []string{"XREADGROUP", "GROUP", p.group, p.consumer, "COUNT", strconv.Itoa(rec.count)}
		if p.noack {
			cmd = append(cmd, "NOACK")
		}
		cmd = append(cmd, "STREAMS", rec.key, ">")
		s.recordAOF(ctx, cmd)
	}
	s.mu.Unlock()

	if len(results) == 0 {
		return NullArray(), false
	}
	return ArrayReply(results), true
}

func (s *Store) cmdXReadGroup(ctx execContext, args []string) Reply {
	p, err := parseXReadGroupArgs(args)
	if err != nil {
		return ErrorReply(err.Error())
	}
	rep, ok := s.tryXReadGroupLocked(ctx, p)
	if !ok {
		return NullArray()
	}
	return rep
}

func (s *Store) cmdXReadGroupBlocking(waitCtx context.Context, ctx execContext, args []string) Reply {
	p, err := parseXReadGroupArgs(args)
	if err != nil {
		return ErrorReply(err.Error())
	}

	s.execMu.RLock()
	rep, ok := s.tryXReadGroupLocked(ctx, p)
	s.execMu.RUnlock()
	if ok || !p.hasBlock || !p.allNew {
		return rep
	}

	notifyCh := make(chan struct{}, 1)
	s.registerStreamWaiter(ctx.db, p.keys, notifyCh)
	defer s.unregisterStreamWaiter(ctx.db, p.keys, notifyCh)

	var timer *time.Timer
	var timerCh <-chan time.Time
	if p.blockMs > 0 {
		timer = time.NewTimer(time.Duration(p.blockMs) * time.Millisecond)
		defer timer.Stop()
		timerCh = timer.C
	}

	for {
		s.execMu.RLock()
		rep, ok := s.tryXReadGroupLocked(ctx, p)
		s.execMu.RUnlock()
		if ok {
			return rep
		}
		select {
		case <-notifyCh:
		case <-timerCh:
			return NullArray()
		case <-waitCtx.Done():
			return NullArray()
		case <-s.stopCh:
			return NullArray()
		}
	}
}

func (s *Store) cmdXAck(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("xack")
	}
	key, group := args[0], args[1]
	ids := make([]streamID, len(args)-2)
	for i, raw := range args[2:] {
		id, err := parseStreamID(raw, 0)
		if err != nil {
			return ErrorReply(err.Error())
		}
		ids[i] = id
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if e.kind != kindStream {
		s.mu.Unlock()
		return replyWrong
	}
	grp, exists := e.streamVal.groups[group]
	if !exists {
		s.mu.Unlock()
		return replyZero
	}

	var acked int64
	var ackedIDs []string
	for _, id := range ids {
		if pe, ok := grp.pel[id]; ok {
			delete(grp.pel, id)
			if cMap, ok := grp.consumers[pe.consumer]; ok {
				delete(cMap, id)
			}
			acked++
			ackedIDs = append(ackedIDs, id.String())
		}
	}
	if acked > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"XACK", key, group}, ackedIDs...))
	}
	s.mu.Unlock()

	return IntReply(acked)
}

// XPENDING key group [[IDLE min-idle-time] start end count [consumer]]
func (s *Store) cmdXPending(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("xpending")
	}
	key, group := args[0], args[1]
	now := time.Now().UnixMilli()

	// Summary form
	if len(args) == 2 {
		s.mu.RLock()
		db := s.dbLocked(ctx.db)
		e, ok := db.data[key]
		if !ok || (e.expireAt > 0 && now >= e.expireAt) {
			s.mu.RUnlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
		}
		if e.kind != kindStream {
			s.mu.RUnlock()
			return replyWrong
		}
		grp, exists := e.streamVal.groups[group]
		if !exists {
			s.mu.RUnlock()
			return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
		}

		total := int64(len(grp.pel))
		if total == 0 {
			s.mu.RUnlock()
			return ArrayReply([]Reply{
				replyZero,
				NullBulk(),
				NullBulk(),
				ArrayReply([]Reply{}),
			})
		}

		var minID, maxID streamID
		first := true
		consumerCounts := make(map[string]int64)
		for id, pe := range grp.pel {
			if first {
				minID, maxID = id, id
				first = false
			} else {
				if id.Compare(minID) < 0 {
					minID = id
				}
				if id.Compare(maxID) > 0 {
					maxID = id
				}
			}
			consumerCounts[pe.consumer]++
		}
		s.mu.RUnlock()

		names := make([]string, 0, len(consumerCounts))
		for c := range consumerCounts {
			names = append(names, c)
		}
		sort.Strings(names)
		consumersRep := make([]Reply, 0, len(names))
		for _, c := range names {
			consumersRep = append(consumersRep, ArrayReply([]Reply{
				BulkString(c),
				BulkString(strconv.FormatInt(consumerCounts[c], 10)),
			}))
		}
		return ArrayReply([]Reply{
			IntReply(total),
			BulkString(minID.String()),
			BulkString(maxID.String()),
			ArrayReply(consumersRep),
		})
	}

	// Detailed form: [[IDLE min-idle-time] start end count [consumer]]
	idx := 2
	var minIdle int64
	hasIdle := false
	if idx < len(args) && strings.EqualFold(args[idx], "IDLE") {
		if idx+1 >= len(args) {
			return ErrorReply("ERR syntax error")
		}
		v, err := strconv.ParseInt(args[idx+1], 10, 64)
		if err != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		minIdle = v
		hasIdle = true
		idx += 2
	}
	rem := args[idx:]
	if len(rem) < 3 || len(rem) > 4 {
		return ErrorReply("ERR syntax error")
	}
	startID, startEx, err := parseStreamRangeBound(rem[0], false)
	if err != nil {
		return ErrorReply(err.Error())
	}
	endID, endEx, err := parseStreamRangeBound(rem[1], true)
	if err != nil {
		return ErrorReply(err.Error())
	}
	count, err := strconv.Atoi(rem[2])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	filterConsumer := ""
	if len(rem) == 4 {
		filterConsumer = rem[3]
	}

	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
	}
	if e.kind != kindStream {
		s.mu.RUnlock()
		return replyWrong
	}
	grp, exists := e.streamVal.groups[group]
	if !exists {
		s.mu.RUnlock()
		return ErrorReply(fmt.Sprintf("NOGROUP No such key '%s' or consumer group '%s'", key, group))
	}

	matched := make([]pelEntry, 0, len(grp.pel))
	for _, pe := range grp.pel {
		if filterConsumer != "" && pe.consumer != filterConsumer {
			continue
		}
		cStart := pe.id.Compare(startID)
		if cStart < 0 || (startEx && cStart == 0) {
			continue
		}
		cEnd := pe.id.Compare(endID)
		if cEnd > 0 || (endEx && cEnd == 0) {
			continue
		}
		idle := now - pe.deliveryTime
		if idle < 0 {
			idle = 0
		}
		if hasIdle && idle < minIdle {
			continue
		}
		matched = append(matched, *pe)
	}
	s.mu.RUnlock()

	sort.Slice(matched, func(a, b int) bool {
		return matched[a].id.Compare(matched[b].id) < 0
	})
	if count <= 0 {
		return ArrayReply([]Reply{})
	}
	if len(matched) > count {
		matched = matched[:count]
	}
	out := make([]Reply, len(matched))
	for i, pe := range matched {
		idle := now - pe.deliveryTime
		if idle < 0 {
			idle = 0
		}
		out[i] = ArrayReply([]Reply{
			BulkString(pe.id.String()),
			BulkString(pe.consumer),
			IntReply(idle),
			IntReply(pe.deliveryCount),
		})
	}
	return ArrayReply(out)
}
