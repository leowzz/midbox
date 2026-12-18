package redis

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"
)

// XADD key [NOMKSTREAM] [MAXLEN|MINID [=|~] threshold [LIMIT count]] *|<id> field value [field value ...]
func (s *Store) cmdXAdd(ctx execContext, args []string) Reply {
	if len(args) < 4 {
		return wrongArgs("xadd")
	}
	key := args[0]
	idx := 1
	nomkstream := false
	var trim trimSpec

	for idx < len(args) {
		up := strings.ToUpper(args[idx])
		if up == "NOMKSTREAM" {
			nomkstream = true
			idx++
			continue
		}
		if up == "MAXLEN" || up == "MINID" {
			sp, consumed, err := parseTrimOpts(args[idx:])
			if err != nil {
				return ErrorReply(err.Error())
			}
			trim = sp
			idx += consumed
			continue
		}
		break
	}

	if idx >= len(args) {
		return wrongArgs("xadd")
	}
	idRaw := args[idx]
	idx++
	fieldArgs := args[idx:]
	if len(fieldArgs) < 2 || len(fieldArgs)%2 != 0 {
		return wrongArgs("xadd")
	}

	// Pre-validate ID syntax before acquiring lock.
	autoFull := idRaw == "*"
	autoSeq := false
	var autoSeqMS uint64
	var explicitID streamID
	if !autoFull {
		if strings.HasSuffix(idRaw, "-*") {
			ms, err := strconv.ParseUint(strings.TrimSuffix(idRaw, "-*"), 10, 64)
			if err != nil {
				return ErrorReply(errInvalidStreamID.Error())
			}
			autoSeq = true
			autoSeqMS = ms
		} else {
			id, err := parseStreamID(idRaw, 0)
			if err != nil {
				return ErrorReply(err.Error())
			}
			if id.ms == 0 && id.seq == 0 {
				return ErrorReply("ERR The ID specified in XADD must be greater than 0-0")
			}
			explicitID = id
		}
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		if nomkstream {
			s.mu.Unlock()
			return NullBulk()
		}
		e = &entry{kind: kindStream, streamVal: newStreamValue()}
		db.data[key] = e
	} else if e.kind != kindStream {
		s.mu.Unlock()
		return replyWrong
	}

	st := e.streamVal
	var id streamID
	switch {
	case autoFull:
		ms := uint64(now)
		if ms > st.lastID.ms {
			id = streamID{ms: ms, seq: 0}
		} else {
			id = streamID{ms: st.lastID.ms, seq: st.lastID.seq + 1}
		}
	case autoSeq:
		if autoSeqMS < st.lastID.ms {
			s.mu.Unlock()
			return ErrorReply("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
		if autoSeqMS == st.lastID.ms {
			if st.lastID.ms == 0 && st.lastID.seq == 0 && len(st.entries) == 0 {
				id = streamID{ms: 0, seq: 1}
			} else {
				id = streamID{ms: autoSeqMS, seq: st.lastID.seq + 1}
			}
		} else {
			id = streamID{ms: autoSeqMS, seq: 0}
		}
	default:
		if explicitID.Compare(st.lastID) <= 0 {
			s.mu.Unlock()
			return ErrorReply("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
		id = explicitID
	}

	fieldsCopy := make([]string, len(fieldArgs))
	copy(fieldsCopy, fieldArgs)
	st.entries = append(st.entries, streamEntry{id: id, fields: fieldsCopy})
	st.lastID = id

	switch trim.mode {
	case "MAXLEN":
		st.trimMaxLen(trim.maxLen)
	case "MINID":
		st.trimMinID(trim.minID)
	}
	s.touchKeyLocked(db, key)

	aofCmd := make([]string, 0, 6+len(fieldsCopy))
	aofCmd = append(aofCmd, "XADD", key)
	if trim.mode == "MAXLEN" {
		aofCmd = append(aofCmd, "MAXLEN", "=", strconv.Itoa(trim.maxLen))
	} else if trim.mode == "MINID" {
		aofCmd = append(aofCmd, "MINID", "=", trim.minID.String())
	}
	aofCmd = append(aofCmd, id.String())
	aofCmd = append(aofCmd, fieldsCopy...)
	s.recordAOF(ctx, aofCmd)
	s.mu.Unlock()

	s.notifyStreamWaiters(ctx.db, key)

	return BulkString(id.String())
}

func (s *Store) cmdXLen(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("xlen")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindStream {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(len(e.streamVal.entries))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdXDel(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("xdel")
	}
	key := args[0]
	targets := make(map[streamID]struct{}, len(args)-1)
	for _, raw := range args[1:] {
		id, err := parseStreamID(raw, 0)
		if err != nil {
			return ErrorReply(err.Error())
		}
		targets[id] = struct{}{}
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
	st := e.streamVal
	var removed int64
	next := make([]streamEntry, 0, len(st.entries))
	for _, se := range st.entries {
		if _, del := targets[se.id]; del {
			removed++
			continue
		}
		next = append(next, se)
	}
	if removed > 0 {
		st.entries = next
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"XDEL"}, args...))
	}
	s.mu.Unlock()

	return IntReply(removed)
}

func (s *Store) cmdXTrim(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("xtrim")
	}
	key := args[0]
	trim, consumed, err := parseTrimOpts(args[1:])
	if err != nil {
		return ErrorReply(err.Error())
	}
	if 1+consumed != len(args) {
		return ErrorReply("ERR syntax error")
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
	var removed int64
	if trim.mode == "MAXLEN" {
		removed = e.streamVal.trimMaxLen(trim.maxLen)
	} else {
		removed = e.streamVal.trimMinID(trim.minID)
	}
	if removed > 0 {
		s.touchKeyLocked(db, key)
		if trim.mode == "MAXLEN" {
			s.recordAOF(ctx, []string{"XTRIM", key, "MAXLEN", "=", strconv.Itoa(trim.maxLen)})
		} else {
			s.recordAOF(ctx, []string{"XTRIM", key, "MINID", "=", trim.minID.String()})
		}
	}
	s.mu.Unlock()

	return IntReply(removed)
}

// XRANGE key start end [COUNT n] / XREVRANGE key end start [COUNT n]
func (s *Store) cmdXRange(ctx execContext, args []string, rev bool) Reply {
	if len(args) != 3 && len(args) != 5 {
		if rev {
			return wrongArgs("xrevrange")
		}
		return wrongArgs("xrange")
	}
	key := args[0]
	var (
		startRaw, endRaw string
	)
	if !rev {
		startRaw, endRaw = args[1], args[2]
	} else {
		endRaw, startRaw = args[1], args[2]
	}
	startID, startEx, err := parseStreamRangeBound(startRaw, false)
	if err != nil {
		return ErrorReply(err.Error())
	}
	endID, endEx, err := parseStreamRangeBound(endRaw, true)
	if err != nil {
		return ErrorReply(err.Error())
	}
	count := -1
	if len(args) == 5 {
		if !strings.EqualFold(args[3], "COUNT") {
			return ErrorReply("ERR syntax error")
		}
		c, err := strconv.Atoi(args[4])
		if err != nil || c < 0 {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		count = c
	}

	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindStream {
		s.mu.RUnlock()
		return replyWrong
	}
	entries := e.streamVal.entries
	if count == 0 || startID.Compare(endID) > 0 {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}

	inRange := func(id streamID) bool {
		cStart := id.Compare(startID)
		if cStart < 0 || (startEx && cStart == 0) {
			return false
		}
		cEnd := id.Compare(endID)
		if cEnd > 0 || (endEx && cEnd == 0) {
			return false
		}
		return true
	}

	var matched []streamEntry
	if !rev {
		idx := sort.Search(len(entries), func(i int) bool {
			c := entries[i].id.Compare(startID)
			if startEx {
				return c > 0
			}
			return c >= 0
		})
		for i := idx; i < len(entries); i++ {
			if !inRange(entries[i].id) {
				break
			}
			matched = append(matched, entries[i])
			if count > 0 && len(matched) >= count {
				break
			}
		}
	} else {
		// Find rightmost entry <= endID (or < endID if endEx)
		idx := sort.Search(len(entries), func(i int) bool {
			c := entries[i].id.Compare(endID)
			if endEx {
				return c >= 0
			}
			return c > 0
		})
		for i := idx - 1; i >= 0; i-- {
			if !inRange(entries[i].id) {
				break
			}
			matched = append(matched, entries[i])
			if count > 0 && len(matched) >= count {
				break
			}
		}
	}
	s.mu.RUnlock()
	return formatStreamEntries(matched)
}

type xreadParsed struct {
	count    int
	hasBlock bool
	blockMs  int64
	keys     []string
	rawIDs   []string
}

func parseXReadArgs(args []string) (xreadParsed, error) {
	var p xreadParsed
	p.count = -1
	idx := 0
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
		case "STREAMS":
			idx++
			rem := args[idx:]
			if len(rem) < 2 || len(rem)%2 != 0 {
				return p, errors.New("ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.")
			}
			half := len(rem) / 2
			p.keys = rem[:half]
			p.rawIDs = rem[half:]
			return p, nil
		default:
			return p, errors.New("ERR syntax error")
		}
	}
	return p, errors.New("ERR syntax error")
}

func (s *Store) resolveXReadIDs(dbIdx int, keys, rawIDs []string) ([]streamID, *Reply) {
	now := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()
	db := s.dbLocked(dbIdx)
	ids := make([]streamID, len(keys))
	for i, raw := range rawIDs {
		if raw == "$" {
			e, ok := db.data[keys[i]]
			if ok && (e.expireAt == 0 || now < e.expireAt) {
				if e.kind != kindStream {
					r := replyWrong
					return nil, &r
				}
				ids[i] = e.streamVal.lastID
			}
			continue
		}
		id, err := parseStreamID(raw, 0)
		if err != nil {
			r := ErrorReply(err.Error())
			return nil, &r
		}
		ids[i] = id
	}
	return ids, nil
}

func (s *Store) tryXReadLocked(dbIdx int, keys []string, afterIDs []streamID, count int) (Reply, bool) {
	now := time.Now().UnixMilli()
	s.mu.RLock()
	defer s.mu.RUnlock()
	db := s.dbLocked(dbIdx)
	var results []Reply
	for i, key := range keys {
		e, ok := db.data[key]
		if !ok || (e.expireAt > 0 && now >= e.expireAt) {
			continue
		}
		if e.kind != kindStream {
			return replyWrong, true
		}
		entries := e.streamVal.entries
		after := afterIDs[i]
		idx := sort.Search(len(entries), func(j int) bool {
			return entries[j].id.Compare(after) > 0
		})
		if idx >= len(entries) {
			continue
		}
		end := len(entries)
		if count > 0 && idx+count < end {
			end = idx + count
		}
		if count == 0 {
			continue
		}
		results = append(results, ArrayReply([]Reply{
			BulkString(key),
			formatStreamEntries(entries[idx:end]),
		}))
	}
	if len(results) == 0 {
		return NullArray(), false
	}
	return ArrayReply(results), true
}

// cmdXRead runs non-blocking XREAD (used inside MULTI/EXEC or when BLOCK is not set).
func (s *Store) cmdXRead(ctx execContext, args []string) Reply {
	p, err := parseXReadArgs(args)
	if err != nil {
		return ErrorReply(err.Error())
	}
	ids, errRep := s.resolveXReadIDs(ctx.db, p.keys, p.rawIDs)
	if errRep != nil {
		return *errRep
	}
	rep, ok := s.tryXReadLocked(ctx.db, p.keys, ids, p.count)
	if !ok {
		return NullArray()
	}
	return rep
}

// cmdXReadBlocking handles XREAD with optional BLOCK ms without holding execMu while waiting.
func (s *Store) cmdXReadBlocking(waitCtx context.Context, ctx execContext, args []string) Reply {
	p, err := parseXReadArgs(args)
	if err != nil {
		return ErrorReply(err.Error())
	}

	s.execMu.RLock()
	ids, errRep := s.resolveXReadIDs(ctx.db, p.keys, p.rawIDs)
	if errRep != nil {
		s.execMu.RUnlock()
		return *errRep
	}
	rep, ok := s.tryXReadLocked(ctx.db, p.keys, ids, p.count)
	s.execMu.RUnlock()
	if ok || !p.hasBlock {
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
		rep, ok := s.tryXReadLocked(ctx.db, p.keys, ids, p.count)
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
