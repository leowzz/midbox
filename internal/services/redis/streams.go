package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

type streamID struct {
	ms  uint64
	seq uint64
}

func (id streamID) String() string {
	return strconv.FormatUint(id.ms, 10) + "-" + strconv.FormatUint(id.seq, 10)
}

func (id streamID) Compare(other streamID) int {
	if id.ms < other.ms {
		return -1
	}
	if id.ms > other.ms {
		return 1
	}
	if id.seq < other.seq {
		return -1
	}
	if id.seq > other.seq {
		return 1
	}
	return 0
}

type streamEntry struct {
	id     streamID
	fields []string // ordered field, value pairs
}

type pelEntry struct {
	id            streamID
	consumer      string
	deliveryTime  int64 // unix milliseconds
	deliveryCount int64
}

type streamGroup struct {
	name            string
	lastDeliveredID streamID
	pel             map[streamID]*pelEntry
	consumers       map[string]map[streamID]struct{}
}

func newStreamGroup(name string, lastID streamID) *streamGroup {
	return &streamGroup{
		name:            name,
		lastDeliveredID: lastID,
		pel:             make(map[streamID]*pelEntry),
		consumers:       make(map[string]map[streamID]struct{}),
	}
}

func (g *streamGroup) clone() *streamGroup {
	cp := &streamGroup{
		name:            g.name,
		lastDeliveredID: g.lastDeliveredID,
		pel:             make(map[streamID]*pelEntry, len(g.pel)),
		consumers:       make(map[string]map[streamID]struct{}, len(g.consumers)),
	}
	for id, pe := range g.pel {
		peCopy := *pe
		cp.pel[id] = &peCopy
	}
	for name, ids := range g.consumers {
		idMap := make(map[streamID]struct{}, len(ids))
		for id := range ids {
			idMap[id] = struct{}{}
		}
		cp.consumers[name] = idMap
	}
	return cp
}

type streamValue struct {
	entries []streamEntry
	lastID  streamID
	groups  map[string]*streamGroup
}

func newStreamValue() *streamValue {
	return &streamValue{
		groups: make(map[string]*streamGroup),
	}
}

func (st *streamValue) clone() *streamValue {
	cp := &streamValue{
		entries: make([]streamEntry, len(st.entries)),
		lastID:  st.lastID,
		groups:  make(map[string]*streamGroup, len(st.groups)),
	}
	for i, e := range st.entries {
		fcp := make([]string, len(e.fields))
		copy(fcp, e.fields)
		cp.entries[i] = streamEntry{id: e.id, fields: fcp}
	}
	for name, g := range st.groups {
		cp.groups[name] = g.clone()
	}
	return cp
}

func (st *streamValue) findEntry(id streamID) (streamEntry, bool) {
	idx := sort.Search(len(st.entries), func(i int) bool {
		return st.entries[i].id.Compare(id) >= 0
	})
	if idx < len(st.entries) && st.entries[idx].id == id {
		return st.entries[idx], true
	}
	return streamEntry{}, false
}

func (st *streamValue) trimMaxLen(maxLen int) int64 {
	if maxLen < 0 {
		maxLen = 0
	}
	if len(st.entries) <= maxLen {
		return 0
	}
	removed := len(st.entries) - maxLen
	next := make([]streamEntry, maxLen)
	copy(next, st.entries[removed:])
	st.entries = next
	return int64(removed)
}

func (st *streamValue) trimMinID(minID streamID) int64 {
	idx := sort.Search(len(st.entries), func(i int) bool {
		return st.entries[i].id.Compare(minID) >= 0
	})
	if idx == 0 {
		return 0
	}
	rem := len(st.entries) - idx
	next := make([]streamEntry, rem)
	copy(next, st.entries[idx:])
	st.entries = next
	return int64(idx)
}

var errInvalidStreamID = errors.New("ERR Invalid stream ID specified as stream command argument")

func parseStreamID(raw string, defaultSeq uint64) (streamID, error) {
	if raw == "" {
		return streamID{}, errInvalidStreamID
	}
	if dash := strings.IndexByte(raw, '-'); dash >= 0 {
		msStr := raw[:dash]
		seqStr := raw[dash+1:]
		if msStr == "" || seqStr == "" {
			return streamID{}, errInvalidStreamID
		}
		ms, err1 := strconv.ParseUint(msStr, 10, 64)
		seq, err2 := strconv.ParseUint(seqStr, 10, 64)
		if err1 != nil || err2 != nil {
			return streamID{}, errInvalidStreamID
		}
		return streamID{ms: ms, seq: seq}, nil
	}
	ms, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	return streamID{ms: ms, seq: defaultSeq}, nil
}

func parseStreamRangeBound(raw string, isEnd bool) (streamID, bool, error) {
	if raw == "-" {
		return streamID{0, 0}, false, nil
	}
	if raw == "+" {
		return streamID{math.MaxUint64, math.MaxUint64}, false, nil
	}
	exclusive := false
	if len(raw) > 0 && raw[0] == '(' {
		exclusive = true
		raw = raw[1:]
	}
	defSeq := uint64(0)
	if isEnd {
		defSeq = math.MaxUint64
	}
	id, err := parseStreamID(raw, defSeq)
	if err != nil {
		return streamID{}, false, err
	}
	return id, exclusive, nil
}

func formatStreamEntry(se streamEntry) Reply {
	fields := make([]Reply, len(se.fields))
	for i, f := range se.fields {
		fields[i] = BulkString(f)
	}
	return ArrayReply([]Reply{
		BulkString(se.id.String()),
		ArrayReply(fields),
	})
}

func formatStreamEntries(entries []streamEntry) Reply {
	out := make([]Reply, len(entries))
	for i, se := range entries {
		out[i] = formatStreamEntry(se)
	}
	return ArrayReply(out)
}

type trimSpec struct {
	mode   string // "" | "MAXLEN" | "MINID"
	maxLen int
	minID  streamID
}

func parseTrimOpts(args []string) (spec trimSpec, consumed int, err error) {
	if len(args) == 0 {
		return trimSpec{}, 0, errors.New("ERR syntax error")
	}
	mode := strings.ToUpper(args[0])
	if mode != "MAXLEN" && mode != "MINID" {
		return trimSpec{}, 0, errors.New("ERR syntax error")
	}
	idx := 1
	if idx < len(args) && (args[idx] == "=" || args[idx] == "~") {
		idx++
	}
	if idx >= len(args) {
		return trimSpec{}, 0, errors.New("ERR syntax error")
	}
	spec.mode = mode
	if mode == "MAXLEN" {
		n, err := strconv.Atoi(args[idx])
		if err != nil || n < 0 {
			return trimSpec{}, 0, errors.New("ERR The MAXLEN argument must be >= 0.")
		}
		spec.maxLen = n
	} else {
		id, err := parseStreamID(args[idx], 0)
		if err != nil {
			return trimSpec{}, 0, err
		}
		spec.minID = id
	}
	idx++
	// Optional LIMIT count (accepted for compatibility)
	if idx < len(args) && strings.EqualFold(args[idx], "LIMIT") {
		if idx+1 >= len(args) {
			return trimSpec{}, 0, errors.New("ERR syntax error")
		}
		if lim, err := strconv.Atoi(args[idx+1]); err != nil || lim < 0 {
			return trimSpec{}, 0, errors.New("ERR The LIMIT argument must be >= 0.")
		}
		idx += 2
	}
	return spec, idx, nil
}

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
	s.mu.Unlock()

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
	}
	s.mu.Unlock()

	if removed > 0 {
		s.recordAOF(ctx, append([]string{"XDEL"}, args...))
	}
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
	}
	s.mu.Unlock()

	if removed > 0 {
		if trim.mode == "MAXLEN" {
			s.recordAOF(ctx, []string{"XTRIM", key, "MAXLEN", "=", strconv.Itoa(trim.maxLen)})
		} else {
			s.recordAOF(ctx, []string{"XTRIM", key, "MINID", "=", trim.minID.String()})
		}
	}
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
		s.mu.Unlock()

		s.recordAOF(ctx, []string{"XGROUP", "CREATE", key, group, lastID.String(), "MKSTREAM"})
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
		s.mu.Unlock()

		s.recordAOF(ctx, []string{"XGROUP", "DESTROY", key, group})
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
		s.mu.Unlock()

		s.recordAOF(ctx, []string{"XGROUP", "SETID", key, group, lastID.String()})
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
	s.mu.Unlock()

	for _, rec := range aofRecs {
		cmd := []string{"XREADGROUP", "GROUP", p.group, p.consumer, "COUNT", strconv.Itoa(rec.count)}
		if p.noack {
			cmd = append(cmd, "NOACK")
		}
		cmd = append(cmd, "STREAMS", rec.key, ">")
		s.recordAOF(ctx, cmd)
	}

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
	}
	s.mu.Unlock()

	if acked > 0 {
		s.recordAOF(ctx, append([]string{"XACK", key, group}, ackedIDs...))
	}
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

func isBlockingStreamCmd(args []string) bool {
	if len(args) < 4 {
		return false
	}
	cmd := strings.ToUpper(args[0])
	if cmd != "XREAD" && cmd != "XREADGROUP" {
		return false
	}
	for i := 1; i < len(args); i++ {
		up := strings.ToUpper(args[i])
		if up == "STREAMS" {
			return false
		}
		if up == "BLOCK" {
			return true
		}
	}
	return false
}
