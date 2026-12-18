package redis

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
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
