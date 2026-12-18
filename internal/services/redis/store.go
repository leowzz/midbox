package redis

import (
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
)

type valueKind string

const (
	kindString valueKind = "string"
	kindHash   valueKind = "hash"
	kindList   valueKind = "list"
	kindSet    valueKind = "set"
	kindZSet   valueKind = "zset"
	kindStream valueKind = "stream"
)

type entry struct {
	kind      valueKind
	strVal    string
	hashVal   map[string]string
	listVal   []string
	setVal    map[string]struct{}
	zsetVal   *ZSet
	streamVal *streamValue
	expireAt  int64 // unix milliseconds; 0 means no expiration
}

func cloneEntry(e *entry) *entry {
	cp := &entry{
		kind:     e.kind,
		expireAt: e.expireAt,
	}
	switch e.kind {
	case kindString:
		cp.strVal = e.strVal
	case kindHash:
		cp.hashVal = make(map[string]string, len(e.hashVal))
		for k, v := range e.hashVal {
			cp.hashVal[k] = v
		}
	case kindList:
		cp.listVal = make([]string, len(e.listVal))
		copy(cp.listVal, e.listVal)
	case kindSet:
		cp.setVal = make(map[string]struct{}, len(e.setVal))
		for m := range e.setVal {
			cp.setVal[m] = struct{}{}
		}
	case kindZSet:
		cp.zsetVal = e.zsetVal.Clone()
	case kindStream:
		cp.streamVal = e.streamVal.clone()
	}
	return cp
}

type database struct {
	data        map[string]*entry
	keyVersions map[string]uint64
	flushGen    uint64
}

func newDatabase() *database {
	return &database{
		data:        make(map[string]*entry),
		keyVersions: make(map[string]uint64),
	}
}

type dbKey struct {
	db  int
	key string
}

// Store is the in-memory multi-database Redis engine with lazy + periodic TTL expiration, Pub/Sub, and Lua scripting.
type Store struct {
	execMu   sync.RWMutex // RLock for normal commands, exclusive Lock for atomic Lua scripts & MULTI/EXEC
	mu       sync.RWMutex
	dbs      []*database
	writeSeq uint64
	aof      *aofWriter
	lua      *luaEngine
	logger   *core.ServiceLogger
	configFn func() map[string]string
	stopCh   chan struct{}
	doneCh   chan struct{}

	subMu   sync.RWMutex
	nextSub uint64
	subs    map[string]map[uint64]*subscriber
	psubs   map[string]map[uint64]*subscriber

	waitMu        sync.Mutex
	listWaiters   map[dbKey][]chan struct{}
	streamWaiters map[dbKey][]chan struct{}
}

func newStore(numDBs int, aof *aofWriter) *Store {
	return newStoreWithLuaLimit(numDBs, aof, defaultLuaTimeLimit)
}

func newStoreWithLuaLimit(numDBs int, aof *aofWriter, luaTimeLimit time.Duration) *Store {
	if numDBs <= 0 {
		numDBs = 16
	}
	dbs := make([]*database, numDBs)
	for i := range dbs {
		dbs[i] = newDatabase()
	}
	s := &Store{
		dbs:           dbs,
		aof:           aof,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		subs:          make(map[string]map[uint64]*subscriber),
		psubs:         make(map[string]map[uint64]*subscriber),
		listWaiters:   make(map[dbKey][]chan struct{}),
		streamWaiters: make(map[dbKey][]chan struct{}),
	}
	s.lua = newLuaEngine(s, luaTimeLimit)
	go s.expireLoop()
	return s
}

func (s *Store) Close() {
	if s.lua != nil {
		s.lua.CancelAll()
	}
	close(s.stopCh)
	<-s.doneCh
}

// expireLoop samples keys every 200ms to evict expired entries without blocking traffic.
func (s *Store) expireLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !s.execMu.TryRLock() {
				continue
			}
			now := time.Now().UnixMilli()
			s.mu.Lock()
			for _, db := range s.dbs {
				checked := 0
				for k, e := range db.data {
					if e.expireAt > 0 && now >= e.expireAt {
						delete(db.data, k)
						s.touchKeyLocked(db, k)
					}
					checked++
					if checked >= 64 {
						break
					}
				}
			}
			s.mu.Unlock()
			s.execMu.RUnlock()
		case <-s.stopCh:
			return
		}
	}
}

func (s *Store) dbLocked(idx int) *database {
	if idx < 0 || idx >= len(s.dbs) {
		return s.dbs[0]
	}
	return s.dbs[idx]
}

func (s *Store) touchKeyLocked(db *database, key string) {
	s.writeSeq++
	db.keyVersions[key] = s.writeSeq
}

func (s *Store) getValidLocked(db *database, key string, now int64) (*entry, bool) {
	e, ok := db.data[key]
	if !ok {
		return nil, false
	}
	if e.expireAt > 0 && now >= e.expireAt {
		delete(db.data, key)
		s.touchKeyLocked(db, key)
		return nil, false
	}
	return e, true
}

func (s *Store) TotalKeys() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now().UnixMilli()
	var total int64
	for _, db := range s.dbs {
		for _, e := range db.data {
			if e.expireAt == 0 || now < e.expireAt {
				total++
			}
		}
	}
	return total
}

func (s *Store) DBSize(dbIdx int) int64 {
	keys, _ := s.DBStats(dbIdx)
	return keys
}

// DBStats returns the number of live keys and the number of live keys with a TTL in dbIdx.
func (s *Store) DBStats(dbIdx int) (keys, expires int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now().UnixMilli()
	db := s.dbLocked(dbIdx)
	for _, e := range db.data {
		if e.expireAt == 0 || now < e.expireAt {
			keys++
			if e.expireAt > 0 {
				expires++
			}
		}
	}
	return keys, expires
}

// globMatch implements Redis-compatible glob matching (*, ?, [abc], [^a], \x).
func globMatch(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	return globMatchBytes([]byte(pattern), []byte(s))
}

func globMatchBytes(p, s []byte) bool {
	for len(p) > 0 {
		switch p[0] {
		case '*':
			for len(p) > 1 && p[1] == '*' {
				p = p[1:]
			}
			if len(p) == 1 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if globMatchBytes(p[1:], s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
			p = p[1:]
			s = s[1:]
		case '[':
			if len(s) == 0 {
				return false
			}
			p = p[1:]
			neg := false
			if len(p) > 0 && p[0] == '^' {
				neg = true
				p = p[1:]
			}
			matched := false
			for len(p) > 0 && p[0] != ']' {
				if len(p) >= 3 && p[1] == '-' && p[2] != ']' {
					if s[0] >= p[0] && s[0] <= p[2] {
						matched = true
					}
					p = p[3:]
				} else {
					if s[0] == p[0] {
						matched = true
					}
					p = p[1:]
				}
			}
			if len(p) > 0 && p[0] == ']' {
				p = p[1:]
			}
			if neg {
				matched = !matched
			}
			if !matched {
				return false
			}
			s = s[1:]
		case '\\':
			if len(p) > 1 {
				p = p[1:]
			}
			if len(s) == 0 || p[0] != s[0] {
				return false
			}
			p = p[1:]
			s = s[1:]
		default:
			if len(s) == 0 || p[0] != s[0] {
				return false
			}
			p = p[1:]
			s = s[1:]
		}
	}
	return len(s) == 0
}

func formatFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "inf"
	}
	if math.IsInf(f, -1) {
		return "-inf"
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func parseScoreBound(raw string) (float64, bool, error) {
	exclusive := false
	if len(raw) > 0 && raw[0] == '(' {
		exclusive = true
		raw = raw[1:]
	}
	switch raw {
	case "-inf":
		return math.Inf(-1), exclusive, nil
	case "+inf", "inf":
		return math.Inf(1), exclusive, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) {
		return 0, false, fmt.Errorf("ERR min or max is not a float")
	}
	return v, exclusive, nil
}
