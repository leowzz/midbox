package redis

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"
)

type valueKind string

const (
	kindString valueKind = "string"
	kindHash   valueKind = "hash"
	kindList   valueKind = "list"
	kindSet    valueKind = "set"
	kindZSet   valueKind = "zset"
)

type entry struct {
	kind     valueKind
	strVal   string
	hashVal  map[string]string
	listVal  []string
	setVal   map[string]struct{}
	zsetVal  *ZSet
	expireAt int64 // unix milliseconds; 0 means no expiration
}

type database struct {
	data map[string]*entry
}

func newDatabase() *database {
	return &database{data: make(map[string]*entry)}
}

// PubSubMessage represents one message dispatched to subscribers.
type PubSubMessage struct {
	Channel string
	Payload string
}

type subscriber struct {
	id       uint64
	ch       chan PubSubMessage
	channels map[string]struct{}
}

// Store is the in-memory multi-database Redis engine with lazy + periodic TTL expiration, Pub/Sub, and Lua scripting.
type Store struct {
	execMu  sync.RWMutex // RLock for normal commands, exclusive Lock for atomic Lua script execution
	mu      sync.RWMutex
	dbs     []*database
	aof     *aofWriter
	lua     *luaEngine
	stopCh  chan struct{}
	doneCh  chan struct{}
	subMu   sync.RWMutex
	nextSub uint64
	subs    map[string]map[uint64]*subscriber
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
		dbs:    dbs,
		aof:    aof,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		subs:   make(map[string]map[uint64]*subscriber),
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

func (s *Store) getValidLocked(db *database, key string, now int64) (*entry, bool) {
	e, ok := db.data[key]
	if !ok {
		return nil, false
	}
	if e.expireAt > 0 && now >= e.expireAt {
		delete(db.data, key)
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

// SnapshotCommands serializes all live entries across all DBs into minimal RESP commands for AOF rewrite.
func (s *Store) SnapshotCommands() [][]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now().UnixMilli()
	var cmds [][]string

	for dbIdx, db := range s.dbs {
		if len(db.data) == 0 {
			continue
		}
		var dbCmds [][]string
		for k, e := range db.data {
			if e.expireAt > 0 && now >= e.expireAt {
				continue
			}
			switch e.kind {
			case kindString:
				dbCmds = append(dbCmds, []string{"SET", k, e.strVal})
			case kindHash:
				if len(e.hashVal) > 0 {
					cmd := make([]string, 0, 2+len(e.hashVal)*2)
					cmd = append(cmd, "HSET", k)
					for fk, fv := range e.hashVal {
						cmd = append(cmd, fk, fv)
					}
					dbCmds = append(dbCmds, cmd)
				}
			case kindList:
				if len(e.listVal) > 0 {
					cmd := make([]string, 0, 2+len(e.listVal))
					cmd = append(cmd, "RPUSH", k)
					cmd = append(cmd, e.listVal...)
					dbCmds = append(dbCmds, cmd)
				}
			case kindSet:
				if len(e.setVal) > 0 {
					cmd := make([]string, 0, 2+len(e.setVal))
					cmd = append(cmd, "SADD", k)
					for m := range e.setVal {
						cmd = append(cmd, m)
					}
					dbCmds = append(dbCmds, cmd)
				}
			case kindZSet:
				items := e.zsetVal.All()
				if len(items) > 0 {
					cmd := make([]string, 0, 2+len(items)*2)
					cmd = append(cmd, "ZADD", k)
					for _, it := range items {
						cmd = append(cmd, formatFloat(it.Score), it.Member)
					}
					dbCmds = append(dbCmds, cmd)
				}
			}
			if e.expireAt > 0 {
				dbCmds = append(dbCmds, []string{"PEXPIREAT", k, strconv.FormatInt(e.expireAt, 10)})
			}
		}
		if len(dbCmds) > 0 {
			cmds = append(cmds, []string{"SELECT", strconv.Itoa(dbIdx)})
			cmds = append(cmds, dbCmds...)
		}
	}
	return cmds
}

// KeySummary describes one key for the unified console browser.
type KeySummary struct {
	Key    string `json:"key"`
	Type   string `json:"type"`
	TTL    int64  `json:"ttl"` // seconds; -1 no expiry
	Length int    `json:"length"`
}

// BrowseKeys returns matching keys for console inspection.
func (s *Store) BrowseKeys(dbIdx int, pattern string, limit int) ([]KeySummary, int) {
	if pattern == "" {
		pattern = "*"
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UnixMilli()
	db := s.dbLocked(dbIdx)
	matched := make([]string, 0, len(db.data))
	for k, e := range db.data {
		if e.expireAt > 0 && now >= e.expireAt {
			continue
		}
		if globMatch(pattern, k) {
			matched = append(matched, k)
		}
	}
	sort.Strings(matched)
	total := len(matched)
	if len(matched) > limit {
		matched = matched[:limit]
	}

	out := make([]KeySummary, 0, len(matched))
	for _, k := range matched {
		e := db.data[k]
		ttl := int64(-1)
		if e.expireAt > 0 {
			rem := (e.expireAt - now + 999) / 1000
			if rem < 0 {
				rem = 0
			}
			ttl = rem
		}
		out = append(out, KeySummary{
			Key:    k,
			Type:   string(e.kind),
			TTL:    ttl,
			Length: entryLength(e),
		})
	}
	return out, total
}

// InspectKey returns full structured value details for one key.
func (s *Store) InspectKey(dbIdx int, key string) (map[string]any, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().UnixMilli()
	e, ok := s.getValidLocked(s.dbLocked(dbIdx), key, now)
	if !ok {
		return nil, false
	}
	ttl := int64(-1)
	if e.expireAt > 0 {
		rem := (e.expireAt - now + 999) / 1000
		if rem < 0 {
			rem = 0
		}
		ttl = rem
	}
	var val any
	switch e.kind {
	case kindString:
		val = e.strVal
	case kindHash:
		cp := make(map[string]string, len(e.hashVal))
		for k, v := range e.hashVal {
			cp[k] = v
		}
		val = cp
	case kindList:
		cp := make([]string, len(e.listVal))
		copy(cp, e.listVal)
		val = cp
	case kindSet:
		members := make([]string, 0, len(e.setVal))
		for m := range e.setVal {
			members = append(members, m)
		}
		sort.Strings(members)
		val = members
	case kindZSet:
		val = e.zsetVal.All()
	}
	return map[string]any{
		"key":    key,
		"type":   string(e.kind),
		"ttl":    ttl,
		"length": entryLength(e),
		"value":  val,
	}, true
}

func entryLength(e *entry) int {
	switch e.kind {
	case kindString:
		return len(e.strVal)
	case kindHash:
		return len(e.hashVal)
	case kindList:
		return len(e.listVal)
	case kindSet:
		return len(e.setVal)
	case kindZSet:
		return e.zsetVal.Len()
	default:
		return 0
	}
}

// Pub/Sub helpers.
func (s *Store) newSubscriber() *subscriber {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	s.nextSub++
	return &subscriber{
		id:       s.nextSub,
		ch:       make(chan PubSubMessage, 256),
		channels: make(map[string]struct{}),
	}
}

func (s *Store) subscribe(sub *subscriber, channel string) int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if _, ok := s.subs[channel]; !ok {
		s.subs[channel] = make(map[uint64]*subscriber)
	}
	s.subs[channel][sub.id] = sub
	sub.channels[channel] = struct{}{}
	return len(sub.channels)
}

func (s *Store) unsubscribe(sub *subscriber, channel string) int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if m, ok := s.subs[channel]; ok {
		delete(m, sub.id)
		if len(m) == 0 {
			delete(s.subs, channel)
		}
	}
	delete(sub.channels, channel)
	return len(sub.channels)
}

func (s *Store) unsubscribeAll(sub *subscriber) []string {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	channels := make([]string, 0, len(sub.channels))
	for ch := range sub.channels {
		channels = append(channels, ch)
		if m, ok := s.subs[ch]; ok {
			delete(m, sub.id)
			if len(m) == 0 {
				delete(s.subs, ch)
			}
		}
	}
	clear(sub.channels)
	return channels
}

func (s *Store) publish(channel, payload string) int64 {
	s.subMu.RLock()
	defer s.subMu.RUnlock()
	m, ok := s.subs[channel]
	if !ok {
		return 0
	}
	var count int64
	msg := PubSubMessage{Channel: channel, Payload: payload}
	for _, sub := range m {
		select {
		case sub.ch <- msg:
			count++
		default:
			// Drop if subscriber buffer is saturated to protect publisher throughput.
		}
	}
	return count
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
