package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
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

// PubSubMessage represents one message dispatched to subscribers.
type PubSubMessage struct {
	Pattern string // non-empty for pattern subscriptions ("pmessage")
	Channel string
	Payload string
}

type subscriber struct {
	id       uint64
	ch       chan PubSubMessage
	channels map[string]struct{}
	patterns map[string]struct{}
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

// SnapshotCommands serializes all live entries across all DBs into minimal RESP commands for AOF rewrite.
func (s *Store) SnapshotCommands() [][]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotCommandsLocked()
}

// SnapshotForRewrite atomically starts an AOF rewrite under Store.mu.RLock and captures all live
// commands at that exact boundary. Because every mutating command appends to AOF while holding
// Store.mu.Lock, no write can slip between the snapshot and the rewrite delta buffer.
func (s *Store) SnapshotForRewrite(begin func() error) ([][]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := begin(); err != nil {
		return nil, err
	}
	return s.snapshotCommandsLocked(), nil
}

// StartBackgroundRewrite initiates a non-blocking Snapshot + Delta AOF rewrite in a background goroutine.
// Returns a typed error if AOF is disabled, closed, unavailable, or a rewrite is already in progress.
func (s *Store) StartBackgroundRewrite(onDone func(error)) error {
	return s.startBackgroundRewrite("manual", onDone)
}

func (s *Store) startBackgroundRewrite(trigger string, onDone func(error)) error {
	if s.aof == nil {
		return errAOFUnavailable
	}
	beforeStats := s.aof.Stats()
	start := time.Now()
	cmds, err := s.SnapshotForRewrite(s.aof.BeginRewrite)
	if err != nil {
		return err
	}
	s.logger.Info("aof.rewrite.started", fmt.Sprintf("AOF rewrite started (%s)", trigger), map[string]any{
		"trigger":    trigger,
		"size_bytes": beforeStats.FileSize,
		"base_bytes": beforeStats.BaseSize,
	})
	go func() {
		afterBytes, completed, rerr := s.aof.finishRewriteWithStats(cmds)
		if rerr != nil {
			s.logger.Error("aof.rewrite.failed", fmt.Sprintf("AOF rewrite failed (%s): %v", trigger, rerr), map[string]any{
				"trigger": trigger,
				"err":     rerr.Error(),
			})
		} else if completed {
			s.logger.Info("aof.rewrite.completed", fmt.Sprintf("AOF rewrite completed (%s)", trigger), map[string]any{
				"trigger":      trigger,
				"before_bytes": beforeStats.FileSize,
				"after_bytes":  afterBytes,
				"duration_ms":  time.Since(start).Milliseconds(),
				"keys":         s.TotalKeys(),
			})
		}
		if onDone != nil {
			onDone(rerr)
		}
	}()
	return nil
}

// RewriteAOFSync performs a synchronous Snapshot + Delta AOF rewrite. If a background rewrite
// is already in progress, it safely awaits that rewrite's completion instead of colliding on
// the temp file; because deltas capture every write up to swap time, awaiting guarantees all
// prior writes are included in the compacted AOF.
func (s *Store) RewriteAOFSync(ctx context.Context) error {
	if s.aof == nil {
		return nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		beforeStats := s.aof.Stats()
		start := time.Now()
		cmds, err := s.SnapshotForRewrite(s.aof.BeginRewrite)
		if err == nil {
			s.logger.Info("aof.rewrite.started", "AOF rewrite started (manual)", map[string]any{
				"trigger":    "manual",
				"size_bytes": beforeStats.FileSize,
				"base_bytes": beforeStats.BaseSize,
			})
			afterBytes, completed, rerr := s.aof.finishRewriteWithStats(cmds)
			if rerr != nil {
				s.logger.Error("aof.rewrite.failed", fmt.Sprintf("AOF rewrite failed (manual): %v", rerr), map[string]any{
					"trigger": "manual",
					"err":     rerr.Error(),
				})
			} else if completed {
				s.logger.Info("aof.rewrite.completed", "AOF rewrite completed (manual)", map[string]any{
					"trigger":      "manual",
					"before_bytes": beforeStats.FileSize,
					"after_bytes":  afterBytes,
					"duration_ms":  time.Since(start).Milliseconds(),
					"keys":         s.TotalKeys(),
				})
			}
			return rerr
		}
		if errors.Is(err, errAOFClosed) {
			return nil
		}
		if !errors.Is(err, errAOFRewriteInProgress) {
			return err
		}
		waiter, werr := s.aof.currentRewriteWaiter()
		if errors.Is(werr, errAOFClosed) {
			return nil
		}
		if werr != nil {
			return werr
		}
		if waiter == nil {
			continue
		}
		select {
		case <-waiter.done:
			return waiter.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *Store) snapshotCommandsLocked() [][]string {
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
			case kindStream:
				for _, se := range e.streamVal.entries {
					cmd := make([]string, 0, 3+len(se.fields))
					cmd = append(cmd, "XADD", k, se.id.String())
					cmd = append(cmd, se.fields...)
					dbCmds = append(dbCmds, cmd)
				}
				for _, grp := range e.streamVal.groups {
					dbCmds = append(dbCmds, []string{"XGROUP", "CREATE", k, grp.name, grp.lastDeliveredID.String(), "MKSTREAM"})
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
	e, ok := s.dbLocked(dbIdx).data[key]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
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
	case kindStream:
		items := make([]map[string]any, 0, len(e.streamVal.entries))
		for _, se := range e.streamVal.entries {
			fields := make(map[string]string, len(se.fields)/2)
			for i := 0; i+1 < len(se.fields); i += 2 {
				fields[se.fields[i]] = se.fields[i+1]
			}
			items = append(items, map[string]any{
				"id":     se.id.String(),
				"fields": fields,
			})
		}
		val = items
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
	case kindStream:
		return len(e.streamVal.entries)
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
		patterns: make(map[string]struct{}),
	}
}

func (s *Store) subTotalLocked(sub *subscriber) int {
	return len(sub.channels) + len(sub.patterns)
}

func (s *Store) subscribe(sub *subscriber, channel string) int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if _, ok := s.subs[channel]; !ok {
		s.subs[channel] = make(map[uint64]*subscriber)
	}
	s.subs[channel][sub.id] = sub
	sub.channels[channel] = struct{}{}
	return s.subTotalLocked(sub)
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
	return s.subTotalLocked(sub)
}

func (s *Store) unsubscribeAllChannels(sub *subscriber) ([]string, int) {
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
	return channels, s.subTotalLocked(sub)
}

func (s *Store) psubscribe(sub *subscriber, pattern string) int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if _, ok := s.psubs[pattern]; !ok {
		s.psubs[pattern] = make(map[uint64]*subscriber)
	}
	s.psubs[pattern][sub.id] = sub
	sub.patterns[pattern] = struct{}{}
	return s.subTotalLocked(sub)
}

func (s *Store) punsubscribe(sub *subscriber, pattern string) int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if m, ok := s.psubs[pattern]; ok {
		delete(m, sub.id)
		if len(m) == 0 {
			delete(s.psubs, pattern)
		}
	}
	delete(sub.patterns, pattern)
	return s.subTotalLocked(sub)
}

func (s *Store) punsubscribeAll(sub *subscriber) ([]string, int) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	patterns := make([]string, 0, len(sub.patterns))
	for pat := range sub.patterns {
		patterns = append(patterns, pat)
		if m, ok := s.psubs[pat]; ok {
			delete(m, sub.id)
			if len(m) == 0 {
				delete(s.psubs, pat)
			}
		}
	}
	clear(sub.patterns)
	return patterns, s.subTotalLocked(sub)
}

func (s *Store) unsubscribeEverything(sub *subscriber) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for ch := range sub.channels {
		if m, ok := s.subs[ch]; ok {
			delete(m, sub.id)
			if len(m) == 0 {
				delete(s.subs, ch)
			}
		}
	}
	clear(sub.channels)
	for pat := range sub.patterns {
		if m, ok := s.psubs[pat]; ok {
			delete(m, sub.id)
			if len(m) == 0 {
				delete(s.psubs, pat)
			}
		}
	}
	clear(sub.patterns)
}

func (s *Store) numPat() int64 {
	s.subMu.RLock()
	defer s.subMu.RUnlock()
	var total int64
	for _, m := range s.psubs {
		total += int64(len(m))
	}
	return total
}

func (s *Store) publish(channel, payload string) int64 {
	s.subMu.RLock()
	defer s.subMu.RUnlock()
	var count int64
	if m, ok := s.subs[channel]; ok {
		msg := PubSubMessage{Channel: channel, Payload: payload}
		for _, sub := range m {
			select {
			case sub.ch <- msg:
				count++
			default:
				// Drop if subscriber buffer is saturated to protect publisher throughput.
			}
		}
	}
	for pat, m := range s.psubs {
		if !globMatch(pat, channel) {
			continue
		}
		msg := PubSubMessage{Pattern: pat, Channel: channel, Payload: payload}
		for _, sub := range m {
			select {
			case sub.ch <- msg:
				count++
			default:
			}
		}
	}
	return count
}

// --- Zero-polling blocking waiters (List & Stream) ---

func registerWaiters(mu *sync.Mutex, table map[dbKey][]chan struct{}, dbIdx int, keys []string, ch chan struct{}) {
	mu.Lock()
	defer mu.Unlock()
	for _, k := range keys {
		dk := dbKey{db: dbIdx, key: k}
		table[dk] = append(table[dk], ch)
	}
}

func unregisterWaiters(mu *sync.Mutex, table map[dbKey][]chan struct{}, dbIdx int, keys []string, ch chan struct{}) {
	mu.Lock()
	defer mu.Unlock()
	for _, k := range keys {
		dk := dbKey{db: dbIdx, key: k}
		list := table[dk]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(table, dk)
		} else {
			table[dk] = list
		}
	}
}

func notifyWaiters(mu *sync.Mutex, table map[dbKey][]chan struct{}, dbIdx int, key string) {
	mu.Lock()
	list := table[dbKey{db: dbIdx, key: key}]
	for _, ch := range list {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	mu.Unlock()
}

func (s *Store) registerListWaiter(dbIdx int, keys []string, ch chan struct{}) {
	registerWaiters(&s.waitMu, s.listWaiters, dbIdx, keys, ch)
}

func (s *Store) unregisterListWaiter(dbIdx int, keys []string, ch chan struct{}) {
	unregisterWaiters(&s.waitMu, s.listWaiters, dbIdx, keys, ch)
}

func (s *Store) notifyListWaiters(dbIdx int, key string) {
	notifyWaiters(&s.waitMu, s.listWaiters, dbIdx, key)
}

func (s *Store) registerStreamWaiter(dbIdx int, keys []string, ch chan struct{}) {
	registerWaiters(&s.waitMu, s.streamWaiters, dbIdx, keys, ch)
}

func (s *Store) unregisterStreamWaiter(dbIdx int, keys []string, ch chan struct{}) {
	unregisterWaiters(&s.waitMu, s.streamWaiters, dbIdx, keys, ch)
}

func (s *Store) notifyStreamWaiters(dbIdx int, key string) {
	notifyWaiters(&s.waitMu, s.streamWaiters, dbIdx, key)
}

// --- Optimistic Locking (WATCH / UNWATCH) + Atomic MULTI/EXEC ---

type watchedKey struct {
	db       int
	key      string
	version  uint64
	flushGen uint64
}

func (s *Store) watchKeys(dbIdx int, keys []string) []watchedKey {
	now := time.Now().UnixMilli()
	s.execMu.RLock()
	defer s.execMu.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.dbLocked(dbIdx)
	out := make([]watchedKey, 0, len(keys))
	for _, k := range keys {
		// Trigger lazy expiration so expired keys are evicted before snapshotting version.
		s.getValidLocked(db, k, now)
		out = append(out, watchedKey{
			db:       dbIdx,
			key:      k,
			version:  db.keyVersions[k],
			flushGen: db.flushGen,
		})
	}
	return out
}

func (s *Store) watchesModifiedLocked(watches []watchedKey) bool {
	now := time.Now().UnixMilli()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, wk := range watches {
		db := s.dbLocked(wk.db)
		if db.flushGen != wk.flushGen {
			return true
		}
		// Trigger lazy expiration to catch keys that expired since WATCH.
		s.getValidLocked(db, wk.key, now)
		if db.keyVersions[wk.key] != wk.version {
			return true
		}
	}
	return false
}

// execTransaction atomically validates WATCHed keys and executes queued MULTI commands under execMu.Lock().
func (s *Store) execTransaction(dbIdx int, watches []watchedKey, queue [][]string, persist bool) (Reply, int) {
	s.execMu.Lock()
	defer s.execMu.Unlock()

	if len(watches) > 0 && s.watchesModifiedLocked(watches) {
		return NullArray(), dbIdx
	}

	curDB := dbIdx
	results := make([]Reply, len(queue))
	for i, q := range queue {
		if len(q) == 0 {
			results[i] = ErrorReply("ERR empty command")
			continue
		}
		cmd := strings.ToUpper(q[0])
		switch cmd {
		case "SELECT":
			if len(q) != 2 {
				results[i] = wrongArgs("select")
			} else if idx, err := strconv.Atoi(q[1]); err != nil || idx < 0 || idx >= len(s.dbs) {
				results[i] = ErrorReply("ERR DB index is out of range")
			} else {
				curDB = idx
				results[i] = replyOK
			}
		case "EVAL":
			results[i] = s.cmdEval(execContext{db: curDB, persist: persist}, q[1:], false)
		case "EVAL_RO":
			results[i] = s.cmdEval(execContext{db: curDB, persist: persist}, q[1:], true)
		case "EVALSHA":
			results[i] = s.cmdEvalSHA(execContext{db: curDB, persist: persist}, q[1:], false)
		case "EVALSHA_RO":
			results[i] = s.cmdEvalSHA(execContext{db: curDB, persist: persist}, q[1:], true)
		case "UNWATCH":
			results[i] = replyOK
		default:
			results[i] = s.executeInternal(curDB, q, persist)
		}
	}
	return ArrayReply(results), curDB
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
