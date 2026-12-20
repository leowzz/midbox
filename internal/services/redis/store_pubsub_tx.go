package redis

import (
	"strconv"
	"strings"
	"sync"
	"time"
)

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

	if persist && s.aof != nil && len(queue) > 0 {
		s.aof.BeginTx()
		defer func() { _ = s.aof.CommitTx() }()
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
