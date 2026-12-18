package redis

import (
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"time"
)

// --- Set Commands ---

func (s *Store) cmdSAdd(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("sadd")
	}
	key := args[0]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindSet, setVal: make(map[string]struct{})}
		db.data[key] = e
	} else if e.kind != kindSet {
		s.mu.Unlock()
		return replyWrong
	}
	var added int64
	for _, m := range args[1:] {
		if _, exists := e.setVal[m]; !exists {
			e.setVal[m] = struct{}{}
			added++
		}
	}
	if added > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"SADD"}, args...))
	}
	s.mu.Unlock()
	return IntReply(added)
}

func (s *Store) cmdSRem(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("srem")
	}
	key := args[0]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if e.kind != kindSet {
		s.mu.Unlock()
		return replyWrong
	}
	var removed int64
	for _, m := range args[1:] {
		if _, exists := e.setVal[m]; exists {
			delete(e.setVal, m)
			removed++
		}
	}
	if len(e.setVal) == 0 {
		delete(db.data, key)
	}
	if removed > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"SREM"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdSMembers(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("smembers")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	out := make([]Reply, 0, len(e.setVal))
	for m := range e.setVal {
		out = append(out, BulkString(m))
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdSIsMember(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("sismember")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	_, exists := e.setVal[args[1]]
	s.mu.RUnlock()
	if exists {
		return replyOne
	}
	return replyZero
}

func (s *Store) cmdSMIsMember(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("smismember")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	out := make([]Reply, len(args)-1)
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		for i := range out {
			out[i] = replyZero
		}
		return ArrayReply(out)
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	for i, m := range args[1:] {
		if _, exists := e.setVal[m]; exists {
			out[i] = replyOne
		} else {
			out[i] = replyZero
		}
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdSCard(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("scard")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(len(e.setVal))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdSPop(ctx execContext, args []string) Reply {
	if len(args) < 1 || len(args) > 2 {
		return wrongArgs("spop")
	}
	count := 1
	multi := false
	if len(args) == 2 {
		c, err := strconv.Atoi(args[1])
		if err != nil || c < 0 {
			return ErrorReply("ERR value is out of range, must be positive")
		}
		count = c
		multi = true
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok || len(e.setVal) == 0 {
		s.mu.Unlock()
		if multi {
			return ArrayReply([]Reply{})
		}
		return NullBulk()
	}
	if e.kind != kindSet {
		s.mu.Unlock()
		return replyWrong
	}
	popped := make([]string, 0, count)
	for m := range e.setVal {
		popped = append(popped, m)
		delete(e.setVal, m)
		if len(popped) >= count {
			break
		}
	}
	if len(e.setVal) == 0 {
		delete(db.data, args[0])
	}
	if len(popped) > 0 {
		s.touchKeyLocked(db, args[0])
		s.recordAOF(ctx, append([]string{"SREM", args[0]}, popped...))
	}
	s.mu.Unlock()
	if !multi {
		return BulkString(popped[0])
	}
	out := make([]Reply, len(popped))
	for i, m := range popped {
		out[i] = BulkString(m)
	}
	return ArrayReply(out)
}

func (s *Store) cmdSRandMember(ctx execContext, args []string) Reply {
	if len(args) < 1 || len(args) > 2 {
		return wrongArgs("srandmember")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) || len(e.setVal) == 0 {
		s.mu.RUnlock()
		if len(args) == 2 {
			return ArrayReply([]Reply{})
		}
		return NullBulk()
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	members := make([]string, 0, len(e.setVal))
	for m := range e.setVal {
		members = append(members, m)
	}
	s.mu.RUnlock()

	if len(args) == 1 {
		return BulkString(members[rand.IntN(len(members))])
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	if count == 0 {
		return ArrayReply([]Reply{})
	}
	if count > 0 {
		rand.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
		if count > len(members) {
			count = len(members)
		}
		out := make([]Reply, count)
		for i := 0; i < count; i++ {
			out[i] = BulkString(members[i])
		}
		return ArrayReply(out)
	}
	absCount := -count
	out := make([]Reply, absCount)
	for i := 0; i < absCount; i++ {
		out[i] = BulkString(members[rand.IntN(len(members))])
	}
	return ArrayReply(out)
}

func (s *Store) cmdSetOp(ctx execContext, keys []string, op string) Reply {
	if len(keys) == 0 {
		return wrongArgs("s" + op)
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	sets := make([]map[string]struct{}, len(keys))
	for i, k := range keys {
		e, ok := db.data[k]
		if !ok || (e.expireAt > 0 && now >= e.expireAt) {
			sets[i] = nil
			continue
		}
		if e.kind != kindSet {
			s.mu.RUnlock()
			return replyWrong
		}
		sets[i] = e.setVal
	}

	result := make(map[string]struct{})
	switch op {
	case "union":
		for _, st := range sets {
			for m := range st {
				result[m] = struct{}{}
			}
		}
	case "inter":
		if sets[0] != nil {
			for m := range sets[0] {
				inAll := true
				for _, other := range sets[1:] {
					if other == nil {
						inAll = false
						break
					}
					if _, ok := other[m]; !ok {
						inAll = false
						break
					}
				}
				if inAll {
					result[m] = struct{}{}
				}
			}
		}
	case "diff":
		if sets[0] != nil {
			for m := range sets[0] {
				excluded := false
				for _, other := range sets[1:] {
					if other != nil {
						if _, ok := other[m]; ok {
							excluded = true
							break
						}
					}
				}
				if !excluded {
					result[m] = struct{}{}
				}
			}
		}
	}
	s.mu.RUnlock()

	out := make([]Reply, 0, len(result))
	for m := range result {
		out = append(out, BulkString(m))
	}
	return ArrayReply(out)
}

func computeSetOp(sets []map[string]struct{}, op string) map[string]struct{} {
	result := make(map[string]struct{})
	switch op {
	case "union":
		for _, st := range sets {
			for m := range st {
				result[m] = struct{}{}
			}
		}
	case "inter":
		if len(sets) > 0 && sets[0] != nil {
			for m := range sets[0] {
				inAll := true
				for _, other := range sets[1:] {
					if other == nil {
						inAll = false
						break
					}
					if _, ok := other[m]; !ok {
						inAll = false
						break
					}
				}
				if inAll {
					result[m] = struct{}{}
				}
			}
		}
	case "diff":
		if len(sets) > 0 && sets[0] != nil {
			for m := range sets[0] {
				excluded := false
				for _, other := range sets[1:] {
					if other != nil {
						if _, ok := other[m]; ok {
							excluded = true
							break
						}
					}
				}
				if !excluded {
					result[m] = struct{}{}
				}
			}
		}
	}
	return result
}

func (s *Store) cmdSetOpStore(ctx execContext, args []string, op string) Reply {
	if len(args) < 2 {
		return wrongArgs("s" + op + "store")
	}
	dest := args[0]
	keys := args[1:]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	sets := make([]map[string]struct{}, len(keys))
	for i, k := range keys {
		e, ok := s.getValidLocked(db, k, now)
		if !ok {
			sets[i] = nil
			continue
		}
		if e.kind != kindSet {
			s.mu.Unlock()
			return replyWrong
		}
		sets[i] = e.setVal
	}
	result := computeSetOp(sets, op)
	if len(result) == 0 {
		delete(db.data, dest)
	} else {
		db.data[dest] = &entry{kind: kindSet, setVal: result}
	}
	s.touchKeyLocked(db, dest)
	cmdName := "S" + strings.ToUpper(op) + "STORE"
	s.recordAOF(ctx, append([]string{cmdName}, args...))
	s.mu.Unlock()

	return IntReply(int64(len(result)))
}

func (s *Store) cmdSScan(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("sscan")
	}
	cursor, err := strconv.Atoi(args[1])
	if err != nil || cursor < 0 {
		return ErrorReply("ERR invalid cursor")
	}
	pattern, count, err := parseScanOpts(args[2:])
	if err != nil {
		return ErrorReply(err.Error())
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{BulkString("0"), ArrayReply([]Reply{})})
	}
	if e.kind != kindSet {
		s.mu.RUnlock()
		return replyWrong
	}
	items := make([]string, 0, len(e.setVal))
	for m := range e.setVal {
		if globMatch(pattern, m) {
			items = append(items, m)
		}
	}
	s.mu.RUnlock()
	sort.Strings(items)
	return buildScanReply(items, cursor, count)
}
