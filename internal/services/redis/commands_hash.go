package redis

import (
	"math"
	"sort"
	"strconv"
	"time"
)

// --- Hash Commands ---

func (s *Store) cmdHSet(ctx execContext, args []string, isHMSet bool) Reply {
	if len(args) < 3 || (len(args)-1)%2 != 0 {
		return wrongArgs("hset")
	}
	key := args[0]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindHash, hashVal: make(map[string]string)}
		db.data[key] = e
	} else if e.kind != kindHash {
		s.mu.Unlock()
		return replyWrong
	}
	var added int64
	for i := 1; i < len(args); i += 2 {
		if _, exists := e.hashVal[args[i]]; !exists {
			added++
		}
		e.hashVal[args[i]] = args[i+1]
	}
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, append([]string{"HSET"}, args...))
	s.mu.Unlock()
	if isHMSet {
		return replyOK
	}
	return IntReply(added)
}

func (s *Store) cmdHSetNX(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("hsetnx")
	}
	key, field, val := args[0], args[1], args[2]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindHash, hashVal: make(map[string]string)}
		db.data[key] = e
	} else if e.kind != kindHash {
		s.mu.Unlock()
		return replyWrong
	}
	if _, exists := e.hashVal[field]; exists {
		s.mu.Unlock()
		return replyZero
	}
	e.hashVal[field] = val
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"HSET", key, field, val})
	s.mu.Unlock()
	return replyOne
}

func (s *Store) cmdHGet(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("hget")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return NullBulk()
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	v, exists := e.hashVal[args[1]]
	s.mu.RUnlock()
	if !exists {
		return NullBulk()
	}
	return BulkString(v)
}

func (s *Store) cmdHMGet(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("hmget")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	out := make([]Reply, len(args)-1)
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		for i := range out {
			out[i] = NullBulk()
		}
		return ArrayReply(out)
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	for i, f := range args[1:] {
		if v, exists := e.hashVal[f]; exists {
			out[i] = BulkString(v)
		} else {
			out[i] = NullBulk()
		}
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdHGetAll(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("hgetall")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	out := make([]Reply, 0, len(e.hashVal)*2)
	for k, v := range e.hashVal {
		out = append(out, BulkString(k), BulkString(v))
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdHDel(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("hdel")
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
	if e.kind != kindHash {
		s.mu.Unlock()
		return replyWrong
	}
	var removed int64
	for _, f := range args[1:] {
		if _, exists := e.hashVal[f]; exists {
			delete(e.hashVal, f)
			removed++
		}
	}
	if len(e.hashVal) == 0 {
		delete(db.data, key)
	}
	if removed > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"HDEL"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdHExists(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("hexists")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	_, exists := e.hashVal[args[1]]
	s.mu.RUnlock()
	if exists {
		return replyOne
	}
	return replyZero
}

func (s *Store) cmdHLen(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("hlen")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(len(e.hashVal))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdHKeysOrVals(ctx execContext, args []string, keysOnly bool) Reply {
	if len(args) != 1 {
		return wrongArgs("hkeys")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	out := make([]Reply, 0, len(e.hashVal))
	for k, v := range e.hashVal {
		if keysOnly {
			out = append(out, BulkString(k))
		} else {
			out = append(out, BulkString(v))
		}
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdHIncrBy(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("hincrby")
	}
	delta, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	key, field := args[0], args[1]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindHash, hashVal: make(map[string]string)}
		db.data[key] = e
	} else if e.kind != kindHash {
		s.mu.Unlock()
		return replyWrong
	}
	var cur int64
	if raw, exists := e.hashVal[field]; exists {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			s.mu.Unlock()
			return ErrorReply("ERR hash value is not an integer")
		}
		cur = v
	}
	next := cur + delta
	e.hashVal[field] = strconv.FormatInt(next, 10)
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"HINCRBY", key, field, args[2]})
	s.mu.Unlock()
	return IntReply(next)
}

func (s *Store) cmdHIncrByFloat(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("hincrbyfloat")
	}
	delta, err := strconv.ParseFloat(args[2], 64)
	if err != nil || math.IsNaN(delta) || math.IsInf(delta, 0) {
		return ErrorReply("ERR value is not a valid float")
	}
	key, field := args[0], args[1]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindHash, hashVal: make(map[string]string)}
		db.data[key] = e
	} else if e.kind != kindHash {
		s.mu.Unlock()
		return replyWrong
	}
	var cur float64
	if raw, exists := e.hashVal[field]; exists {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			s.mu.Unlock()
			return ErrorReply("ERR hash value is not a float")
		}
		cur = v
	}
	next := cur + delta
	res := formatFloat(next)
	e.hashVal[field] = res
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"HINCRBYFLOAT", key, field, args[2]})
	s.mu.Unlock()
	return BulkString(res)
}

func (s *Store) cmdHScan(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("hscan")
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
	if e.kind != kindHash {
		s.mu.RUnlock()
		return replyWrong
	}
	fields := make([]string, 0, len(e.hashVal))
	for k := range e.hashVal {
		if globMatch(pattern, k) {
			fields = append(fields, k)
		}
	}
	sort.Strings(fields)
	if cursor >= len(fields) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{BulkString("0"), ArrayReply([]Reply{})})
	}
	end := cursor + count
	nextCursor := end
	if end >= len(fields) {
		end = len(fields)
		nextCursor = 0
	}
	batch := make([]Reply, 0, (end-cursor)*2)
	for _, f := range fields[cursor:end] {
		batch = append(batch, BulkString(f), BulkString(e.hashVal[f]))
	}
	s.mu.RUnlock()
	return ArrayReply([]Reply{BulkString(strconv.Itoa(nextCursor)), ArrayReply(batch)})
}
