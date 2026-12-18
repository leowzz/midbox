package redis

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// --- String Commands ---

func (s *Store) cmdSet(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("set")
	}
	key, val := args[0], args[1]
	var (
		nx, xx, keepTTL, getOld bool
		expireAt                int64
		hasExpire               bool
	)
	now := time.Now().UnixMilli()

	for i := 2; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "KEEPTTL":
			keepTTL = true
		case "GET":
			getOld = true
		case "EX":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			sec, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || sec <= 0 {
				return ErrorReply("ERR invalid expire time in 'set' command")
			}
			expireAt = now + sec*1000
			hasExpire = true
		case "PX":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			ms, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || ms <= 0 {
				return ErrorReply("ERR invalid expire time in 'set' command")
			}
			expireAt = now + ms
			hasExpire = true
		case "EXAT":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			sec, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || sec <= 0 {
				return ErrorReply("ERR invalid expire time in 'set' command")
			}
			expireAt = sec * 1000
			hasExpire = true
		case "PXAT":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			ms, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil || ms <= 0 {
				return ErrorReply("ERR invalid expire time in 'set' command")
			}
			expireAt = ms
			hasExpire = true
		default:
			return ErrorReply("ERR syntax error")
		}
	}
	if nx && xx {
		return ErrorReply("ERR XX and NX options at the same time are not compatible")
	}

	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	oldEntry, exists := s.getValidLocked(db, key, now)
	var oldReply Reply = NullBulk()
	if getOld && exists {
		if oldEntry.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		oldReply = BulkString(oldEntry.strVal)
	}
	if (nx && exists) || (xx && !exists) {
		s.mu.Unlock()
		if getOld {
			return oldReply
		}
		return NullBulk()
	}

	finalExp := int64(0)
	if hasExpire {
		finalExp = expireAt
	} else if keepTTL && exists {
		finalExp = oldEntry.expireAt
	}
	db.data[key] = &entry{
		kind:     kindString,
		strVal:   val,
		expireAt: finalExp,
	}
	s.touchKeyLocked(db, key)
	if finalExp > 0 {
		s.recordAOF(ctx, []string{"SET", key, val, "PXAT", strconv.FormatInt(finalExp, 10)})
	} else {
		s.recordAOF(ctx, []string{"SET", key, val})
	}
	s.mu.Unlock()

	if getOld {
		return oldReply
	}
	return replyOK
}

func (s *Store) cmdGet(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("get")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return NullBulk()
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	val := e.strVal
	s.mu.RUnlock()
	return BulkString(val)
}

func (s *Store) cmdGetDel(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("getdel")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return NullBulk()
	}
	if e.kind != kindString {
		s.mu.Unlock()
		return replyWrong
	}
	val := e.strVal
	delete(db.data, args[0])
	s.touchKeyLocked(db, args[0])
	s.recordAOF(ctx, []string{"DEL", args[0]})
	s.mu.Unlock()
	return BulkString(val)
}

func (s *Store) cmdGetEx(ctx execContext, args []string) Reply {
	if len(args) < 1 {
		return wrongArgs("getex")
	}
	key := args[0]
	now := time.Now().UnixMilli()
	var (
		hasMod   bool
		persist  bool
		expireAt int64
	)
	if len(args) == 2 {
		if !strings.EqualFold(args[1], "PERSIST") {
			return ErrorReply("ERR syntax error")
		}
		hasMod = true
		persist = true
	} else if len(args) == 3 {
		opt := strings.ToUpper(args[1])
		v, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil || v <= 0 {
			return ErrorReply("ERR invalid expire time in 'getex' command")
		}
		hasMod = true
		switch opt {
		case "EX":
			expireAt = now + v*1000
		case "PX":
			expireAt = now + v
		case "EXAT":
			expireAt = v * 1000
		case "PXAT":
			expireAt = v
		default:
			return ErrorReply("ERR syntax error")
		}
	} else if len(args) > 3 {
		return ErrorReply("ERR syntax error")
	}

	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		s.mu.Unlock()
		return NullBulk()
	}
	if e.kind != kindString {
		s.mu.Unlock()
		return replyWrong
	}
	val := e.strVal
	var aofCmd []string
	if hasMod {
		if persist {
			if e.expireAt != 0 {
				e.expireAt = 0
				s.touchKeyLocked(db, key)
				aofCmd = []string{"PERSIST", key}
			}
		} else if expireAt <= now {
			delete(db.data, key)
			s.touchKeyLocked(db, key)
			aofCmd = []string{"DEL", key}
		} else {
			e.expireAt = expireAt
			s.touchKeyLocked(db, key)
			aofCmd = []string{"PEXPIREAT", key, strconv.FormatInt(expireAt, 10)}
		}
	}
	if len(aofCmd) > 0 {
		s.recordAOF(ctx, aofCmd)
	}
	s.mu.Unlock()
	return BulkString(val)
}

func (s *Store) cmdMSet(ctx execContext, args []string) Reply {
	if len(args) == 0 || len(args)%2 != 0 {
		return wrongArgs("mset")
	}
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	for i := 0; i < len(args); i += 2 {
		db.data[args[i]] = &entry{kind: kindString, strVal: args[i+1]}
		s.touchKeyLocked(db, args[i])
	}
	s.recordAOF(ctx, append([]string{"MSET"}, args...))
	s.mu.Unlock()
	return replyOK
}

func (s *Store) cmdMSetNX(ctx execContext, args []string) Reply {
	if len(args) == 0 || len(args)%2 != 0 {
		return wrongArgs("msetnx")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	for i := 0; i < len(args); i += 2 {
		if _, exists := s.getValidLocked(db, args[i], now); exists {
			s.mu.Unlock()
			return replyZero
		}
	}
	for i := 0; i < len(args); i += 2 {
		db.data[args[i]] = &entry{kind: kindString, strVal: args[i+1]}
		s.touchKeyLocked(db, args[i])
	}
	s.recordAOF(ctx, append([]string{"MSET"}, args...))
	s.mu.Unlock()
	return replyOne
}

func (s *Store) cmdMGet(ctx execContext, args []string) Reply {
	if len(args) == 0 {
		return wrongArgs("mget")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	out := make([]Reply, len(args))
	for i, k := range args {
		e, ok := db.data[k]
		if !ok || (e.expireAt > 0 && now >= e.expireAt) || e.kind != kindString {
			out[i] = NullBulk()
		} else {
			out[i] = BulkString(e.strVal)
		}
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdIncrBy(ctx execContext, key string, delta int64) Reply {
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	var cur int64
	if ok {
		if e.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		v, err := strconv.ParseInt(e.strVal, 10, 64)
		if err != nil {
			s.mu.Unlock()
			return ErrorReply("ERR value is not an integer or out of range")
		}
		cur = v
	} else {
		e = &entry{kind: kindString}
		db.data[key] = e
	}
	next := cur + delta
	e.strVal = strconv.FormatInt(next, 10)
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"INCRBY", key, strconv.FormatInt(delta, 10)})
	s.mu.Unlock()
	return IntReply(next)
}

func (s *Store) cmdIncrByFloat(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("incrbyfloat")
	}
	key := args[0]
	delta, err := strconv.ParseFloat(args[1], 64)
	if err != nil || math.IsNaN(delta) || math.IsInf(delta, 0) {
		return ErrorReply("ERR value is not a valid float")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	var cur float64
	if ok {
		if e.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		v, err := strconv.ParseFloat(e.strVal, 64)
		if err != nil {
			s.mu.Unlock()
			return ErrorReply("ERR value is not a valid float")
		}
		cur = v
	} else {
		e = &entry{kind: kindString}
		db.data[key] = e
	}
	next := cur + delta
	if math.IsNaN(next) || math.IsInf(next, 0) {
		s.mu.Unlock()
		return ErrorReply("ERR increment would produce NaN or Infinity")
	}
	res := formatFloat(next)
	e.strVal = res
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"INCRBYFLOAT", key, args[1]})
	s.mu.Unlock()
	return BulkString(res)
}

func (s *Store) cmdAppend(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("append")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		e = &entry{kind: kindString, strVal: args[1]}
		db.data[args[0]] = e
	} else {
		if e.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		e.strVal += args[1]
	}
	n := int64(len(e.strVal))
	s.touchKeyLocked(db, args[0])
	s.recordAOF(ctx, []string{"APPEND", args[0], args[1]})
	s.mu.Unlock()
	return IntReply(n)
}

func (s *Store) cmdStrLen(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("strlen")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(len(e.strVal))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdGetRange(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("getrange")
	}
	start, err1 := strconv.Atoi(args[1])
	end, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return BulkString("")
	}
	if e.kind != kindString {
		s.mu.RUnlock()
		return replyWrong
	}
	str := e.strVal
	s.mu.RUnlock()

	n := len(str)
	if n == 0 {
		return BulkString("")
	}
	if start < 0 {
		start = n + start
	}
	if end < 0 {
		end = n + end
	}
	if start < 0 {
		start = 0
	}
	if end >= n {
		end = n - 1
	}
	if start > end || start >= n {
		return BulkString("")
	}
	return BulkString(str[start : end+1])
}

func (s *Store) cmdSetRange(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("setrange")
	}
	key := args[0]
	offset, err := strconv.Atoi(args[1])
	if err != nil || offset < 0 {
		return ErrorReply("ERR offset is out of range")
	}
	val := args[2]
	if int64(offset)+int64(len(val)) > maxBitmapBytes {
		return ErrorReply("ERR string exceeds maximum allowed size (512MB)")
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if len(val) == 0 {
		if !ok {
			s.mu.Unlock()
			return replyZero
		}
		if e.kind != kindString {
			s.mu.Unlock()
			return replyWrong
		}
		n := int64(len(e.strVal))
		s.mu.Unlock()
		return IntReply(n)
	}

	if !ok {
		e = &entry{kind: kindString}
		db.data[key] = e
	} else if e.kind != kindString {
		s.mu.Unlock()
		return replyWrong
	}
	b := []byte(e.strVal)
	need := offset + len(val)
	if need > len(b) {
		grown := make([]byte, need)
		copy(grown, b)
		b = grown
	}
	copy(b[offset:], val)
	e.strVal = string(b)
	s.touchKeyLocked(db, key)
	n := int64(len(b))
	s.recordAOF(ctx, []string{"SETRANGE", key, args[1], val})
	s.mu.Unlock()

	return IntReply(n)
}
