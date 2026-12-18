package redis

import (
	"context"
	"math"
	"strconv"
	"time"
)

// --- List Commands ---

func (s *Store) cmdListPush(ctx execContext, args []string, left bool) Reply {
	if len(args) < 2 {
		return wrongArgs("lpush")
	}
	key := args[0]
	vals := args[1:]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindList}
		db.data[key] = e
	} else if e.kind != kindList {
		s.mu.Unlock()
		return replyWrong
	}
	if left {
		prep := make([]string, len(vals)+len(e.listVal))
		for i, v := range vals {
			prep[len(vals)-1-i] = v
		}
		copy(prep[len(vals):], e.listVal)
		e.listVal = prep
	} else {
		e.listVal = append(e.listVal, vals...)
	}
	n := int64(len(e.listVal))
	s.touchKeyLocked(db, key)
	if left {
		s.recordAOF(ctx, append([]string{"LPUSH"}, args...))
	} else {
		s.recordAOF(ctx, append([]string{"RPUSH"}, args...))
	}
	s.mu.Unlock()
	s.notifyListWaiters(ctx.db, key)
	return IntReply(n)
}

func (s *Store) cmdListPop(ctx execContext, args []string, left bool) Reply {
	if len(args) < 1 || len(args) > 2 {
		return wrongArgs("lpop")
	}
	key := args[0]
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
	e, ok := s.getValidLocked(db, key, now)
	if !ok || len(e.listVal) == 0 {
		s.mu.Unlock()
		if multi {
			return NullArray()
		}
		return NullBulk()
	}
	if e.kind != kindList {
		s.mu.Unlock()
		return replyWrong
	}
	if count > len(e.listVal) {
		count = len(e.listVal)
	}
	popped := make([]string, count)
	if left {
		copy(popped, e.listVal[:count])
		e.listVal = e.listVal[count:]
	} else {
		for i := 0; i < count; i++ {
			popped[i] = e.listVal[len(e.listVal)-1-i]
		}
		e.listVal = e.listVal[:len(e.listVal)-count]
	}
	if len(e.listVal) == 0 {
		delete(db.data, key)
	}
	if count > 0 {
		s.touchKeyLocked(db, key)
		op := "RPOP"
		if left {
			op = "LPOP"
		}
		if multi {
			s.recordAOF(ctx, []string{op, key, strconv.Itoa(count)})
		} else {
			s.recordAOF(ctx, []string{op, key})
		}
	}
	s.mu.Unlock()

	if !multi {
		return BulkString(popped[0])
	}
	res := make([]Reply, len(popped))
	for i, v := range popped {
		res[i] = BulkString(v)
	}
	return ArrayReply(res)
}

func parseBlockingPopArgs(args []string, left bool) ([]string, time.Duration, *Reply) {
	if len(args) < 2 {
		name := "brpop"
		if left {
			name = "blpop"
		}
		r := wrongArgs(name)
		return nil, 0, &r
	}
	timeoutSec, err := strconv.ParseFloat(args[len(args)-1], 64)
	if err != nil || math.IsNaN(timeoutSec) || math.IsInf(timeoutSec, 0) {
		r := ErrorReply("ERR timeout is not a float or out of range")
		return nil, 0, &r
	}
	if timeoutSec < 0 {
		r := ErrorReply("ERR timeout is negative")
		return nil, 0, &r
	}
	return args[:len(args)-1], time.Duration(timeoutSec * float64(time.Second)), nil
}

func (s *Store) tryBlockingPopLocked(ctx execContext, keys []string, left bool) (Reply, bool) {
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	for _, key := range keys {
		e, ok := s.getValidLocked(db, key, now)
		if !ok {
			continue
		}
		if e.kind != kindList {
			s.mu.Unlock()
			return replyWrong, true
		}
		if len(e.listVal) == 0 {
			continue
		}
		var val string
		if left {
			val = e.listVal[0]
			e.listVal = e.listVal[1:]
		} else {
			val = e.listVal[len(e.listVal)-1]
			e.listVal = e.listVal[:len(e.listVal)-1]
		}
		if len(e.listVal) == 0 {
			delete(db.data, key)
		}
		s.touchKeyLocked(db, key)
		op := "RPOP"
		if left {
			op = "LPOP"
		}
		s.recordAOF(ctx, []string{op, key})
		s.mu.Unlock()

		return ArrayReply([]Reply{BulkString(key), BulkString(val)}), true
	}
	s.mu.Unlock()
	return NullArray(), false
}

// cmdBlockingPopNonBlocking handles BLPOP/BRPOP inside MULTI/EXEC (Redis non-blocking semantics).
func (s *Store) cmdBlockingPopNonBlocking(ctx execContext, args []string, left bool) Reply {
	keys, _, errRep := parseBlockingPopArgs(args, left)
	if errRep != nil {
		return *errRep
	}
	rep, ok := s.tryBlockingPopLocked(ctx, keys, left)
	if !ok {
		return NullArray()
	}
	return rep
}

// cmdBlockingPop blocks without holding execMu until an item is pushed, timeout expires, or waitCtx/stopCh closes.
func (s *Store) cmdBlockingPop(waitCtx context.Context, ctx execContext, args []string, left bool) Reply {
	keys, timeout, errRep := parseBlockingPopArgs(args, left)
	if errRep != nil {
		return *errRep
	}

	// Fast path without allocating a waiter channel.
	s.execMu.RLock()
	rep, ok := s.tryBlockingPopLocked(ctx, keys, left)
	s.execMu.RUnlock()
	if ok {
		return rep
	}

	notifyCh := make(chan struct{}, 1)
	s.registerListWaiter(ctx.db, keys, notifyCh)
	defer s.unregisterListWaiter(ctx.db, keys, notifyCh)

	var timer *time.Timer
	var timerCh <-chan time.Time
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		defer timer.Stop()
		timerCh = timer.C
	}

	for {
		s.execMu.RLock()
		rep, ok := s.tryBlockingPopLocked(ctx, keys, left)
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

func (s *Store) cmdLLen(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("llen")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindList {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(len(e.listVal))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdLRange(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("lrange")
	}
	start, err1 := strconv.Atoi(args[1])
	stop, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindList {
		s.mu.RUnlock()
		return replyWrong
	}
	n := len(e.listVal)
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	out := make([]Reply, 0, stop-start+1)
	for _, v := range e.listVal[start : stop+1] {
		out = append(out, BulkString(v))
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdLIndex(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("lindex")
	}
	idx, err := strconv.Atoi(args[1])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return NullBulk()
	}
	if e.kind != kindList {
		s.mu.RUnlock()
		return replyWrong
	}
	if idx < 0 {
		idx = len(e.listVal) + idx
	}
	if idx < 0 || idx >= len(e.listVal) {
		s.mu.RUnlock()
		return NullBulk()
	}
	val := e.listVal[idx]
	s.mu.RUnlock()
	return BulkString(val)
}

func (s *Store) cmdLSet(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("lset")
	}
	idx, err := strconv.Atoi(args[1])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return ErrorReply("ERR no such key")
	}
	if e.kind != kindList {
		s.mu.Unlock()
		return replyWrong
	}
	if idx < 0 {
		idx = len(e.listVal) + idx
	}
	if idx < 0 || idx >= len(e.listVal) {
		s.mu.Unlock()
		return ErrorReply("ERR index out of range")
	}
	e.listVal[idx] = args[2]
	s.touchKeyLocked(db, args[0])
	s.recordAOF(ctx, append([]string{"LSET"}, args...))
	s.mu.Unlock()
	return replyOK
}

func (s *Store) cmdLRem(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("lrem")
	}
	count, err := strconv.Atoi(args[1])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	target := args[2]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if e.kind != kindList {
		s.mu.Unlock()
		return replyWrong
	}
	var removed int64
	if count >= 0 {
		next := make([]string, 0, len(e.listVal))
		for _, v := range e.listVal {
			if v == target && (count == 0 || int(removed) < count) {
				removed++
				continue
			}
			next = append(next, v)
		}
		e.listVal = next
	} else {
		limit := -count
		keep := make([]bool, len(e.listVal))
		for i := range keep {
			keep[i] = true
		}
		for i := len(e.listVal) - 1; i >= 0 && int(removed) < limit; i-- {
			if e.listVal[i] == target {
				keep[i] = false
				removed++
			}
		}
		next := make([]string, 0, len(e.listVal)-int(removed))
		for i, v := range e.listVal {
			if keep[i] {
				next = append(next, v)
			}
		}
		e.listVal = next
	}
	if len(e.listVal) == 0 {
		delete(db.data, args[0])
	}
	if removed > 0 {
		s.touchKeyLocked(db, args[0])
		s.recordAOF(ctx, append([]string{"LREM"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdLTrim(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("ltrim")
	}
	start, err1 := strconv.Atoi(args[1])
	stop, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return replyOK
	}
	if e.kind != kindList {
		s.mu.Unlock()
		return replyWrong
	}
	n := len(e.listVal)
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		delete(db.data, args[0])
	} else {
		trimmed := make([]string, stop-start+1)
		copy(trimmed, e.listVal[start:stop+1])
		e.listVal = trimmed
	}
	s.touchKeyLocked(db, args[0])
	s.recordAOF(ctx, append([]string{"LTRIM"}, args...))
	s.mu.Unlock()
	return replyOK
}
