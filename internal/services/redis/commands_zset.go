package redis

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// --- ZSet Commands ---

func (s *Store) cmdZAdd(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("zadd")
	}
	key := args[0]
	var nx, xx, gt, lt, ch bool
	idx := 1
	for idx < len(args) {
		switch strings.ToUpper(args[idx]) {
		case "NX":
			nx = true
			idx++
		case "XX":
			xx = true
			idx++
		case "GT":
			gt = true
			idx++
		case "LT":
			lt = true
			idx++
		case "CH":
			ch = true
			idx++
		default:
			goto parsePairs
		}
	}
parsePairs:
	if nx && xx {
		return ErrorReply("ERR XX and NX options at the same time are not compatible")
	}
	if gt && lt {
		return ErrorReply("ERR GT, LT, and/or NX options at the same time are not compatible")
	}
	rem := args[idx:]
	if len(rem) == 0 || len(rem)%2 != 0 {
		return ErrorReply("ERR syntax error")
	}

	type pair struct {
		score  float64
		member string
	}
	pairs := make([]pair, 0, len(rem)/2)
	for i := 0; i < len(rem); i += 2 {
		sc, err := strconv.ParseFloat(rem[i], 64)
		if err != nil || math.IsNaN(sc) {
			return ErrorReply("ERR value is not a valid float")
		}
		pairs = append(pairs, pair{score: sc, member: rem[i+1]})
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		if xx {
			s.mu.Unlock()
			return replyZero
		}
		e = &entry{kind: kindZSet, zsetVal: newZSet()}
		db.data[key] = e
	} else if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}

	var added, changed int64
	var aofArgs []string
	for _, p := range pairs {
		oldScore, exists := e.zsetVal.Score(p.member)
		if exists {
			if nx {
				continue
			}
			if gt && p.score <= oldScore {
				continue
			}
			if lt && p.score >= oldScore {
				continue
			}
		} else if xx {
			continue
		}
		a, c := e.zsetVal.Add(p.score, p.member)
		if a {
			added++
		}
		if c {
			changed++
			aofArgs = append(aofArgs, formatFloat(p.score), p.member)
		}
	}
	if e.zsetVal.Len() == 0 {
		delete(db.data, key)
	}
	if len(aofArgs) > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"ZADD", key}, aofArgs...))
	}
	s.mu.Unlock()

	if ch {
		return IntReply(changed)
	}
	return IntReply(added)
}

func (s *Store) cmdZRem(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("zrem")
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
	if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}
	var removed int64
	for _, m := range args[1:] {
		if e.zsetVal.Remove(m) {
			removed++
		}
	}
	if e.zsetVal.Len() == 0 {
		delete(db.data, key)
	}
	if removed > 0 {
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, append([]string{"ZREM"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdZScore(ctx execContext, args []string) Reply {
	if len(args) != 2 {
		return wrongArgs("zscore")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return NullBulk()
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	score, exists := e.zsetVal.Score(args[1])
	s.mu.RUnlock()
	if !exists {
		return NullBulk()
	}
	return BulkString(formatFloat(score))
}

func (s *Store) cmdZIncrBy(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("zincrby")
	}
	delta, err := strconv.ParseFloat(args[1], 64)
	if err != nil || math.IsNaN(delta) {
		return ErrorReply("ERR value is not a valid float")
	}
	key, member := args[0], args[2]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		e = &entry{kind: kindZSet, zsetVal: newZSet()}
		db.data[key] = e
	} else if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}
	oldScore, _ := e.zsetVal.Score(member)
	next := oldScore + delta
	if math.IsNaN(next) {
		s.mu.Unlock()
		return ErrorReply("ERR resulting score is not a number (NaN)")
	}
	e.zsetVal.Add(next, member)
	s.touchKeyLocked(db, key)
	res := formatFloat(next)
	s.recordAOF(ctx, []string{"ZADD", key, res, member})
	s.mu.Unlock()
	return BulkString(res)
}

func (s *Store) cmdZCard(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("zcard")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(e.zsetVal.Len())
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdZCount(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("zcount")
	}
	minS, minEx, err := parseScoreBound(args[1])
	if err != nil {
		return ErrorReply(err.Error())
	}
	maxS, maxEx, err := parseScoreBound(args[2])
	if err != nil {
		return ErrorReply(err.Error())
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return replyZero
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	n := int64(e.zsetVal.CountByScore(minS, minEx, maxS, maxEx))
	s.mu.RUnlock()
	return IntReply(n)
}

func (s *Store) cmdZRank(ctx execContext, args []string, rev bool) Reply {
	if len(args) != 2 {
		return wrongArgs("zrank")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return NullBulk()
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	r := e.zsetVal.Rank(args[1])
	n := e.zsetVal.Len()
	s.mu.RUnlock()
	if r < 0 {
		return NullBulk()
	}
	if rev {
		return IntReply(int64(n - 1 - r))
	}
	return IntReply(int64(r))
}

func (s *Store) cmdZPop(ctx execContext, args []string, max bool) Reply {
	if len(args) < 1 || len(args) > 2 {
		if max {
			return wrongArgs("zpopmax")
		}
		return wrongArgs("zpopmin")
	}
	count := 1
	if len(args) == 2 {
		c, err := strconv.Atoi(args[1])
		if err != nil || c < 0 {
			return ErrorReply("ERR value is out of range, must be positive")
		}
		count = c
	}
	if count == 0 {
		return ArrayReply([]Reply{})
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}
	items := e.zsetVal.RangeByRank(0, count-1, max)
	var removedMembers []string
	for _, it := range items {
		if e.zsetVal.Remove(it.Member) {
			removedMembers = append(removedMembers, it.Member)
		}
	}
	if e.zsetVal.Len() == 0 {
		delete(db.data, args[0])
	}
	if len(removedMembers) > 0 {
		s.touchKeyLocked(db, args[0])
		s.recordAOF(ctx, append([]string{"ZREM", args[0]}, removedMembers...))
	}
	s.mu.Unlock()
	return formatZItems(items, true)
}

func (s *Store) cmdZScan(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("zscan")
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
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	all := e.zsetVal.All()
	s.mu.RUnlock()

	var matched []ZItem
	for _, it := range all {
		if globMatch(pattern, it.Member) {
			matched = append(matched, it)
		}
	}
	if cursor >= len(matched) {
		return ArrayReply([]Reply{BulkString("0"), ArrayReply([]Reply{})})
	}
	end := cursor + count
	nextCursor := end
	if end >= len(matched) {
		end = len(matched)
		nextCursor = 0
	}
	batch := make([]Reply, 0, (end-cursor)*2)
	for _, it := range matched[cursor:end] {
		batch = append(batch, BulkString(it.Member), BulkString(formatFloat(it.Score)))
	}
	return ArrayReply([]Reply{BulkString(strconv.Itoa(nextCursor)), ArrayReply(batch)})
}

func formatZItems(items []ZItem, withScores bool) Reply {
	if withScores {
		out := make([]Reply, 0, len(items)*2)
		for _, it := range items {
			out = append(out, BulkString(it.Member), BulkString(formatFloat(it.Score)))
		}
		return ArrayReply(out)
	}
	out := make([]Reply, 0, len(items))
	for _, it := range items {
		out = append(out, BulkString(it.Member))
	}
	return ArrayReply(out)
}
