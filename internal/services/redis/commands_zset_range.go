package redis

import (
	"math"
	"strconv"
	"strings"
	"time"
)

func (s *Store) cmdZRange(ctx execContext, args []string, rev bool) Reply {
	if len(args) < 3 {
		return wrongArgs("zrange")
	}
	start, err1 := strconv.Atoi(args[1])
	stop, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	withScores := false
	for _, opt := range args[3:] {
		switch strings.ToUpper(opt) {
		case "WITHSCORES":
			withScores = true
		case "REV":
			rev = true
		default:
			return ErrorReply("ERR syntax error")
		}
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	items := e.zsetVal.RangeByRank(start, stop, rev)
	s.mu.RUnlock()
	return formatZItems(items, withScores)
}

func (s *Store) cmdZRangeByScore(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("zrangebyscore")
	}
	minS, minEx, err := parseScoreBound(args[1])
	if err != nil {
		return ErrorReply(err.Error())
	}
	maxS, maxEx, err := parseScoreBound(args[2])
	if err != nil {
		return ErrorReply(err.Error())
	}
	withScores := false
	offset, count := 0, -1
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			o, err1 := strconv.Atoi(args[i+1])
			c, err2 := strconv.Atoi(args[i+2])
			if err1 != nil || err2 != nil {
				return ErrorReply("ERR value is not an integer or out of range")
			}
			offset, count = o, c
			i += 2
		default:
			return ErrorReply("ERR syntax error")
		}
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	items := e.zsetVal.RangeByScore(minS, minEx, maxS, maxEx, offset, count)
	s.mu.RUnlock()
	return formatZItems(items, withScores)
}

func (s *Store) cmdZRevRangeByScore(ctx execContext, args []string) Reply {
	if len(args) < 3 {
		return wrongArgs("zrevrangebyscore")
	}
	maxS, maxEx, err := parseScoreBound(args[1])
	if err != nil {
		return ErrorReply(err.Error())
	}
	minS, minEx, err := parseScoreBound(args[2])
	if err != nil {
		return ErrorReply(err.Error())
	}
	withScores := false
	offset, count := 0, -1
	for i := 3; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "WITHSCORES":
			withScores = true
		case "LIMIT":
			if i+2 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			o, err1 := strconv.Atoi(args[i+1])
			c, err2 := strconv.Atoi(args[i+2])
			if err1 != nil || err2 != nil {
				return ErrorReply("ERR value is not an integer or out of range")
			}
			offset, count = o, c
			i += 2
		default:
			return ErrorReply("ERR syntax error")
		}
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return ArrayReply([]Reply{})
	}
	if e.kind != kindZSet {
		s.mu.RUnlock()
		return replyWrong
	}
	items := e.zsetVal.RevRangeByScore(maxS, maxEx, minS, minEx, offset, count)
	s.mu.RUnlock()
	return formatZItems(items, withScores)
}

func (s *Store) cmdZRemRangeByScore(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("zremrangebyscore")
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
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}
	items := e.zsetVal.RangeByScore(minS, minEx, maxS, maxEx, 0, -1)
	var removed int64
	for _, item := range items {
		if e.zsetVal.Remove(item.Member) {
			removed++
		}
	}
	if e.zsetVal.Len() == 0 {
		delete(db.data, args[0])
	}
	if removed > 0 {
		s.touchKeyLocked(db, args[0])
		s.recordAOF(ctx, append([]string{"ZREMRANGEBYSCORE"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdZRemRangeByRank(ctx execContext, args []string) Reply {
	if len(args) != 3 {
		return wrongArgs("zremrangebyrank")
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
		return replyZero
	}
	if e.kind != kindZSet {
		s.mu.Unlock()
		return replyWrong
	}
	items := e.zsetVal.RangeByRank(start, stop, false)
	var removed int64
	for _, item := range items {
		if e.zsetVal.Remove(item.Member) {
			removed++
		}
	}
	if e.zsetVal.Len() == 0 {
		delete(db.data, args[0])
	}
	if removed > 0 {
		s.touchKeyLocked(db, args[0])
		s.recordAOF(ctx, append([]string{"ZREMRANGEBYRANK"}, args...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdZStore(ctx execContext, args []string, inter bool) Reply {
	cmdName := "zunionstore"
	if inter {
		cmdName = "zinterstore"
	}
	if len(args) < 2 {
		return wrongArgs(cmdName)
	}
	dest := args[0]
	numKeys, err := strconv.Atoi(args[1])
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	if numKeys < 0 {
		return ErrorReply("ERR at least 1 input key is needed for '" + cmdName + "' command")
	}
	if 2+numKeys > len(args) {
		return ErrorReply("ERR syntax error")
	}
	srcKeys := args[2 : 2+numKeys]
	weights := make([]float64, numKeys)
	for i := range weights {
		weights[i] = 1
	}
	agg := "SUM"

	for idx := 2 + numKeys; idx < len(args); {
		switch strings.ToUpper(args[idx]) {
		case "WEIGHTS":
			if idx+numKeys >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			for j := 0; j < numKeys; j++ {
				w, err := strconv.ParseFloat(args[idx+1+j], 64)
				if err != nil || math.IsNaN(w) {
					return ErrorReply("ERR weight value is not a float")
				}
				weights[j] = w
			}
			idx += 1 + numKeys
		case "AGGREGATE":
			if idx+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			a := strings.ToUpper(args[idx+1])
			if a != "SUM" && a != "MIN" && a != "MAX" {
				return ErrorReply("ERR syntax error")
			}
			agg = a
			idx += 2
		default:
			return ErrorReply("ERR syntax error")
		}
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	sources := make([]map[string]float64, numKeys)
	for i, k := range srcKeys {
		e, ok := s.getValidLocked(db, k, now)
		if !ok {
			sources[i] = nil
			continue
		}
		switch e.kind {
		case kindZSet:
			sources[i] = e.zsetVal.dict
		case kindSet:
			m := make(map[string]float64, len(e.setVal))
			for member := range e.setVal {
				m[member] = 1
			}
			sources[i] = m
		default:
			s.mu.Unlock()
			return replyWrong
		}
	}

	weightedScore := func(score, weight float64) float64 {
		v := score * weight
		if math.IsNaN(v) {
			return 0
		}
		return v
	}
	combine := func(a, b float64) float64 {
		switch agg {
		case "MIN":
			if b < a {
				return b
			}
			return a
		case "MAX":
			if b > a {
				return b
			}
			return a
		default:
			sum := a + b
			if math.IsNaN(sum) {
				return 0
			}
			return sum
		}
	}

	res := newZSet()
	if numKeys > 0 {
		if inter {
			if sources[0] != nil {
				for member, sc := range sources[0] {
					acc := weightedScore(sc, weights[0])
					inAll := true
					for i := 1; i < numKeys; i++ {
						if sources[i] == nil {
							inAll = false
							break
						}
						sc2, ok := sources[i][member]
						if !ok {
							inAll = false
							break
						}
						acc = combine(acc, weightedScore(sc2, weights[i]))
					}
					if inAll {
						res.Add(acc, member)
					}
				}
			}
		} else {
			accMap := make(map[string]float64)
			for i, src := range sources {
				for member, sc := range src {
					ws := weightedScore(sc, weights[i])
					if cur, exists := accMap[member]; exists {
						accMap[member] = combine(cur, ws)
					} else {
						accMap[member] = ws
					}
				}
			}
			for member, sc := range accMap {
				res.Add(sc, member)
			}
		}
	}

	if res.Len() == 0 {
		delete(db.data, dest)
	} else {
		db.data[dest] = &entry{kind: kindZSet, zsetVal: res}
	}
	s.touchKeyLocked(db, dest)
	n := int64(res.Len())
	s.recordAOF(ctx, append([]string{strings.ToUpper(cmdName)}, args...))
	s.mu.Unlock()

	return IntReply(n)
}
