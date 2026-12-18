package redis

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// --- General Key Commands ---

func (s *Store) cmdFlushDB(ctx execContext) Reply {
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	db.data = make(map[string]*entry)
	db.keyVersions = make(map[string]uint64)
	db.flushGen++
	s.recordAOF(ctx, []string{"FLUSHDB"})
	s.mu.Unlock()
	if ctx.persist {
		s.logger.Info("flush", fmt.Sprintf("FLUSHDB executed on db %d", ctx.db), map[string]any{
			"command": "FLUSHDB",
			"db":      ctx.db,
		})
	}
	return replyOK
}

func (s *Store) cmdFlushAll(ctx execContext) Reply {
	s.mu.Lock()
	for _, db := range s.dbs {
		db.data = make(map[string]*entry)
		db.keyVersions = make(map[string]uint64)
		db.flushGen++
	}
	s.recordAOF(ctx, []string{"FLUSHALL"})
	s.mu.Unlock()
	if ctx.persist {
		s.logger.Info("flush", "FLUSHALL executed across all databases", map[string]any{
			"command": "FLUSHALL",
			"db":      ctx.db,
		})
	}
	return replyOK
}

func (s *Store) cmdDel(ctx execContext, keys []string) Reply {
	if len(keys) == 0 {
		return wrongArgs("del")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	var removed int64
	var deletedKeys []string
	for _, k := range keys {
		if _, ok := s.getValidLocked(db, k, now); ok {
			delete(db.data, k)
			s.touchKeyLocked(db, k)
			removed++
			deletedKeys = append(deletedKeys, k)
		}
	}
	if removed > 0 {
		s.recordAOF(ctx, append([]string{"DEL"}, deletedKeys...))
	}
	s.mu.Unlock()
	return IntReply(removed)
}

func (s *Store) cmdExists(ctx execContext, keys []string) Reply {
	if len(keys) == 0 {
		return wrongArgs("exists")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	var count int64
	for _, k := range keys {
		if e, ok := db.data[k]; ok && (e.expireAt == 0 || now < e.expireAt) {
			count++
		}
	}
	s.mu.RUnlock()
	return IntReply(count)
}

func (s *Store) cmdType(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("type")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return SimpleString("none")
	}
	kind := string(e.kind)
	s.mu.RUnlock()
	return SimpleString(kind)
}

func (s *Store) cmdKeys(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("keys")
	}
	pattern := args[0]
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	out := make([]Reply, 0, len(db.data))
	for k, e := range db.data {
		if e.expireAt > 0 && now >= e.expireAt {
			continue
		}
		if globMatch(pattern, k) {
			out = append(out, BulkString(k))
		}
	}
	s.mu.RUnlock()
	return ArrayReply(out)
}

func (s *Store) cmdScan(ctx execContext, args []string) Reply {
	if len(args) < 1 {
		return wrongArgs("scan")
	}
	cursor, err := strconv.Atoi(args[0])
	if err != nil || cursor < 0 {
		return ErrorReply("ERR invalid cursor")
	}
	pattern := "*"
	count := 10
	typeFilter := ""

	for i := 1; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		switch opt {
		case "MATCH":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			pattern = args[i]
		case "COUNT":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			c, err := strconv.Atoi(args[i])
			if err != nil || c <= 0 {
				return ErrorReply("ERR value is not an integer or out of range")
			}
			count = c
		case "TYPE":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			typeFilter = strings.ToLower(args[i])
		default:
			return ErrorReply("ERR syntax error")
		}
	}

	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	keys := make([]string, 0, len(db.data))
	for k, e := range db.data {
		if e.expireAt > 0 && now >= e.expireAt {
			continue
		}
		if typeFilter != "" && string(e.kind) != typeFilter {
			continue
		}
		if globMatch(pattern, k) {
			keys = append(keys, k)
		}
	}
	s.mu.RUnlock()
	sort.Strings(keys)

	return buildScanReply(keys, cursor, count)
}

func (s *Store) cmdExpire(ctx execContext, args []string, unit time.Duration, absolute bool) Reply {
	if len(args) != 2 {
		return wrongArgs("expire")
	}
	key := args[0]
	val, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return ErrorReply("ERR value is not an integer or out of range")
	}
	now := time.Now().UnixMilli()
	var expireAt int64
	if absolute {
		expireAt = val * int64(unit/time.Millisecond)
	} else {
		expireAt = now + val*int64(unit/time.Millisecond)
	}

	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, key, now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if expireAt <= now {
		delete(db.data, key)
		s.touchKeyLocked(db, key)
		s.recordAOF(ctx, []string{"DEL", key})
		s.mu.Unlock()
		return replyOne
	}
	e.expireAt = expireAt
	s.touchKeyLocked(db, key)
	s.recordAOF(ctx, []string{"PEXPIREAT", key, strconv.FormatInt(expireAt, 10)})
	s.mu.Unlock()
	return replyOne
}

func (s *Store) cmdTTL(ctx execContext, args []string, millis bool) Reply {
	if len(args) != 1 {
		return wrongArgs("ttl")
	}
	now := time.Now().UnixMilli()
	s.mu.RLock()
	db := s.dbLocked(ctx.db)
	e, ok := db.data[args[0]]
	if !ok || (e.expireAt > 0 && now >= e.expireAt) {
		s.mu.RUnlock()
		return IntReply(-2)
	}
	if e.expireAt == 0 {
		s.mu.RUnlock()
		return IntReply(-1)
	}
	rem := e.expireAt - now
	s.mu.RUnlock()
	if millis {
		return IntReply(rem)
	}
	return IntReply((rem + 500) / 1000)
}

func (s *Store) cmdPersist(ctx execContext, args []string) Reply {
	if len(args) != 1 {
		return wrongArgs("persist")
	}
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, args[0], now)
	if !ok || e.expireAt == 0 {
		s.mu.Unlock()
		return replyZero
	}
	e.expireAt = 0
	s.touchKeyLocked(db, args[0])
	s.recordAOF(ctx, []string{"PERSIST", args[0]})
	s.mu.Unlock()
	return replyOne
}

func (s *Store) cmdRename(ctx execContext, args []string, nx bool) Reply {
	if len(args) != 2 {
		return wrongArgs("rename")
	}
	src, dst := args[0], args[1]
	now := time.Now().UnixMilli()
	s.mu.Lock()
	db := s.dbLocked(ctx.db)
	e, ok := s.getValidLocked(db, src, now)
	if !ok {
		s.mu.Unlock()
		return ErrorReply("ERR no such key")
	}
	if src == dst {
		s.mu.Unlock()
		if nx {
			return replyZero
		}
		return replyOK
	}
	if nx {
		if _, exists := s.getValidLocked(db, dst, now); exists {
			s.mu.Unlock()
			return replyZero
		}
	}
	db.data[dst] = e
	delete(db.data, src)
	s.touchKeyLocked(db, src)
	s.touchKeyLocked(db, dst)
	s.recordAOF(ctx, []string{"RENAME", src, dst})
	s.mu.Unlock()
	if nx {
		return replyOne
	}
	return replyOK
}

func (s *Store) cmdCopy(ctx execContext, args []string) Reply {
	if len(args) < 2 {
		return wrongArgs("copy")
	}
	src, dst := args[0], args[1]
	dstDBIdx := ctx.db
	replace := false
	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "DB":
			if i+1 >= len(args) {
				return ErrorReply("ERR syntax error")
			}
			i++
			idx, err := strconv.Atoi(args[i])
			if err != nil || idx < 0 || idx >= len(s.dbs) {
				return ErrorReply("ERR DB index is out of range")
			}
			dstDBIdx = idx
		case "REPLACE":
			replace = true
		default:
			return ErrorReply("ERR syntax error")
		}
	}
	if dstDBIdx == ctx.db && src == dst {
		return ErrorReply("ERR source and destination objects are the same")
	}

	now := time.Now().UnixMilli()
	s.mu.Lock()
	srcDB := s.dbLocked(ctx.db)
	dstDB := s.dbLocked(dstDBIdx)
	e, ok := s.getValidLocked(srcDB, src, now)
	if !ok {
		s.mu.Unlock()
		return replyZero
	}
	if !replace {
		if _, exists := s.getValidLocked(dstDB, dst, now); exists {
			s.mu.Unlock()
			return replyZero
		}
	}
	dstDB.data[dst] = cloneEntry(e)
	s.touchKeyLocked(dstDB, dst)
	s.recordAOF(ctx, []string{"COPY", src, dst, "DB", strconv.Itoa(dstDBIdx), "REPLACE"})
	s.mu.Unlock()

	return replyOne
}
