package redis

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"time"
)

type execContext struct {
	db      int
	persist bool
}

func isBlockingCommand(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch strings.ToUpper(args[0]) {
	case "BLPOP", "BRPOP":
		return true
	case "XREAD", "XREADGROUP":
		return isBlockingStreamCmd(args)
	default:
		return false
	}
}

// ExecuteBlocking executes potentially blocking commands (BLPOP, BRPOP, XREAD BLOCK, XREADGROUP BLOCK)
// without holding execMu while waiting. Cancelling waitCtx or closing Store unblocks immediately.
func (s *Store) ExecuteBlocking(waitCtx context.Context, dbIdx int, args []string, persist bool) Reply {
	if len(args) == 0 {
		return ErrorReply("ERR empty command")
	}
	cmd := strings.ToUpper(args[0])
	ctx := execContext{db: dbIdx, persist: persist}
	switch cmd {
	case "BLPOP":
		return s.cmdBlockingPop(waitCtx, ctx, args[1:], true)
	case "BRPOP":
		return s.cmdBlockingPop(waitCtx, ctx, args[1:], false)
	case "XREAD":
		return s.cmdXReadBlocking(waitCtx, ctx, args[1:])
	case "XREADGROUP":
		return s.cmdXReadGroupBlocking(waitCtx, ctx, args[1:])
	default:
		return s.Execute(dbIdx, args, persist)
	}
}

// Execute runs a single Redis command against the Store and optionally records mutations to AOF.
// Lua scripting commands (EVAL/EVALSHA/EVAL_RO/EVALSHA_RO) execute atomically under an exclusive lock.
func (s *Store) Execute(dbIdx int, args []string, persist bool) Reply {
	if len(args) == 0 {
		return ErrorReply("ERR empty command")
	}
	cmd := strings.ToUpper(args[0])

	// SCRIPT KILL must be able to interrupt a long-running script without blocking on execMu.
	if cmd == "SCRIPT" {
		return s.cmdScript(args[1:])
	}

	if isBlockingCommand(args) {
		return s.ExecuteBlocking(context.Background(), dbIdx, args, persist)
	}

	switch cmd {
	case "EVAL":
		s.execMu.Lock()
		defer s.execMu.Unlock()
		return s.cmdEval(execContext{db: dbIdx, persist: persist}, args[1:], false)
	case "EVAL_RO":
		s.execMu.Lock()
		defer s.execMu.Unlock()
		return s.cmdEval(execContext{db: dbIdx, persist: persist}, args[1:], true)
	case "EVALSHA":
		s.execMu.Lock()
		defer s.execMu.Unlock()
		return s.cmdEvalSHA(execContext{db: dbIdx, persist: persist}, args[1:], false)
	case "EVALSHA_RO":
		s.execMu.Lock()
		defer s.execMu.Unlock()
		return s.cmdEvalSHA(execContext{db: dbIdx, persist: persist}, args[1:], true)
	}

	s.execMu.RLock()
	defer s.execMu.RUnlock()
	return s.executeInternal(dbIdx, args, persist)
}

func (s *Store) executeInternal(dbIdx int, args []string, persist bool) Reply {
	cmd := strings.ToUpper(args[0])
	ctx := execContext{db: dbIdx, persist: persist}

	switch cmd {
	// General & Key commands
	case "PING":
		if len(args) == 1 {
			return replyPong
		}
		if len(args) == 2 {
			return BulkString(args[1])
		}
		return wrongArgs("ping")
	case "ECHO":
		if len(args) != 2 {
			return wrongArgs("echo")
		}
		return BulkString(args[1])
	case "TIME":
		now := time.Now()
		return ArrayReply([]Reply{
			BulkString(strconv.FormatInt(now.Unix(), 10)),
			BulkString(strconv.FormatInt(int64(now.Nanosecond()/1000), 10)),
		})
	case "DBSIZE":
		return IntReply(s.DBSize(dbIdx))
	case "FLUSHDB":
		return s.cmdFlushDB(ctx)
	case "FLUSHALL":
		return s.cmdFlushAll(ctx)
	case "DEL", "UNLINK":
		return s.cmdDel(ctx, args[1:])
	case "EXISTS":
		return s.cmdExists(ctx, args[1:])
	case "TYPE":
		return s.cmdType(ctx, args[1:])
	case "KEYS":
		return s.cmdKeys(ctx, args[1:])
	case "SCAN":
		return s.cmdScan(ctx, args[1:])
	case "EXPIRE":
		return s.cmdExpire(ctx, args[1:], time.Second, false)
	case "PEXPIRE":
		return s.cmdExpire(ctx, args[1:], time.Millisecond, false)
	case "EXPIREAT":
		return s.cmdExpire(ctx, args[1:], time.Second, true)
	case "PEXPIREAT":
		return s.cmdExpire(ctx, args[1:], time.Millisecond, true)
	case "TTL":
		return s.cmdTTL(ctx, args[1:], false)
	case "PTTL":
		return s.cmdTTL(ctx, args[1:], true)
	case "PERSIST":
		return s.cmdPersist(ctx, args[1:])
	case "RENAME":
		return s.cmdRename(ctx, args[1:], false)
	case "RENAMENX":
		return s.cmdRename(ctx, args[1:], true)
	case "COPY":
		return s.cmdCopy(ctx, args[1:])

	// String commands
	case "SET":
		return s.cmdSet(ctx, args[1:])
	case "GET":
		return s.cmdGet(ctx, args[1:])
	case "SETEX":
		if len(args) != 4 {
			return wrongArgs("setex")
		}
		return s.cmdSet(ctx, []string{args[1], args[3], "EX", args[2]})
	case "PSETEX":
		if len(args) != 4 {
			return wrongArgs("psetex")
		}
		return s.cmdSet(ctx, []string{args[1], args[3], "PX", args[2]})
	case "SETNX":
		if len(args) != 3 {
			return wrongArgs("setnx")
		}
		rep := s.cmdSet(ctx, []string{args[1], args[2], "NX"})
		if rep.Type == ReplySimpleString && rep.Str == "OK" {
			return replyOne
		}
		if rep.Type == ReplyError {
			return rep
		}
		return replyZero
	case "MSET":
		return s.cmdMSet(ctx, args[1:])
	case "MSETNX":
		return s.cmdMSetNX(ctx, args[1:])
	case "MGET":
		return s.cmdMGet(ctx, args[1:])
	case "INCR":
		if len(args) != 2 {
			return wrongArgs("incr")
		}
		return s.cmdIncrBy(ctx, args[1], 1)
	case "DECR":
		if len(args) != 2 {
			return wrongArgs("decr")
		}
		return s.cmdIncrBy(ctx, args[1], -1)
	case "INCRBY":
		if len(args) != 3 {
			return wrongArgs("incrby")
		}
		delta, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		return s.cmdIncrBy(ctx, args[1], delta)
	case "DECRBY":
		if len(args) != 3 {
			return wrongArgs("decrby")
		}
		delta, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return ErrorReply("ERR value is not an integer or out of range")
		}
		return s.cmdIncrBy(ctx, args[1], -delta)
	case "INCRBYFLOAT":
		return s.cmdIncrByFloat(ctx, args[1:])
	case "APPEND":
		return s.cmdAppend(ctx, args[1:])
	case "STRLEN":
		return s.cmdStrLen(ctx, args[1:])
	case "GETSET":
		if len(args) != 3 {
			return wrongArgs("getset")
		}
		return s.cmdSet(ctx, []string{args[1], args[2], "GET"})
	case "GETDEL":
		return s.cmdGetDel(ctx, args[1:])
	case "GETEX":
		return s.cmdGetEx(ctx, args[1:])
	case "GETRANGE":
		return s.cmdGetRange(ctx, args[1:])
	case "SETRANGE":
		return s.cmdSetRange(ctx, args[1:])

	// Bitmap commands
	case "SETBIT":
		return s.cmdSetBit(ctx, args[1:])
	case "GETBIT":
		return s.cmdGetBit(ctx, args[1:])
	case "BITCOUNT":
		return s.cmdBitCount(ctx, args[1:])
	case "BITPOS":
		return s.cmdBitPos(ctx, args[1:])
	case "BITOP":
		return s.cmdBitOp(ctx, args[1:])

	// Hash commands
	case "HSET", "HMSET":
		return s.cmdHSet(ctx, args[1:], cmd == "HMSET")
	case "HSETNX":
		return s.cmdHSetNX(ctx, args[1:])
	case "HGET":
		return s.cmdHGet(ctx, args[1:])
	case "HMGET":
		return s.cmdHMGet(ctx, args[1:])
	case "HGETALL":
		return s.cmdHGetAll(ctx, args[1:])
	case "HDEL":
		return s.cmdHDel(ctx, args[1:])
	case "HEXISTS":
		return s.cmdHExists(ctx, args[1:])
	case "HLEN":
		return s.cmdHLen(ctx, args[1:])
	case "HKEYS":
		return s.cmdHKeysOrVals(ctx, args[1:], true)
	case "HVALS":
		return s.cmdHKeysOrVals(ctx, args[1:], false)
	case "HINCRBY":
		return s.cmdHIncrBy(ctx, args[1:])
	case "HINCRBYFLOAT":
		return s.cmdHIncrByFloat(ctx, args[1:])
	case "HSCAN":
		return s.cmdHScan(ctx, args[1:])

	// List commands
	case "LPUSH":
		return s.cmdListPush(ctx, args[1:], true)
	case "RPUSH":
		return s.cmdListPush(ctx, args[1:], false)
	case "LPOP":
		return s.cmdListPop(ctx, args[1:], true)
	case "RPOP":
		return s.cmdListPop(ctx, args[1:], false)
	case "BLPOP":
		return s.cmdBlockingPopNonBlocking(ctx, args[1:], true)
	case "BRPOP":
		return s.cmdBlockingPopNonBlocking(ctx, args[1:], false)
	case "LLEN":
		return s.cmdLLen(ctx, args[1:])
	case "LRANGE":
		return s.cmdLRange(ctx, args[1:])
	case "LINDEX":
		return s.cmdLIndex(ctx, args[1:])
	case "LSET":
		return s.cmdLSet(ctx, args[1:])
	case "LREM":
		return s.cmdLRem(ctx, args[1:])
	case "LTRIM":
		return s.cmdLTrim(ctx, args[1:])

	// Set commands
	case "SADD":
		return s.cmdSAdd(ctx, args[1:])
	case "SREM":
		return s.cmdSRem(ctx, args[1:])
	case "SMEMBERS":
		return s.cmdSMembers(ctx, args[1:])
	case "SISMEMBER":
		return s.cmdSIsMember(ctx, args[1:])
	case "SMISMEMBER":
		return s.cmdSMIsMember(ctx, args[1:])
	case "SCARD":
		return s.cmdSCard(ctx, args[1:])
	case "SPOP":
		return s.cmdSPop(ctx, args[1:])
	case "SRANDMEMBER":
		return s.cmdSRandMember(ctx, args[1:])
	case "SINTER":
		return s.cmdSetOp(ctx, args[1:], "inter")
	case "SUNION":
		return s.cmdSetOp(ctx, args[1:], "union")
	case "SDIFF":
		return s.cmdSetOp(ctx, args[1:], "diff")
	case "SINTERSTORE":
		return s.cmdSetOpStore(ctx, args[1:], "inter")
	case "SUNIONSTORE":
		return s.cmdSetOpStore(ctx, args[1:], "union")
	case "SDIFFSTORE":
		return s.cmdSetOpStore(ctx, args[1:], "diff")
	case "SSCAN":
		return s.cmdSScan(ctx, args[1:])

	// ZSet commands
	case "ZADD":
		return s.cmdZAdd(ctx, args[1:])
	case "ZREM":
		return s.cmdZRem(ctx, args[1:])
	case "ZSCORE":
		return s.cmdZScore(ctx, args[1:])
	case "ZINCRBY":
		return s.cmdZIncrBy(ctx, args[1:])
	case "ZCARD":
		return s.cmdZCard(ctx, args[1:])
	case "ZCOUNT":
		return s.cmdZCount(ctx, args[1:])
	case "ZRANK":
		return s.cmdZRank(ctx, args[1:], false)
	case "ZREVRANK":
		return s.cmdZRank(ctx, args[1:], true)
	case "ZRANGE":
		return s.cmdZRange(ctx, args[1:], false)
	case "ZREVRANGE":
		return s.cmdZRange(ctx, args[1:], true)
	case "ZRANGEBYSCORE":
		return s.cmdZRangeByScore(ctx, args[1:])
	case "ZREVRANGEBYSCORE":
		return s.cmdZRevRangeByScore(ctx, args[1:])
	case "ZREMRANGEBYSCORE":
		return s.cmdZRemRangeByScore(ctx, args[1:])
	case "ZREMRANGEBYRANK":
		return s.cmdZRemRangeByRank(ctx, args[1:])
	case "ZPOPMIN":
		return s.cmdZPop(ctx, args[1:], false)
	case "ZPOPMAX":
		return s.cmdZPop(ctx, args[1:], true)
	case "ZINTERSTORE":
		return s.cmdZStore(ctx, args[1:], true)
	case "ZUNIONSTORE":
		return s.cmdZStore(ctx, args[1:], false)
	case "ZSCAN":
		return s.cmdZScan(ctx, args[1:])

	// Stream commands
	case "XADD":
		return s.cmdXAdd(ctx, args[1:])
	case "XLEN":
		return s.cmdXLen(ctx, args[1:])
	case "XDEL":
		return s.cmdXDel(ctx, args[1:])
	case "XTRIM":
		return s.cmdXTrim(ctx, args[1:])
	case "XRANGE":
		return s.cmdXRange(ctx, args[1:], false)
	case "XREVRANGE":
		return s.cmdXRange(ctx, args[1:], true)
	case "XREAD":
		return s.cmdXRead(ctx, args[1:])
	case "XGROUP":
		return s.cmdXGroup(ctx, args[1:])
	case "XREADGROUP":
		return s.cmdXReadGroup(ctx, args[1:])
	case "XACK":
		return s.cmdXAck(ctx, args[1:])
	case "XPENDING":
		return s.cmdXPending(ctx, args[1:])

	// Pub/Sub publish (SUBSCRIBE/UNSUBSCRIBE handled at connection level)
	case "PUBLISH":
		if len(args) != 3 {
			return wrongArgs("publish")
		}
		return IntReply(s.publish(args[1], args[2]))
	case "PUBSUB":
		return s.cmdPubSub(args[1:])

	// Compatibility metadata commands
	case "COMMAND":
		return ArrayReply([]Reply{})
	case "CONFIG":
		if len(args) >= 3 && strings.EqualFold(args[1], "GET") {
			return ArrayReply([]Reply{})
		}
		return replyOK
	case "BGREWRITEAOF":
		if s.aof == nil {
			return SimpleString("OK (AOF disabled)")
		}
		if err := s.StartBackgroundRewrite(nil); err != nil {
			return ErrorReply("ERR " + err.Error())
		}
		return SimpleString("Background append only file rewriting started")
	case "SAVE":
		if s.aof == nil {
			return SimpleString("OK (AOF disabled)")
		}
		if err := s.RewriteAOFSync(context.Background()); err != nil {
			return ErrorReply("ERR " + err.Error())
		}
		return replyOK
	default:
		return ErrorReply(fmt.Sprintf("ERR unknown command '%s'", args[0]))
	}
}

func wrongArgs(cmd string) Reply {
	return ErrorReply(fmt.Sprintf("ERR wrong number of arguments for '%s' command", cmd))
}

func (s *Store) recordAOF(ctx execContext, args []string) {
	if ctx.persist && s.aof != nil {
		_ = s.aof.Append(ctx.db, args)
	}
}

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

func buildScanReply(items []string, cursor, count int) Reply {
	if cursor >= len(items) {
		return ArrayReply([]Reply{BulkString("0"), ArrayReply([]Reply{})})
	}
	end := cursor + count
	nextCursor := end
	if end >= len(items) {
		end = len(items)
		nextCursor = 0
	}
	batch := make([]Reply, 0, end-cursor)
	for _, it := range items[cursor:end] {
		batch = append(batch, BulkString(it))
	}
	return ArrayReply([]Reply{
		BulkString(strconv.Itoa(nextCursor)),
		ArrayReply(batch),
	})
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

func (s *Store) cmdPubSub(args []string) Reply {
	if len(args) == 0 {
		return wrongArgs("pubsub")
	}
	subcmd := strings.ToUpper(args[0])
	switch subcmd {
	case "CHANNELS":
		pattern := "*"
		if len(args) >= 2 {
			pattern = args[1]
		}
		s.subMu.RLock()
		out := make([]Reply, 0, len(s.subs))
		for ch := range s.subs {
			if globMatch(pattern, ch) {
				out = append(out, BulkString(ch))
			}
		}
		s.subMu.RUnlock()
		return ArrayReply(out)
	case "NUMSUB":
		s.subMu.RLock()
		out := make([]Reply, 0, (len(args)-1)*2)
		for _, ch := range args[1:] {
			out = append(out, BulkString(ch), IntReply(int64(len(s.subs[ch]))))
		}
		s.subMu.RUnlock()
		return ArrayReply(out)
	case "NUMPAT":
		if len(args) != 1 {
			return wrongArgs("pubsub|numpat")
		}
		return IntReply(s.numPat())
	default:
		return ErrorReply(fmt.Sprintf("ERR unknown subcommand '%s'", args[0]))
	}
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

func parseScanOpts(args []string) (pattern string, count int, err error) {
	pattern = "*"
	count = 10
	for i := 0; i < len(args); i++ {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			if i+1 >= len(args) {
				return "", 0, fmt.Errorf("ERR syntax error")
			}
			i++
			pattern = args[i]
		case "COUNT":
			if i+1 >= len(args) {
				return "", 0, fmt.Errorf("ERR syntax error")
			}
			i++
			c, err := strconv.Atoi(args[i])
			if err != nil || c <= 0 {
				return "", 0, fmt.Errorf("ERR value is not an integer or out of range")
			}
			count = c
		default:
			return "", 0, fmt.Errorf("ERR syntax error")
		}
	}
	return pattern, count, nil
}
