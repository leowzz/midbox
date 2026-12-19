package redis

import (
	"context"
	"fmt"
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
	case "XINFO":
		return s.cmdXInfo(ctx, args[1:])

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
		return s.cmdConfig(args[1:])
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

func (s *Store) defaultConfig() map[string]string {
	appendOnly := "no"
	appendFsync := "everysec"
	if s.aof != nil {
		appendOnly = "yes"
		if s.aof.fsync != "" {
			appendFsync = s.aof.fsync
		}
	}
	luaLimitMs := defaultLuaTimeLimit.Milliseconds()
	if s.lua != nil && s.lua.timeLimit > 0 {
		luaLimitMs = s.lua.timeLimit.Milliseconds()
	}
	return map[string]string{
		"appendonly":                  appendOnly,
		"appendfsync":                 appendFsync,
		"save":                        "",
		"databases":                   strconv.Itoa(len(s.dbs)),
		"auto-aof-rewrite-min-size":   strconv.FormatInt(16*1024*1024, 10),
		"auto-aof-rewrite-percentage": "100",
		"lua-time-limit":              strconv.FormatInt(luaLimitMs, 10),
		"maxmemory":                   "0",
		"maxmemory-policy":            "noeviction",
		"bind":                        "127.0.0.1",
		"port":                        "6379",
		"dir":                         "",
		"appendfilename":              "appendonly.aof",
		"requirepass":                 "",
	}
}

func (s *Store) cmdConfig(args []string) Reply {
	if len(args) == 0 {
		return wrongArgs("config")
	}
	switch strings.ToUpper(args[0]) {
	case "GET":
		if len(args) < 2 {
			return wrongArgs("config")
		}
		var cfg map[string]string
		if s.configFn != nil {
			cfg = s.configFn()
		} else {
			cfg = s.defaultConfig()
		}
		patterns := make([]string, len(args)-1)
		for i, p := range args[1:] {
			patterns[i] = strings.ToLower(p)
		}
		matched := make([]string, 0, len(cfg))
		for k := range cfg {
			lk := strings.ToLower(k)
			for _, pat := range patterns {
				if globMatch(pat, lk) {
					matched = append(matched, k)
					break
				}
			}
		}
		sort.Strings(matched)
		out := make([]Reply, 0, len(matched)*2)
		for _, k := range matched {
			out = append(out, BulkString(k), BulkString(cfg[k]))
		}
		return ArrayReply(out)
	case "SET":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			return wrongArgs("config")
		}
		return replyOK
	case "RESETSTAT", "REWRITE":
		if len(args) != 1 {
			return wrongArgs("config")
		}
		return replyOK
	default:
		return ErrorReply(fmt.Sprintf("ERR unknown subcommand '%s'", args[0]))
	}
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
