package redis

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	lua "github.com/yuin/gopher-lua"
)

func (le *luaEngine) registerRedisLib(L *lua.LState) {
	mod := L.NewTable()
	L.SetFuncs(mod, map[string]lua.LGFunction{
		"call": func(L *lua.LState) int {
			return le.luaRedisCall(L, false)
		},
		"pcall": func(L *lua.LState) int {
			return le.luaRedisCall(L, true)
		},
		"error_reply": func(L *lua.LState) int {
			msg := L.CheckString(1)
			tbl := L.NewTable()
			tbl.RawSetString("err", lua.LString(msg))
			L.Push(tbl)
			return 1
		},
		"status_reply": func(L *lua.LState) int {
			msg := L.CheckString(1)
			tbl := L.NewTable()
			tbl.RawSetString("ok", lua.LString(msg))
			L.Push(tbl)
			return 1
		},
		"sha1hex": func(L *lua.LState) int {
			s := L.CheckString(1)
			sum := sha1.Sum([]byte(s))
			L.Push(lua.LString(hex.EncodeToString(sum[:])))
			return 1
		},
		"log": func(L *lua.LState) int {
			return 0
		},
		"replicate_commands": func(L *lua.LState) int {
			// MidBox always persists via Effects Replication (Redis 7 default).
			L.Push(lua.LTrue)
			return 1
		},
		"set_repl": func(L *lua.LState) int {
			return 0
		},
	})
	mod.RawSetString("LOG_DEBUG", lua.LNumber(0))
	mod.RawSetString("LOG_VERBOSE", lua.LNumber(1))
	mod.RawSetString("LOG_NOTICE", lua.LNumber(2))
	mod.RawSetString("LOG_WARNING", lua.LNumber(3))
	mod.RawSetString("REPL_NONE", lua.LNumber(0))
	mod.RawSetString("REPL_AOF", lua.LNumber(1))
	mod.RawSetString("REPL_SLAVE", lua.LNumber(2))
	mod.RawSetString("REPL_REPLICA", lua.LNumber(2))
	mod.RawSetString("REPL_ALL", lua.LNumber(3))
	L.SetGlobal("redis", mod)
}

func (le *luaEngine) luaRedisCallMode(L *lua.LState, protected bool) int {
	exec := le.curExec
	if exec == nil {
		L.RaiseError("ERR redis.call invoked outside script execution")
		return 0
	}
	n := L.GetTop()
	if n < 1 {
		if protected {
			tbl := L.NewTable()
			tbl.RawSetString("err", lua.LString("Please specify at least one argument for this redis lib call"))
			L.Push(tbl)
			return 1
		}
		L.RaiseError("Please specify at least one argument for this redis lib call")
		return 0
	}

	args := make([]string, n)
	for i := 1; i <= n; i++ {
		s, err := luaArgToRedisString(L.Get(i))
		if err != nil {
			if protected {
				tbl := L.NewTable()
				tbl.RawSetString("err", lua.LString(err.Error()))
				L.Push(tbl)
				return 1
			}
			L.RaiseError("%s", err.Error())
			return 0
		}
		args[i-1] = s
	}

	cmd := strings.ToUpper(args[0])
	if isDisallowedInScript(cmd) {
		msg := fmt.Sprintf("ERR This Redis command is not allowed from script: %s", strings.ToLower(cmd))
		if protected {
			tbl := L.NewTable()
			tbl.RawSetString("err", lua.LString(msg))
			L.Push(tbl)
			return 1
		}
		L.RaiseError("%s", msg)
		return 0
	}

	if cmd == "SELECT" {
		if len(args) != 2 {
			rep := wrongArgs("select")
			return pushRedisReplyToLua(L, rep, protected)
		}
		idx, err := strconv.Atoi(args[1])
		if err != nil || idx < 0 || idx >= len(le.store.dbs) {
			rep := ErrorReply("ERR DB index is out of range")
			return pushRedisReplyToLua(L, rep, protected)
		}
		exec.db = idx
		return pushRedisReplyToLua(L, replyOK, protected)
	}

	isWrite := isWriteCommand(cmd)
	if exec.readOnly && isWrite {
		msg := "ERR Write commands are not allowed from read-only scripts."
		if protected {
			tbl := L.NewTable()
			tbl.RawSetString("err", lua.LString(msg))
			L.Push(tbl)
			return 1
		}
		L.RaiseError("%s", msg)
		return 0
	}

	rep := le.store.executeInternal(exec.db, args, exec.persist)
	if isWrite && rep.Type != ReplyError {
		if !exec.mutated {
			exec.mutated = true
			le.activeMu.Lock()
			le.activeMutated = true
			le.activeMu.Unlock()
		}
	}
	return pushRedisReplyToLua(L, rep, protected)
}

func (le *luaEngine) luaRedisCall(L *lua.LState, protected bool) int {
	return le.luaRedisCallMode(L, protected)
}

func pushRedisReplyToLua(L *lua.LState, rep Reply, protected bool) int {
	if rep.Type == ReplyError {
		if protected {
			tbl := L.NewTable()
			tbl.RawSetString("err", lua.LString(rep.Str))
			L.Push(tbl)
			return 1
		}
		L.RaiseError("%s", rep.Str)
		return 0
	}
	L.Push(replyToLua(L, rep))
	return 1
}

func luaArgToRedisString(v lua.LValue) (string, error) {
	switch val := v.(type) {
	case lua.LString:
		return string(val), nil
	case lua.LNumber:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", errors.New("Lua redis lib command arguments must be strings or integers")
		}
		if f == math.Trunc(f) && f >= math.MinInt64 && f <= math.MaxInt64 {
			return strconv.FormatInt(int64(f), 10), nil
		}
		return strconv.FormatFloat(f, 'g', 17, 64), nil
	default:
		return "", errors.New("Lua redis lib command arguments must be strings or integers")
	}
}

func replyToLua(L *lua.LState, rep Reply) lua.LValue {
	switch rep.Type {
	case ReplyInteger:
		return lua.LNumber(rep.Int)
	case ReplyBulkString:
		if rep.Null {
			return lua.LFalse
		}
		return lua.LString(rep.Str)
	case ReplySimpleString:
		tbl := L.NewTable()
		tbl.RawSetString("ok", lua.LString(rep.Str))
		return tbl
	case ReplyError:
		tbl := L.NewTable()
		tbl.RawSetString("err", lua.LString(rep.Str))
		return tbl
	case ReplyArray:
		if rep.Null {
			return lua.LFalse
		}
		tbl := L.NewTable()
		for i, item := range rep.Array {
			tbl.RawSetInt(i+1, replyToLua(L, item))
		}
		return tbl
	default:
		return lua.LFalse
	}
}

func luaToReply(L *lua.LState, val lua.LValue) Reply {
	switch v := val.(type) {
	case *lua.LNilType:
		return NullBulk()
	case lua.LBool:
		if bool(v) {
			return replyOne
		}
		return NullBulk()
	case lua.LNumber:
		return IntReply(int64(float64(v)))
	case lua.LString:
		return BulkString(string(v))
	case *lua.LTable:
		if errVal := v.RawGetString("err"); errVal != lua.LNil {
			if s, ok := errVal.(lua.LString); ok {
				return ErrorReply(sanitizeRESPLine(string(s)))
			}
		}
		if okVal := v.RawGetString("ok"); okVal != lua.LNil {
			if s, ok := okVal.(lua.LString); ok {
				return SimpleString(sanitizeRESPLine(string(s)))
			}
		}
		out := make([]Reply, 0)
		for i := 1; ; i++ {
			elem := v.RawGetInt(i)
			if elem == lua.LNil {
				break
			}
			out = append(out, luaToReply(L, elem))
		}
		return ArrayReply(out)
	default:
		return NullBulk()
	}
}

func isDisallowedInScript(cmd string) bool {
	switch cmd {
	case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE",
		"MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
		"BLPOP", "BRPOP",
		"EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "SCRIPT",
		"AUTH", "QUIT", "HELLO", "CLIENT", "BGREWRITEAOF", "SAVE":
		return true
	default:
		return false
	}
}

func isWriteCommand(cmd string) bool {
	switch cmd {
	case "SET", "SETEX", "PSETEX", "SETNX", "MSET", "MSETNX", "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT",
		"APPEND", "GETSET", "GETDEL", "GETEX", "SETRANGE",
		"SETBIT", "BITOP",
		"DEL", "UNLINK", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST", "RENAME", "RENAMENX", "COPY",
		"FLUSHDB", "FLUSHALL",
		"HSET", "HMSET", "HSETNX", "HDEL", "HINCRBY", "HINCRBYFLOAT",
		"LPUSH", "RPUSH", "LPOP", "RPOP", "BLPOP", "BRPOP", "LSET", "LREM", "LTRIM",
		"SADD", "SREM", "SPOP", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE",
		"ZADD", "ZREM", "ZINCRBY", "ZREMRANGEBYSCORE", "ZREMRANGEBYRANK",
		"ZPOPMIN", "ZPOPMAX", "ZINTERSTORE", "ZUNIONSTORE",
		"XADD", "XDEL", "XTRIM", "XGROUP", "XREADGROUP", "XACK",
		"PUBLISH":
		return true
	default:
		return false
	}
}
