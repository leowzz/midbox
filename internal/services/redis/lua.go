package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/parse"
)

const defaultLuaTimeLimit = 5 * time.Second

type luaExecState struct {
	db       int
	persist  bool
	readOnly bool
	mutated  bool
}

type luaEngine struct {
	store     *Store
	timeLimit time.Duration

	cacheMu sync.RWMutex
	protos  map[string]*lua.FunctionProto

	vmPool sync.Pool

	// curExec is read/written exclusively while store.execMu.Lock() is held.
	curExec *luaExecState

	// activeMu guards cancellation metadata for concurrent SCRIPT KILL / Store.Close.
	activeMu      sync.Mutex
	activeRunning bool
	activeMutated bool
	activeCancel  context.CancelFunc
	activeKilled  bool
}

type cjsonNullType struct{}

var cjsonNullSentinel = &cjsonNullType{}

func newLuaEngine(store *Store, timeLimit time.Duration) *luaEngine {
	if timeLimit <= 0 {
		timeLimit = defaultLuaTimeLimit
	}
	le := &luaEngine{
		store:     store,
		timeLimit: timeLimit,
		protos:    make(map[string]*lua.FunctionProto),
	}
	le.vmPool.New = func() any {
		return le.newSandboxedVM()
	}
	return le
}

func (le *luaEngine) newSandboxedVM() *lua.LState {
	L := lua.NewState(lua.Options{
		SkipOpenLibs:        true,
		CallStackSize:       256,
		RegistrySize:        1024,
		IncludeGoStackTrace: false,
	})

	// Open only safe deterministic standard libraries matching Redis Lua 5.1.
	for _, pair := range []struct {
		name string
		fn   lua.LGFunction
	}{
		{lua.BaseLibName, lua.OpenBase},
		{lua.TabLibName, lua.OpenTable},
		{lua.StringLibName, lua.OpenString},
		{lua.MathLibName, lua.OpenMath},
	} {
		L.Push(L.NewFunction(pair.fn))
		L.Push(lua.LString(pair.name))
		L.Call(1, 0)
	}

	// Remove unsafe base functions that access the filesystem or host stdout.
	for _, banned := range []string{"dofile", "loadfile", "print", "module", "require"} {
		L.SetGlobal(banned, lua.LNil)
	}

	le.registerRedisLib(L)
	le.registerCJSONLib(L)
	le.registerBitLib(L)
	return L
}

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

func (le *luaEngine) compileScript(script string) (string, *lua.FunctionProto, error) {
	sum := sha1.Sum([]byte(script))
	sha := hex.EncodeToString(sum[:])

	le.cacheMu.RLock()
	proto, ok := le.protos[sha]
	le.cacheMu.RUnlock()
	if ok {
		return sha, proto, nil
	}

	chunk, err := parse.Parse(strings.NewReader(script), "<redis>")
	if err != nil {
		return sha, nil, fmt.Errorf("ERR Error compiling script (new function): %s", sanitizeRESPLine(err.Error()))
	}
	compiled, err := lua.Compile(chunk, "<redis>")
	if err != nil {
		return sha, nil, fmt.Errorf("ERR Error compiling script (new function): %s", sanitizeRESPLine(err.Error()))
	}

	le.cacheMu.Lock()
	le.protos[sha] = compiled
	le.cacheMu.Unlock()
	return sha, compiled, nil
}

func (le *luaEngine) lookupProto(sha string) (*lua.FunctionProto, bool) {
	le.cacheMu.RLock()
	proto, ok := le.protos[strings.ToLower(sha)]
	le.cacheMu.RUnlock()
	return proto, ok
}

func (le *luaEngine) evalProto(ctx execContext, sha string, proto *lua.FunctionProto, keys, argv []string, readOnly bool) Reply {
	L := le.vmPool.Get().(*lua.LState)
	reusable := true
	defer func() {
		L.SetTop(0)
		L.RemoveContext()
		if reusable {
			le.vmPool.Put(L)
		} else {
			L.Close()
		}
	}()

	runCtx, cancel := context.WithTimeout(context.Background(), le.timeLimit)
	defer cancel()
	L.SetContext(runCtx)

	exec := &luaExecState{
		db:       ctx.db,
		persist:  ctx.persist,
		readOnly: readOnly,
	}
	le.curExec = exec
	le.activeMu.Lock()
	le.activeRunning = true
	le.activeMutated = false
	le.activeCancel = cancel
	le.activeKilled = false
	le.activeMu.Unlock()

	defer func() {
		le.curExec = nil
		le.activeMu.Lock()
		le.activeRunning = false
		le.activeMutated = false
		le.activeCancel = nil
		le.activeKilled = false
		le.activeMu.Unlock()
	}()

	fn := L.NewFunctionFromProto(proto)

	// Per-invocation isolated environment backed by read-only lookup into the VM's clean globals.
	env := L.NewTable()
	mt := L.NewTable()
	mt.RawSetString("__index", L.G.Global)
	L.SetMetatable(env, mt)

	keysTbl := L.NewTable()
	for i, k := range keys {
		keysTbl.RawSetInt(i+1, lua.LString(k))
	}
	argvTbl := L.NewTable()
	for i, a := range argv {
		argvTbl.RawSetInt(i+1, lua.LString(a))
	}
	env.RawSetString("KEYS", keysTbl)
	env.RawSetString("ARGV", argvTbl)
	L.SetFEnv(fn, env)

	if err := L.CallByParam(lua.P{
		Fn:      fn,
		NRet:    1,
		Protect: true,
	}); err != nil {
		if runCtx.Err() != nil {
			reusable = false
			le.activeMu.Lock()
			killed := le.activeKilled
			le.activeMu.Unlock()
			if killed {
				msg := "ERR Script killed by user with SCRIPT KILL..."
				le.store.logger.WarnLimited("lua.error", msg, map[string]any{
					"script_sha": sha,
					"err":        msg,
				})
				return ErrorReply(msg)
			}
			msg := "ERR Script execution timed out"
			le.store.logger.WarnLimited("lua.timeout", msg, map[string]any{
				"script_sha": sha,
				"err":        msg,
			})
			return ErrorReply(msg)
		}
		msg := formatLuaError(err)
		le.store.logger.WarnLimited("lua.error", msg, map[string]any{
			"script_sha": sha,
			"err":        msg,
		})
		return ErrorReply(msg)
	}

	ret := L.Get(-1)
	L.Pop(1)
	return luaToReply(L, ret)
}

func sanitizeRESPLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}

func formatLuaError(err error) string {
	raw := strings.TrimSpace(err.Error())
	if idx := strings.IndexByte(raw, '\n'); idx >= 0 {
		raw = raw[:idx]
	}
	msg := sanitizeRESPLine(raw)
	if strings.HasPrefix(msg, "ERR ") || strings.HasPrefix(msg, "WRONGTYPE ") || strings.HasPrefix(msg, "NOSCRIPT ") {
		return msg
	}
	return "ERR Error running script: " + msg
}

func (le *luaEngine) Kill() Reply {
	le.activeMu.Lock()
	defer le.activeMu.Unlock()
	if !le.activeRunning || le.activeCancel == nil {
		return ErrorReply("NOTBUSY No scripts in execution right now.")
	}
	if le.activeMutated {
		return ErrorReply("UNKILLABLE Sorry the script already executed write commands against the dataset.")
	}
	le.activeKilled = true
	le.activeCancel()
	return replyOK
}

func (le *luaEngine) CancelAll() {
	le.activeMu.Lock()
	cancel := le.activeCancel
	le.activeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (le *luaEngine) Flush() {
	le.cacheMu.Lock()
	le.protos = make(map[string]*lua.FunctionProto)
	le.cacheMu.Unlock()
}

func (le *luaEngine) Exists(shas []string) Reply {
	le.cacheMu.RLock()
	defer le.cacheMu.RUnlock()
	out := make([]Reply, len(shas))
	for i, sha := range shas {
		if _, ok := le.protos[strings.ToLower(sha)]; ok {
			out[i] = replyOne
		} else {
			out[i] = replyZero
		}
	}
	return ArrayReply(out)
}

func (le *luaEngine) ScriptCount() int {
	le.cacheMu.RLock()
	defer le.cacheMu.RUnlock()
	return len(le.protos)
}

// --- Command handlers on Store ---

func parseEvalArgs(args []string, cmdName string) (target string, keys, argv []string, errReply *Reply) {
	if len(args) < 2 {
		r := wrongArgs(cmdName)
		return "", nil, nil, &r
	}
	numKeys, err := strconv.Atoi(args[1])
	if err != nil {
		r := ErrorReply("ERR value is not an integer or out of range")
		return "", nil, nil, &r
	}
	if numKeys < 0 {
		r := ErrorReply("ERR Number of keys can't be negative")
		return "", nil, nil, &r
	}
	if 2+numKeys > len(args) {
		r := ErrorReply("ERR Number of keys can't be greater than number of args")
		return "", nil, nil, &r
	}
	return args[0], args[2 : 2+numKeys], args[2+numKeys:], nil
}

func (s *Store) cmdEval(ctx execContext, args []string, readOnly bool) Reply {
	cmdName := "eval"
	if readOnly {
		cmdName = "eval_ro"
	}
	script, keys, argv, errRep := parseEvalArgs(args, cmdName)
	if errRep != nil {
		return *errRep
	}
	sha, proto, err := s.lua.compileScript(script)
	if err != nil {
		s.logger.WarnLimited("lua.error", err.Error(), map[string]any{
			"script_sha": sha,
			"err":        err.Error(),
		})
		return ErrorReply(err.Error())
	}
	return s.lua.evalProto(ctx, sha, proto, keys, argv, readOnly)
}

func (s *Store) cmdEvalSHA(ctx execContext, args []string, readOnly bool) Reply {
	cmdName := "evalsha"
	if readOnly {
		cmdName = "evalsha_ro"
	}
	sha, keys, argv, errRep := parseEvalArgs(args, cmdName)
	if errRep != nil {
		return *errRep
	}
	proto, ok := s.lua.lookupProto(sha)
	if !ok {
		return ErrorReply("NOSCRIPT No matching script. Please use EVAL.")
	}
	return s.lua.evalProto(ctx, strings.ToLower(sha), proto, keys, argv, readOnly)
}

func (s *Store) cmdScript(args []string) Reply {
	if len(args) < 1 {
		return wrongArgs("script")
	}
	sub := strings.ToUpper(args[0])
	switch sub {
	case "LOAD":
		if len(args) != 2 {
			return wrongArgs("script|load")
		}
		sha, _, err := s.lua.compileScript(args[1])
		if err != nil {
			s.logger.WarnLimited("lua.error", err.Error(), map[string]any{
				"script_sha": sha,
				"err":        err.Error(),
			})
			return ErrorReply(err.Error())
		}
		return BulkString(sha)
	case "EXISTS":
		return s.lua.Exists(args[1:])
	case "FLUSH":
		if len(args) > 2 {
			return wrongArgs("script|flush")
		}
		if len(args) == 2 {
			mode := strings.ToUpper(args[1])
			if mode != "ASYNC" && mode != "SYNC" {
				return ErrorReply("ERR SCRIPT FLUSH only support SYNC|ASYNC option")
			}
		}
		s.lua.Flush()
		return replyOK
	case "KILL":
		if len(args) != 1 {
			return wrongArgs("script|kill")
		}
		return s.lua.Kill()
	default:
		return ErrorReply(fmt.Sprintf("ERR Unknown subcommand or wrong number of arguments for 'SCRIPT %s'", args[0]))
	}
}

// --- cjson module ---

func (le *luaEngine) registerCJSONLib(L *lua.LState) {
	nullUD := L.NewUserData()
	nullUD.Value = cjsonNullSentinel

	mod := L.NewTable()
	mod.RawSetString("null", nullUD)
	L.SetFuncs(mod, map[string]lua.LGFunction{
		"encode": func(L *lua.LState) int {
			val := L.CheckAny(1)
			goVal, err := luaToGoJSON(val, 0)
			if err != nil {
				L.RaiseError("cjson.encode: %v", err)
				return 0
			}
			b, err := json.Marshal(goVal)
			if err != nil {
				L.RaiseError("cjson.encode: %v", err)
				return 0
			}
			L.Push(lua.LString(b))
			return 1
		},
		"decode": func(L *lua.LState) int {
			raw := L.CheckString(1)
			var parsed any
			dec := json.NewDecoder(strings.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&parsed); err != nil {
				L.RaiseError("cjson.decode: %v", err)
				return 0
			}
			L.Push(goJSONToLua(L, parsed, nullUD))
			return 1
		},
	})
	L.SetGlobal("cjson", mod)
}

func luaToGoJSON(v lua.LValue, depth int) (any, error) {
	if depth > 64 {
		return nil, errors.New("maximum nesting depth exceeded")
	}
	switch val := v.(type) {
	case *lua.LNilType:
		return nil, nil
	case lua.LBool:
		return bool(val), nil
	case lua.LNumber:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("cannot serialise NaN or Infinity")
		}
		return f, nil
	case lua.LString:
		return string(val), nil
	case *lua.LUserData:
		if val.Value == cjsonNullSentinel {
			return nil, nil
		}
		return nil, errors.New("cannot serialise userdata")
	case *lua.LTable:
		maxIdx := 0
		count := 0
		isArray := true
		val.ForEach(func(k, _ lua.LValue) {
			count++
			if !isArray {
				return
			}
			num, ok := k.(lua.LNumber)
			if !ok {
				isArray = false
				return
			}
			f := float64(num)
			if f < 1 || f != math.Trunc(f) || f > math.MaxInt32 {
				isArray = false
				return
			}
			idx := int(f)
			if idx > maxIdx {
				maxIdx = idx
			}
		})
		if count == 0 {
			// Empty table encodes as JSON object {} in Redis cjson.
			return map[string]any{}, nil
		}
		if isArray && maxIdx == count {
			arr := make([]any, count)
			for i := 1; i <= count; i++ {
				item, err := luaToGoJSON(val.RawGetInt(i), depth+1)
				if err != nil {
					return nil, err
				}
				arr[i-1] = item
			}
			return arr, nil
		}
		obj := make(map[string]any, count)
		var convErr error
		val.ForEach(func(k, elem lua.LValue) {
			if convErr != nil {
				return
			}
			var keyStr string
			switch kt := k.(type) {
			case lua.LString:
				keyStr = string(kt)
			case lua.LNumber:
				keyStr = kt.String()
			default:
				convErr = errors.New("table key must be string or number")
				return
			}
			item, err := luaToGoJSON(elem, depth+1)
			if err != nil {
				convErr = err
				return
			}
			obj[keyStr] = item
		})
		if convErr != nil {
			return nil, convErr
		}
		return obj, nil
	default:
		return nil, fmt.Errorf("cannot serialise type %s", v.Type().String())
	}
}

func goJSONToLua(L *lua.LState, v any, nullUD *lua.LUserData) lua.LValue {
	switch val := v.(type) {
	case nil:
		return nullUD
	case bool:
		return lua.LBool(val)
	case json.Number:
		f, _ := val.Float64()
		return lua.LNumber(f)
	case float64:
		return lua.LNumber(val)
	case string:
		return lua.LString(val)
	case []any:
		tbl := L.NewTable()
		for i, item := range val {
			tbl.RawSetInt(i+1, goJSONToLua(L, item, nullUD))
		}
		return tbl
	case map[string]any:
		tbl := L.NewTable()
		for k, item := range val {
			tbl.RawSetString(k, goJSONToLua(L, item, nullUD))
		}
		return tbl
	default:
		return lua.LNil
	}
}

// --- LuaBitOp (bit) module ---

func (le *luaEngine) registerBitLib(L *lua.LState) {
	toInt32 := func(v lua.LNumber) int32 {
		return int32(int64(float64(v)))
	}
	mod := L.NewTable()
	L.SetFuncs(mod, map[string]lua.LGFunction{
		"tobit": func(L *lua.LState) int {
			L.Push(lua.LNumber(toInt32(L.CheckNumber(1))))
			return 1
		},
		"bnot": func(L *lua.LState) int {
			L.Push(lua.LNumber(^toInt32(L.CheckNumber(1))))
			return 1
		},
		"band": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res &= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"bor": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res |= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"bxor": func(L *lua.LState) int {
			res := toInt32(L.CheckNumber(1))
			for i := 2; i <= L.GetTop(); i++ {
				res ^= toInt32(L.CheckNumber(i))
			}
			L.Push(lua.LNumber(res))
			return 1
		},
		"lshift": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(x << n)))
			return 1
		},
		"rshift": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(x >> n)))
			return 1
		},
		"arshift": func(L *lua.LState) int {
			x := toInt32(L.CheckNumber(1))
			n := uint(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(x >> n))
			return 1
		},
		"rol": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := int(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(bits.RotateLeft32(x, n))))
			return 1
		},
		"ror": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := int(toInt32(L.CheckNumber(2))) & 31
			L.Push(lua.LNumber(int32(bits.RotateLeft32(x, -n))))
			return 1
		},
		"bswap": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			L.Push(lua.LNumber(int32(bits.ReverseBytes32(x))))
			return 1
		},
		"tohex": func(L *lua.LState) int {
			x := uint32(toInt32(L.CheckNumber(1)))
			n := 8
			if L.GetTop() >= 2 {
				n = int(toInt32(L.CheckNumber(2)))
			}
			upper := false
			if n < 0 {
				upper = true
				n = -n
			}
			if n < 1 {
				n = 1
			}
			if n > 8 {
				n = 8
			}
			format := fmt.Sprintf("%%0%dx", n)
			if upper {
				format = fmt.Sprintf("%%0%dX", n)
			}
			s := fmt.Sprintf(format, x)
			if len(s) > n {
				s = s[len(s)-n:]
			}
			L.Push(lua.LString(s))
			return 1
		},
	})
	L.SetGlobal("bit", mod)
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
