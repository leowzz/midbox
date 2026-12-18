package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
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
