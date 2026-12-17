package redis

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func TestLuaEvalBasicAndTypeConversions(t *testing.T) {
	store := newStore(16, nil)
	defer store.Close()

	// Return true -> :1, false/nil -> NilBulkString, float -> truncated int, table -> array
	if r := store.Execute(0, []string{"EVAL", "return true", "0"}, false); r.Type != ReplyInteger || r.Int != 1 {
		t.Fatalf("return true: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return false", "0"}, false); r.Type != ReplyBulkString || !r.Null {
		t.Fatalf("return false: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return nil", "0"}, false); r.Type != ReplyBulkString || !r.Null {
		t.Fatalf("return nil: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return 42.9", "0"}, false); r.Type != ReplyInteger || r.Int != 42 {
		t.Fatalf("return 42.9: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return -3.8", "0"}, false); r.Type != ReplyInteger || r.Int != -3 {
		t.Fatalf("return -3.8: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return redis.status_reply('PONG')", "0"}, false); r.Type != ReplySimpleString || r.Str != "PONG" {
		t.Fatalf("status_reply: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return redis.error_reply('ERR custom boom')", "0"}, false); r.Type != ReplyError || r.Str != "ERR custom boom" {
		t.Fatalf("error_reply: got %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL", "return {KEYS[1], ARGV[1], 7, nil, 'ignored'}", "1", "k1", "v1"}, false); r.Type != ReplyArray || len(r.Array) != 3 {
		t.Fatalf("array truncation on nil: got %+v", r)
	}

	// Missing key returns false in Lua (not nil!)
	r := store.Execute(0, []string{"EVAL", "return redis.call('GET', KEYS[1]) == false", "1", "nonexistent"}, false)
	if r.Type != ReplyInteger || r.Int != 1 {
		t.Fatalf("missing GET should be false in Lua, got %+v", r)
	}

	// Global isolation across invocations (setting x in call 1 must NOT leak into call 2)
	store.Execute(0, []string{"EVAL", "leaked = 'secret'; return leaked", "0"}, false)
	r = store.Execute(0, []string{"EVAL", "return leaked == nil", "0"}, false)
	if r.Type != ReplyInteger || r.Int != 1 {
		t.Fatalf("expected isolated env across EVAL calls, got %+v", r)
	}
}

func TestLuaScriptCacheEvalSHACallAndPCall(t *testing.T) {
	store := newStore(16, nil)
	defer store.Close()

	// Distributed lock CAS release script
	unlockScript := `
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
else
	return 0
end`

	shaRep := store.Execute(0, []string{"SCRIPT", "LOAD", unlockScript}, false)
	if shaRep.Type != ReplyBulkString || len(shaRep.Str) != 40 {
		t.Fatalf("SCRIPT LOAD: got %+v", shaRep)
	}
	sha := shaRep.Str

	// Verify sha1hex helper matches SCRIPT LOAD
	hexRep := store.Execute(0, []string{"EVAL", "return redis.sha1hex(ARGV[1])", "0", unlockScript}, false)
	if hexRep.Str != sha {
		t.Fatalf("redis.sha1hex=%q != SCRIPT LOAD %q", hexRep.Str, sha)
	}

	existsRep := store.Execute(0, []string{"SCRIPT", "EXISTS", sha, strings.ToUpper(sha), "0000000000000000000000000000000000000000"}, false)
	if existsRep.Type != ReplyArray || len(existsRep.Array) != 3 || existsRep.Array[0].Int != 1 || existsRep.Array[1].Int != 1 || existsRep.Array[2].Int != 0 {
		t.Fatalf("SCRIPT EXISTS: got %+v", existsRep)
	}

	store.Execute(0, []string{"SET", "lock:order:1", "tok-abc"}, false)
	// Wrong token -> 0
	if r := store.Execute(0, []string{"EVALSHA", sha, "1", "lock:order:1", "tok-wrong"}, false); r.Int != 0 {
		t.Fatalf("wrong lock token expected 0, got %+v", r)
	}
	// Right token -> 1 & deleted
	if r := store.Execute(0, []string{"EVALSHA", sha, "1", "lock:order:1", "tok-abc"}, false); r.Int != 1 {
		t.Fatalf("matching lock token expected 1, got %+v", r)
	}
	if r := store.Execute(0, []string{"EXISTS", "lock:order:1"}, false); r.Int != 0 {
		t.Fatalf("expected lock key deleted")
	}

	// redis.call propagates error, redis.pcall catches error into {err=...}
	store.Execute(0, []string{"SET", "strkey", "abc"}, false)
	callErr := store.Execute(0, []string{"EVAL", "return redis.call('HGET', KEYS[1], 'f')", "1", "strkey"}, false)
	if callErr.Type != ReplyError || !strings.Contains(callErr.Str, "WRONGTYPE") {
		t.Fatalf("expected WRONGTYPE from redis.call, got %+v", callErr)
	}
	pcallOk := store.Execute(0, []string{"EVAL", "local r = redis.pcall('HGET', KEYS[1], 'f'); return r.err", "1", "strkey"}, false)
	if pcallOk.Type != ReplyBulkString || !strings.Contains(pcallOk.Str, "WRONGTYPE") {
		t.Fatalf("expected pcall to capture WRONGTYPE, got %+v", pcallOk)
	}

	// SCRIPT FLUSH clears cache -> NOSCRIPT
	if r := store.Execute(0, []string{"SCRIPT", "FLUSH", "SYNC"}, false); r.Type != ReplySimpleString || r.Str != "OK" {
		t.Fatalf("SCRIPT FLUSH: got %+v", r)
	}
	noScript := store.Execute(0, []string{"EVALSHA", sha, "1", "lock:order:1", "tok-abc"}, false)
	if noScript.Type != ReplyError || !strings.HasPrefix(noScript.Str, "NOSCRIPT") {
		t.Fatalf("expected NOSCRIPT after FLUSH, got %+v", noScript)
	}
}

func TestLuaSlidingWindowRateLimiterCJSONAndBit(t *testing.T) {
	store := newStore(16, nil)
	defer store.Close()

	// Sliding window rate limiter using ZREMRANGEBYSCORE + ZCARD + ZADD + PEXPIRE
	rlScript := `
redis.replicate_commands()
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
local count = redis.call('ZCARD', key)
if count >= limit then
	return 0
end
redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window)
return 1`

	for i := 1; i <= 3; i++ {
		r := store.Execute(0, []string{"EVAL", rlScript, "1", "rl:u1", strconv.Itoa(1000 + i), "1000", "2", fmt.Sprintf("req-%d", i)}, false)
		want := int64(1)
		if i == 3 {
			want = 0
		}
		if r.Type != ReplyInteger || r.Int != want {
			t.Fatalf("req %d: got %+v want %d", i, r, want)
		}
	}
	// After window moves past 2001, allowed again
	r := store.Execute(0, []string{"EVAL", rlScript, "1", "rl:u1", "2500", "1000", "2", "req-4"}, false)
	if r.Type != ReplyInteger || r.Int != 1 {
		t.Fatalf("req 4 after window expiry: got %+v", r)
	}

	// cjson encode/decode/null
	cjsonScript := `
local obj = cjson.decode(ARGV[1])
if obj.extra ~= cjson.null then return 'bad-null' end
obj.count = obj.count + 1
obj.tags[2] = 'lua'
obj.empty = {}
return cjson.encode(obj)`
	jr := store.Execute(0, []string{"EVAL", cjsonScript, "0", `{"count":4,"tags":["go","redis"],"extra":null}`}, false)
	if jr.Type != ReplyBulkString || !strings.Contains(jr.Str, `"count":5`) || !strings.Contains(jr.Str, `"lua"`) || !strings.Contains(jr.Str, `"empty":{}`) {
		t.Fatalf("cjson roundtrip failed: got %+v", jr)
	}

	// bit library
	br := store.Execute(0, []string{"EVAL", "return {bit.band(0x0f, 0x33), bit.bor(1, 2), bit.lshift(1, 4), bit.tohex(255, 4)}", "0"}, false)
	if br.Type != ReplyArray || len(br.Array) != 4 || br.Array[0].Int != 3 || br.Array[1].Int != 3 || br.Array[2].Int != 16 || br.Array[3].Str != "00ff" {
		t.Fatalf("bit library failed: got %+v", br)
	}
}

func TestLuaReadOnlySandboxTimeoutKillAndAtomicity(t *testing.T) {
	store := newStoreWithLuaLimit(16, nil, 120*time.Millisecond)
	defer store.Close()

	store.Execute(0, []string{"SET", "k", "hello"}, false)

	// EVAL_RO allows reads, rejects writes
	if r := store.Execute(0, []string{"EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "k"}, false); r.Type != ReplyBulkString || r.Str != "hello" {
		t.Fatalf("EVAL_RO read failed: %+v", r)
	}
	if r := store.Execute(0, []string{"EVAL_RO", "return redis.call('SET', KEYS[1], 'nope')", "1", "k"}, false); r.Type != ReplyError || !strings.Contains(r.Str, "read-only") {
		t.Fatalf("EVAL_RO should reject write: %+v", r)
	}

	// Sandbox blocks os / io / dofile / loadfile
	if r := store.Execute(0, []string{"EVAL", "return {os == nil, io == nil, dofile == nil, loadfile == nil}", "0"}, false); r.Type != ReplyArray || len(r.Array) != 4 {
		t.Fatalf("sandbox check failed: %+v", r)
	} else {
		for i, item := range r.Array {
			if item.Int != 1 {
				t.Fatalf("sandbox item %d was not nil", i)
			}
		}
	}

	// Infinite loop times out cleanly and does not poison VM pool
	t0 := time.Now()
	toRep := store.Execute(0, []string{"EVAL", "while true do end", "0"}, false)
	if toRep.Type != ReplyError || !strings.Contains(toRep.Str, "timed out") {
		t.Fatalf("expected timeout error, got %+v", toRep)
	}
	if time.Since(t0) > 2*time.Second {
		t.Fatalf("timeout took too long: %v", time.Since(t0))
	}
	// Subsequent script works fine
	if r := store.Execute(0, []string{"EVAL", "return 'alive'", "0"}, false); r.Str != "alive" {
		t.Fatalf("store unhealthy after timeout: %+v", r)
	}

	// SCRIPT KILL interrupts an active read-only infinite loop
	store2 := newStoreWithLuaLimit(16, nil, 5*time.Second)
	defer store2.Close()

	if r := store2.Execute(0, []string{"SCRIPT", "KILL"}, false); r.Type != ReplyError || !strings.HasPrefix(r.Str, "NOTBUSY") {
		t.Fatalf("expected NOTBUSY when idle, got %+v", r)
	}

	resCh := make(chan Reply, 1)
	go func() {
		resCh <- store2.Execute(0, []string{"EVAL", "while true do end", "0"}, false)
	}()
	deadline := time.Now().Add(2 * time.Second)
	killed := false
	for time.Now().Before(deadline) {
		r := store2.Execute(0, []string{"SCRIPT", "KILL"}, false)
		if r.Type == ReplySimpleString && r.Str == "OK" {
			killed = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !killed {
		t.Fatalf("SCRIPT KILL did not interrupt running script")
	}
	loopRep := <-resCh
	if loopRep.Type != ReplyError || !strings.Contains(loopRep.Str, "killed") {
		t.Fatalf("expected killed error from loop script, got %+v", loopRep)
	}

	// Atomicity under concurrent clients: stock decrement from 100 by 8 goroutines x 20 requests -> exactly 100 succeed
	store2.Execute(0, []string{"SET", "stock", "100"}, false)
	decrScript := `
local v = tonumber(redis.call('GET', KEYS[1]) or '0')
if v <= 0 then return 0 end
redis.call('DECR', KEYS[1])
return 1`
	sha := store2.Execute(0, []string{"SCRIPT", "LOAD", decrScript}, false).Str

	var wg sync.WaitGroup
	var mu sync.Mutex
	var succeeded int
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localOK := 0
			for i := 0; i < 20; i++ {
				if store2.Execute(0, []string{"EVALSHA", sha, "1", "stock"}, false).Int == 1 {
					localOK++
				}
			}
			mu.Lock()
			succeeded += localOK
			mu.Unlock()
		}()
	}
	wg.Wait()
	if succeeded != 100 {
		t.Fatalf("expected exactly 100 atomic decrements, got %d", succeeded)
	}
	if rem := store2.Execute(0, []string{"GET", "stock"}, false); rem.Str != "0" {
		t.Fatalf("expected remaining stock=0, got %+v", rem)
	}
}

func luaFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestLuaAOFEffectsPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	port := luaFreePort(t)
	opts := core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": true, "fsync": "always", "databases": 16},
	}

	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), opts); err != nil {
		t.Fatalf("start svc1: %v", err)
	}
	script := `
redis.call('SET', KEYS[1], ARGV[1])
redis.call('HINCRBY', KEYS[2], 'hits', 3)
redis.call('ZADD', KEYS[3], 100, 'alice', 200, 'bob')
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', 150)
return 'saved'`
	rep := svc1.store.Execute(0, []string{"EVAL", script, "3", "lua:k", "lua:h", "lua:z", "persisted-val"}, true)
	if rep.Str != "saved" {
		t.Fatalf("EVAL failed: %+v", rep)
	}
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}

	// Restart from the same DataDir (AOF file must replay exact effects)
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), opts); err != nil {
		t.Fatalf("start svc2: %v", err)
	}
	defer svc2.Stop(context.Background())

	if r := svc2.store.Execute(0, []string{"GET", "lua:k"}, false); r.Str != "persisted-val" {
		t.Fatalf("after restart GET lua:k = %+v", r)
	}
	if r := svc2.store.Execute(0, []string{"HGET", "lua:h", "hits"}, false); r.Str != "3" {
		t.Fatalf("after restart HGET lua:h hits = %+v", r)
	}
	if r := svc2.store.Execute(0, []string{"ZRANGE", "lua:z", "0", "-1"}, false); len(r.Array) != 1 || r.Array[0].Str != "bob" {
		t.Fatalf("after restart ZRANGE lua:z = %+v (aof=%s)", r, filepath.Join(dir, "appendonly.aof"))
	}
}

func BenchmarkLuaUnlockScript(b *testing.B) {
	store := newStore(16, nil)
	defer store.Close()

	script := `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`
	sha := store.Execute(0, []string{"SCRIPT", "LOAD", script}, false).Str
	store.Execute(0, []string{"SET", "lock:bench", "other-owner"}, false)

	args := []string{"EVALSHA", sha, "1", "lock:bench", "wrong-owner"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Execute(0, args, false)
	}
}

func BenchmarkLuaSlidingWindowRateLimit(b *testing.B) {
	store := newStore(16, nil)
	defer store.Close()

	script := `
local key = KEYS[1]
local now = tonumber(ARGV[1])
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - 60000)
local c = redis.call('ZCARD', key)
if c < 1000 then
	redis.call('ZADD', key, now, ARGV[2])
	return 1
end
return 0`
	sha := store.Execute(0, []string{"SCRIPT", "LOAD", script}, false).Str

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Execute(0, []string{"EVALSHA", sha, "1", "rl:bench", strconv.Itoa(100000 + i), strconv.Itoa(i % 200)}, false)
	}
}
