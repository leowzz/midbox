package smoke

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// --- Minimal Pure-Stdlib RESP2 TCP Client ---

type respValue struct {
	kind  byte // '+', '-', ':', '$', '*'
	str   string
	num   int64
	isNil bool
	arr   []respValue
}

type respClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dialRESP(t *testing.T, addr string) *respClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial redis %s: %v", addr, err)
	}
	return &respClient{t: t, conn: conn, r: bufio.NewReader(conn)}
}

func (c *respClient) close() {
	_ = c.conn.Close()
}

func (c *respClient) send(args ...string) {
	c.t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c.conn, b.String()); err != nil {
		c.t.Fatalf("redis write %v: %v", args, err)
	}
}

func (c *respClient) read() respValue {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	v, err := readRESPValue(c.r)
	if err != nil {
		c.t.Fatalf("redis read: %v", err)
	}
	return v
}

func (c *respClient) cmd(args ...string) respValue {
	c.t.Helper()
	c.send(args...)
	return c.read()
}

func readRESPValue(r *bufio.Reader) (respValue, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return respValue{}, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return respValue{}, fmt.Errorf("empty RESP line")
	}
	kind := line[0]
	rest := line[1:]
	switch kind {
	case '+', '-':
		return respValue{kind: kind, str: rest}, nil
	case ':':
		n, err := strconv.ParseInt(rest, 10, 64)
		return respValue{kind: ':', num: n}, err
	case '$':
		n, err := strconv.Atoi(rest)
		if err != nil {
			return respValue{}, err
		}
		if n < 0 {
			return respValue{kind: '$', isNil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return respValue{}, err
		}
		return respValue{kind: '$', str: string(buf[:n])}, nil
	case '*':
		n, err := strconv.Atoi(rest)
		if err != nil {
			return respValue{}, err
		}
		if n < 0 {
			return respValue{kind: '*', isNil: true}, nil
		}
		arr := make([]respValue, n)
		for i := 0; i < n; i++ {
			v, err := readRESPValue(r)
			if err != nil {
				return respValue{}, err
			}
			arr[i] = v
		}
		return respValue{kind: '*', arr: arr}, nil
	default:
		return respValue{}, fmt.Errorf("unknown RESP prefix %q", kind)
	}
}

func TestSmokeRedis(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "redis", map[string]any{
		"aof":       true,
		"fsync":     "always",
		"databases": 16,
		"password":  "",
	})

	t.Run("protocol/strings_and_ttl", func(t *testing.T) {
		c := dialRESP(t, addr)
		defer c.close()

		if v := c.cmd("PING"); v.kind != '+' || v.str != "PONG" {
			t.Fatalf("PING got %+v", v)
		}
		if v := c.cmd("SET", "smoke:k1", "hello"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SET got %+v", v)
		}
		if v := c.cmd("GET", "smoke:k1"); v.kind != '$' || v.str != "hello" {
			t.Fatalf("GET got %+v", v)
		}
		if v := c.cmd("MSET", "smoke:m1", "v1", "smoke:m2", "v2"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("MSET got %+v", v)
		}
		mget := c.cmd("MGET", "smoke:m1", "smoke:m2", "smoke:missing")
		if mget.kind != '*' || len(mget.arr) != 3 || mget.arr[0].str != "v1" || mget.arr[1].str != "v2" || !mget.arr[2].isNil {
			t.Fatalf("MGET unexpected: %+v", mget)
		}
		if v := c.cmd("INCR", "smoke:counter"); v.kind != ':' || v.num != 1 {
			t.Fatalf("INCR #1 got %+v", v)
		}
		if v := c.cmd("INCR", "smoke:counter"); v.kind != ':' || v.num != 2 {
			t.Fatalf("INCR #2 got %+v", v)
		}
		if v := c.cmd("EXPIRE", "smoke:k1", "60"); v.kind != ':' || v.num != 1 {
			t.Fatalf("EXPIRE got %+v", v)
		}
		if v := c.cmd("TTL", "smoke:k1"); v.kind != ':' || v.num <= 0 || v.num > 60 {
			t.Fatalf("TTL got %+v", v)
		}
	})

	t.Run("protocol/hash_list_set_zset", func(t *testing.T) {
		c := dialRESP(t, addr)
		defer c.close()

		if v := c.cmd("HSET", "smoke:user", "name", "Leo", "role", "admin"); v.kind != ':' || v.num != 2 {
			t.Fatalf("HSET got %+v", v)
		}
		h := c.cmd("HGETALL", "smoke:user")
		if h.kind != '*' || len(h.arr) != 4 {
			t.Fatalf("HGETALL got %+v", h)
		}
		hmap := map[string]string{}
		for i := 0; i < len(h.arr); i += 2 {
			hmap[h.arr[i].str] = h.arr[i+1].str
		}
		if hmap["name"] != "Leo" || hmap["role"] != "admin" {
			t.Fatalf("HGETALL map mismatch: %+v", hmap)
		}

		if v := c.cmd("LPUSH", "smoke:list", "c", "b", "a"); v.kind != ':' || v.num != 3 {
			t.Fatalf("LPUSH got %+v", v)
		}
		lr := c.cmd("LRANGE", "smoke:list", "0", "-1")
		if lr.kind != '*' || len(lr.arr) != 3 || lr.arr[0].str != "a" || lr.arr[2].str != "c" {
			t.Fatalf("LRANGE got %+v", lr)
		}

		if v := c.cmd("SADD", "smoke:tags", "go", "redis", "go"); v.kind != ':' || v.num != 2 {
			t.Fatalf("SADD got %+v", v)
		}
		sm := c.cmd("SMEMBERS", "smoke:tags")
		if sm.kind != '*' || len(sm.arr) != 2 {
			t.Fatalf("SMEMBERS got %+v", sm)
		}

		if v := c.cmd("ZADD", "smoke:scores", "10.5", "alice", "25", "bob", "5", "carol"); v.kind != ':' || v.num != 3 {
			t.Fatalf("ZADD got %+v", v)
		}
		zr := c.cmd("ZRANGE", "smoke:scores", "0", "-1", "WITHSCORES")
		if zr.kind != '*' || len(zr.arr) != 6 || zr.arr[0].str != "carol" || zr.arr[4].str != "bob" || zr.arr[5].str != "25" {
			t.Fatalf("ZRANGE WITHSCORES got %+v", zr)
		}
	})

	t.Run("protocol/tx_pubsub_select", func(t *testing.T) {
		c := dialRESP(t, addr)
		defer c.close()

		// MULTI / EXEC
		if v := c.cmd("MULTI"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("MULTI got %+v", v)
		}
		if v := c.cmd("SET", "smoke:tx", "committed"); v.kind != '+' || v.str != "QUEUED" {
			t.Fatalf("QUEUED #1 got %+v", v)
		}
		if v := c.cmd("INCR", "smoke:tx_n"); v.kind != '+' || v.str != "QUEUED" {
			t.Fatalf("QUEUED #2 got %+v", v)
		}
		ex := c.cmd("EXEC")
		if ex.kind != '*' || len(ex.arr) != 2 || ex.arr[0].str != "OK" || ex.arr[1].num != 1 {
			t.Fatalf("EXEC got %+v", ex)
		}

		// PUBLISH / SUBSCRIBE over two TCP sockets
		sub := dialRESP(t, addr)
		defer sub.close()
		subAck := sub.cmd("SUBSCRIBE", "smoke:events")
		if subAck.kind != '*' || len(subAck.arr) != 3 || subAck.arr[0].str != "subscribe" || subAck.arr[1].str != "smoke:events" {
			t.Fatalf("SUBSCRIBE ack unexpected: %+v", subAck)
		}
		pubRes := c.cmd("PUBLISH", "smoke:events", "hello-pubsub")
		if pubRes.kind != ':' || pubRes.num != 1 {
			t.Fatalf("PUBLISH got %+v", pubRes)
		}
		msg := sub.read()
		if msg.kind != '*' || len(msg.arr) != 3 || msg.arr[0].str != "message" || msg.arr[1].str != "smoke:events" || msg.arr[2].str != "hello-pubsub" {
			t.Fatalf("SUBSCRIBE message unexpected: %+v", msg)
		}

		// SELECT database isolation
		if v := c.cmd("SELECT", "1"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SELECT 1 got %+v", v)
		}
		if v := c.cmd("SET", "smoke:db1_only", "isolated"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SET db1_only got %+v", v)
		}
		if v := c.cmd("SELECT", "0"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SELECT 0 got %+v", v)
		}
		if v := c.cmd("GET", "smoke:db1_only"); !v.isNil {
			t.Fatalf("expected db1 key invisible in db0, got %+v", v)
		}
		if v := c.cmd("SELECT", "1"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SELECT 1 got %+v", v)
		}
		if v := c.cmd("GET", "smoke:db1_only"); v.str != "isolated" {
			t.Fatalf("expected db1 key visible in db1, got %+v", v)
		}
	})

	t.Run("protocol/lua_scripts", func(t *testing.T) {
		c := dialRESP(t, addr)
		defer c.close()

		// SCRIPT LOAD + SCRIPT EXISTS + EVALSHA (distributed lock CAS release)
		unlockScript := `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`
		shaRes := c.cmd("SCRIPT", "LOAD", unlockScript)
		if shaRes.kind != '$' || len(shaRes.str) != 40 {
			t.Fatalf("SCRIPT LOAD got %+v", shaRes)
		}
		sha := shaRes.str
		exRes := c.cmd("SCRIPT", "EXISTS", sha, "0000000000000000000000000000000000000000")
		if exRes.kind != '*' || len(exRes.arr) != 2 || exRes.arr[0].num != 1 || exRes.arr[1].num != 0 {
			t.Fatalf("SCRIPT EXISTS got %+v", exRes)
		}

		if v := c.cmd("SET", "smoke:lock", "owner-1"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SET smoke:lock got %+v", v)
		}
		if v := c.cmd("EVALSHA", sha, "1", "smoke:lock", "owner-2"); v.kind != ':' || v.num != 0 {
			t.Fatalf("EVALSHA wrong owner got %+v", v)
		}
		if v := c.cmd("EVALSHA", sha, "1", "smoke:lock", "owner-1"); v.kind != ':' || v.num != 1 {
			t.Fatalf("EVALSHA matching owner got %+v", v)
		}

		// EVAL with cjson + sliding-window ZREMRANGEBYSCORE
		rlRes := c.cmd("EVAL", `
local cfg = cjson.decode(ARGV[1])
redis.call('ZADD', KEYS[1], 100, 'm1', 250, 'm2')
local removed = redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', cfg.cutoff)
return {removed, redis.call('ZCARD', KEYS[1])}
`, "1", "smoke:lua_z", `{"cutoff":150}`)
		if rlRes.kind != '*' || len(rlRes.arr) != 2 || rlRes.arr[0].num != 1 || rlRes.arr[1].num != 1 {
			t.Fatalf("EVAL cjson+zremrangebyscore got %+v", rlRes)
		}

		// EVAL_RO rejects writes
		roErr := c.cmd("EVAL_RO", "return redis.call('SET', KEYS[1], 'x')", "1", "smoke:ro")
		if roErr.kind != '-' || !strings.Contains(roErr.str, "read-only") {
			t.Fatalf("EVAL_RO expected read-only error, got %+v", roErr)
		}

		// SCRIPT FLUSH -> NOSCRIPT
		if v := c.cmd("SCRIPT", "FLUSH"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SCRIPT FLUSH got %+v", v)
		}
		noScript := c.cmd("EVALSHA", sha, "1", "smoke:lock", "owner-1")
		if noScript.kind != '-' || !strings.HasPrefix(noScript.str, "NOSCRIPT") {
			t.Fatalf("expected NOSCRIPT after SCRIPT FLUSH, got %+v", noScript)
		}
	})

	t.Run("protocol/upgrades_blpop_psub_watch_bitmaps_streams", func(t *testing.T) {
		c1 := dialRESP(t, addr)
		defer c1.close()
		c2 := dialRESP(t, addr)
		defer c2.close()

		// 1. BLPOP wakeup
		blpopRes := make(chan respValue, 1)
		go func() {
			blpopRes <- c1.cmd("BLPOP", "smoke:bq", "2")
		}()
		time.Sleep(20 * time.Millisecond)
		if v := c2.cmd("RPUSH", "smoke:bq", "task-1"); v.kind != ':' || v.num != 1 {
			t.Fatalf("RPUSH smoke:bq got %+v", v)
		}
		popped := <-blpopRes
		if popped.kind != '*' || len(popped.arr) != 2 || popped.arr[0].str != "smoke:bq" || popped.arr[1].str != "task-1" {
			t.Fatalf("BLPOP got %+v", popped)
		}

		// 2. PSUBSCRIBE / PUBSUB NUMPAT
		psub := dialRESP(t, addr)
		defer psub.close()
		if v := psub.cmd("PSUBSCRIBE", "smoke:pat.*"); v.kind != '*' || len(v.arr) != 3 || v.arr[0].str != "psubscribe" {
			t.Fatalf("PSUBSCRIBE got %+v", v)
		}
		if v := c2.cmd("PUBSUB", "NUMPAT"); v.kind != ':' || v.num < 1 {
			t.Fatalf("PUBSUB NUMPAT got %+v", v)
		}
		if v := c2.cmd("PUBLISH", "smoke:pat.orders", "created"); v.kind != ':' || v.num != 1 {
			t.Fatalf("PUBLISH pattern got %+v", v)
		}
		pm := psub.read()
		if pm.kind != '*' || len(pm.arr) != 4 || pm.arr[0].str != "pmessage" || pm.arr[1].str != "smoke:pat.*" || pm.arr[2].str != "smoke:pat.orders" || pm.arr[3].str != "created" {
			t.Fatalf("pmessage got %+v", pm)
		}

		// 3. WATCH optimistic locking abort + success
		c1.cmd("SET", "smoke:watch", "v1")
		c1.cmd("WATCH", "smoke:watch")
		c2.cmd("SET", "smoke:watch", "v2")
		c1.cmd("MULTI")
		c1.cmd("SET", "smoke:watch", "v3")
		if ex := c1.cmd("EXEC"); ex.kind != '*' || !ex.isNil {
			t.Fatalf("WATCH EXEC expected NullArray abort, got %+v", ex)
		}
		if g := c1.cmd("GET", "smoke:watch"); g.str != "v2" {
			t.Fatalf("WATCH value should remain v2, got %+v", g)
		}

		// 4. Bitmaps
		c1.cmd("SETBIT", "smoke:bits", "1", "1")
		c1.cmd("SETBIT", "smoke:bits", "7", "1")
		if v := c1.cmd("BITCOUNT", "smoke:bits"); v.kind != ':' || v.num != 2 {
			t.Fatalf("BITCOUNT got %+v", v)
		}
		if v := c1.cmd("BITPOS", "smoke:bits", "1"); v.kind != ':' || v.num != 1 {
			t.Fatalf("BITPOS got %+v", v)
		}
		c1.cmd("SETBIT", "smoke:bits2", "1", "1")
		if v := c1.cmd("BITOP", "AND", "smoke:bits_and", "smoke:bits", "smoke:bits2"); v.kind != ':' || v.num != 1 {
			t.Fatalf("BITOP AND got %+v", v)
		}
		if v := c1.cmd("BITCOUNT", "smoke:bits_and"); v.num != 1 {
			t.Fatalf("BITCOUNT bits_and got %+v", v)
		}

		// 5. Streams + Consumer Group
		sid := c1.cmd("XADD", "smoke:stream", "*", "event", "order")
		if sid.kind != '$' || !strings.Contains(sid.str, "-") {
			t.Fatalf("XADD got %+v", sid)
		}
		if v := c1.cmd("XGROUP", "CREATE", "smoke:stream", "cg1", "0"); v.str != "OK" {
			t.Fatalf("XGROUP CREATE got %+v", v)
		}
		rg := c1.cmd("XREADGROUP", "GROUP", "cg1", "worker1", "STREAMS", "smoke:stream", ">")
		if rg.kind != '*' || len(rg.arr) != 1 || len(rg.arr[0].arr[1].arr) != 1 || rg.arr[0].arr[1].arr[0].arr[0].str != sid.str {
			t.Fatalf("XREADGROUP got %+v", rg)
		}
		if v := c1.cmd("XACK", "smoke:stream", "cg1", sid.str); v.num != 1 {
			t.Fatalf("XACK got %+v", v)
		}

		// 6. High-frequency ZSet / Set / String commands
		c1.cmd("ZADD", "smoke:zop", "10", "a", "20", "b", "30", "c")
		if v := c1.cmd("ZPOPMAX", "smoke:zop", "1"); len(v.arr) != 2 || v.arr[0].str != "c" {
			t.Fatalf("ZPOPMAX got %+v", v)
		}
		if v := c1.cmd("SADD", "smoke:s1", "x", "y"); v.num != 2 {
			t.Fatalf("SADD smoke:s1 got %+v", v)
		}
		if v := c1.cmd("SMISMEMBER", "smoke:s1", "x", "z"); len(v.arr) != 2 || v.arr[0].num != 1 || v.arr[1].num != 0 {
			t.Fatalf("SMISMEMBER got %+v", v)
		}
		if v := c1.cmd("MSETNX", "smoke:nx1", "a", "smoke:nx2", "b"); v.num != 1 {
			t.Fatalf("MSETNX got %+v", v)
		}
		if v := c1.cmd("COPY", "smoke:nx1", "smoke:nx1_cp"); v.num != 1 {
			t.Fatalf("COPY got %+v", v)
		}
		if v := c1.cmd("GET", "smoke:nx1_cp"); v.str != "a" {
			t.Fatalf("GET copied key got %+v", v)
		}
	})

	t.Run("inspector/keys_get_exec_demo", func(t *testing.T) {
		demo := env.inspect(t, "redis", "demo", map[string]any{"db": 0})
		if demo["status"] != "seeded" || int(demo["total_keys"].(float64)) < 5 {
			t.Fatalf("redis inspector demo unexpected: %+v", demo)
		}

		keysRes := env.inspect(t, "redis", "keys", map[string]any{"db": 0, "pattern": "user:*", "limit": 50})
		if int(keysRes["total"].(float64)) < 2 {
			t.Fatalf("redis inspector keys unexpected: %+v", keysRes)
		}

		getRes := env.inspect(t, "redis", "get", map[string]any{"db": 0, "key": "user:1001"})
		if getRes["type"] != "hash" {
			t.Fatalf("redis inspector get unexpected: %+v", getRes)
		}

		execSet := env.inspect(t, "redis", "exec", map[string]any{"db": 0, "command": "SET smoke:insp_key ok"})
		if execSet["reply"] != "OK" {
			t.Fatalf("redis inspector exec SET unexpected: %+v", execSet)
		}
		execGet := env.inspect(t, "redis", "exec", map[string]any{"db": 0, "command": "GET smoke:insp_key"})
		if execGet["reply"] != "ok" {
			t.Fatalf("redis inspector exec GET unexpected: %+v", execGet)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		c1 := dialRESP(t, addr)
		defer c1.close()
		if v := c1.cmd("SET", "smoke:persist:str", "survives-aof"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SET persist str got %+v", v)
		}
		if v := c1.cmd("HSET", "smoke:persist:hash", "k", "v"); v.kind != ':' || v.num != 1 {
			t.Fatalf("HSET persist hash got %+v", v)
		}
		if v := c1.cmd("SELECT", "2"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SELECT 2 got %+v", v)
		}
		if v := c1.cmd("SET", "smoke:persist:db2", "db2-ok"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SET persist db2 got %+v", v)
		}
		c1.close()

		addr = env.restartService(t, "redis")

		c2 := dialRESP(t, addr)
		defer c2.close()
		if v := c2.cmd("GET", "smoke:persist:str"); v.str != "survives-aof" {
			t.Fatalf("string lost across restart: %+v", v)
		}
		if v := c2.cmd("HGET", "smoke:persist:hash", "k"); v.str != "v" {
			t.Fatalf("hash lost across restart: %+v", v)
		}
		if v := c2.cmd("SELECT", "2"); v.kind != '+' || v.str != "OK" {
			t.Fatalf("SELECT 2 after restart got %+v", v)
		}
		if v := c2.cmd("GET", "smoke:persist:db2"); v.str != "db2-ok" {
			t.Fatalf("db2 key lost across restart: %+v", v)
		}
	})
}
