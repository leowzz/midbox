package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Minimal RESP2 reader helper for unit tests in package redis.
type testRESP struct {
	kind  byte
	str   string
	num   int64
	isNil bool
	arr   []testRESP
}

type testClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dialTestClient(t *testing.T, port int) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 3*time.Second)
	if err != nil {
		t.Fatalf("dial redis: %v", err)
	}
	return &testClient{t: t, conn: conn, r: bufio.NewReader(conn)}
}

func (c *testClient) close() { _ = c.conn.Close() }

func (c *testClient) send(args ...string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.conn.Write(EncodeCommand(args)); err != nil {
		c.t.Fatalf("write %v: %v", args, err)
	}
}

func (c *testClient) read() testRESP {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	v, err := readTestRESP(c.r)
	if err != nil {
		c.t.Fatalf("read reply: %v", err)
	}
	return v
}

func (c *testClient) cmd(args ...string) testRESP {
	c.t.Helper()
	c.send(args...)
	return c.read()
}

func readTestRESP(r *bufio.Reader) (testRESP, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return testRESP{}, err
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) == 0 {
		return testRESP{}, fmt.Errorf("empty RESP line")
	}
	kind := line[0]
	rest := line[1:]
	switch kind {
	case '+', '-':
		return testRESP{kind: kind, str: rest}, nil
	case ':':
		n, err := strconv.ParseInt(rest, 10, 64)
		return testRESP{kind: ':', num: n}, err
	case '$':
		n, err := strconv.Atoi(rest)
		if err != nil {
			return testRESP{}, err
		}
		if n < 0 {
			return testRESP{kind: '$', isNil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return testRESP{}, err
		}
		return testRESP{kind: '$', str: string(buf[:n])}, nil
	case '*':
		n, err := strconv.Atoi(rest)
		if err != nil {
			return testRESP{}, err
		}
		if n < 0 {
			return testRESP{kind: '*', isNil: true}, nil
		}
		arr := make([]testRESP, n)
		for i := 0; i < n; i++ {
			v, err := readTestRESP(r)
			if err != nil {
				return testRESP{}, err
			}
			arr[i] = v
		}
		return testRESP{kind: '*', arr: arr}, nil
	default:
		return testRESP{}, fmt.Errorf("unknown RESP prefix %q", kind)
	}
}

func startTestRedis(t *testing.T, dir string, aof bool) (*Service, int) {
	t.Helper()
	port := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": aof, "fsync": "always", "databases": 16},
	}); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	return svc, port
}

func TestBlockingListPop(t *testing.T) {
	dir := t.TempDir()
	svc, port := startTestRedis(t, dir, true)

	c1 := dialTestClient(t, port)
	defer c1.close()
	c2 := dialTestClient(t, port)
	defer c2.close()

	// Immediate pop with key priority (k1 empty, k2 has data)
	c2.cmd("RPUSH", "k2", "first", "second")
	rep := c1.cmd("BLPOP", "k1", "k2", "1")
	if rep.kind != '*' || len(rep.arr) != 2 || rep.arr[0].str != "k2" || rep.arr[1].str != "first" {
		t.Fatalf("BLPOP immediate = %+v", rep)
	}
	rep = c1.cmd("BRPOP", "k1", "k2", "1")
	if rep.kind != '*' || len(rep.arr) != 2 || rep.arr[0].str != "k2" || rep.arr[1].str != "second" {
		t.Fatalf("BRPOP immediate = %+v", rep)
	}

	// Timeout returns NullArray (*-1)
	start := time.Now()
	rep = c1.cmd("BLPOP", "empty:k", "0.06")
	if rep.kind != '*' || !rep.isNil {
		t.Fatalf("BLPOP timeout = %+v, want NullArray", rep)
	}
	if time.Since(start) < 40*time.Millisecond {
		t.Fatalf("BLPOP returned too early: %v", time.Since(start))
	}

	// Zero-polling wakeup on LPUSH/RPUSH with timeout=0 + subsequent command on same socket
	done := make(chan testRESP, 1)
	go func() {
		done <- c1.cmd("BLPOP", "q:a", "q:b", "0")
	}()
	time.Sleep(25 * time.Millisecond)
	c2.cmd("RPUSH", "q:b", "job-1", "job-2")
	got := <-done
	if got.kind != '*' || len(got.arr) != 2 || got.arr[0].str != "q:b" || got.arr[1].str != "job-1" {
		t.Fatalf("BLPOP wakeup = %+v", got)
	}
	// Verify connection remains healthy after SetReadDeadline reset
	if ping := c1.cmd("PING"); ping.kind != '+' || ping.str != "PONG" {
		t.Fatalf("PING after BLPOP = %+v", ping)
	}

	// Non-blocking inside MULTI/EXEC
	c1.cmd("MULTI")
	c1.cmd("BLPOP", "never:exists", "5")
	ex := c1.cmd("EXEC")
	if ex.kind != '*' || len(ex.arr) != 1 || ex.arr[0].kind != '*' || !ex.arr[0].isNil {
		t.Fatalf("BLPOP in MULTI/EXEC = %+v", ex)
	}

	// Client disconnect while blocked in BLPOP 0 must clean up without leaking goroutines
	c3 := dialTestClient(t, port)
	c3.send("BLPOP", "never:pushed", "0")
	time.Sleep(25 * time.Millisecond)
	c3.close()

	// Wait for connection count to drop back to 2 (c1 + c2)
	deadline := time.Now().Add(2 * time.Second)
	for svc.Metrics().Connections > 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if conns := svc.Metrics().Connections; conns != 2 {
		t.Fatalf("expected 2 connections after c3 disconnect, got %d", conns)
	}

	// Verify AOF persisted the BLPOP (q:b should only have "job-2" remaining after restart)
	c1.close()
	c2.close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}

	svc2, port2 := startTestRedis(t, dir, true)
	defer func() { _ = svc2.Stop(context.Background()) }()
	c4 := dialTestClient(t, port2)
	defer c4.close()
	lr := c4.cmd("LRANGE", "q:b", "0", "-1")
	if lr.kind != '*' || len(lr.arr) != 1 || lr.arr[0].str != "job-2" {
		t.Fatalf("AOF replay after BLPOP = %+v, want [job-2]", lr)
	}

	// Store.Close() unblocks direct Store.Execute("BLPOP", ..., "0")
	st := newStore(4, nil)
	unblocked := make(chan Reply, 1)
	go func() {
		unblocked <- st.Execute(0, []string{"BLPOP", "k", "0"}, false)
	}()
	time.Sleep(20 * time.Millisecond)
	st.Close()
	select {
	case r := <-unblocked:
		if r.Type != ReplyArray || !r.Null {
			t.Fatalf("Store.Close BLPOP reply = %+v, want NullArray", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Store.Close did not unblock BLPOP")
	}
}

func TestPatternPubSub(t *testing.T) {
	svc, port := startTestRedis(t, t.TempDir(), false)
	defer func() { _ = svc.Stop(context.Background()) }()

	sub := dialTestClient(t, port)
	defer sub.close()
	pub := dialTestClient(t, port)
	defer pub.close()

	// Subscribe to exact channel + pattern on same connection
	r1 := sub.cmd("SUBSCRIBE", "news.tech")
	if r1.kind != '*' || len(r1.arr) != 3 || r1.arr[0].str != "subscribe" || r1.arr[2].num != 1 {
		t.Fatalf("SUBSCRIBE ack = %+v", r1)
	}
	r2 := sub.cmd("PSUBSCRIBE", "news.*", "alerts.?")
	if r2.kind != '*' || len(r2.arr) != 3 || r2.arr[0].str != "psubscribe" || r2.arr[1].str != "news.*" || r2.arr[2].num != 2 {
		t.Fatalf("PSUBSCRIBE ack #1 = %+v", r2)
	}
	r3 := sub.read()
	if r3.kind != '*' || len(r3.arr) != 3 || r3.arr[0].str != "psubscribe" || r3.arr[1].str != "alerts.?" || r3.arr[2].num != 3 {
		t.Fatalf("PSUBSCRIBE ack #2 = %+v", r3)
	}

	if np := pub.cmd("PUBSUB", "NUMPAT"); np.kind != ':' || np.num != 2 {
		t.Fatalf("PUBSUB NUMPAT = %+v, want :2", np)
	}

	// Publish to news.tech -> hits both SUBSCRIBE and PSUBSCRIBE (count=2)
	if n := pub.cmd("PUBLISH", "news.tech", "go1.25"); n.kind != ':' || n.num != 2 {
		t.Fatalf("PUBLISH news.tech = %+v, want :2", n)
	}
	m1 := sub.read()
	m2 := sub.read()
	sawMsg, sawPMsg := false, false
	for _, m := range []testRESP{m1, m2} {
		if len(m.arr) == 3 && m.arr[0].str == "message" && m.arr[1].str == "news.tech" && m.arr[2].str == "go1.25" {
			sawMsg = true
		}
		if len(m.arr) == 4 && m.arr[0].str == "pmessage" && m.arr[1].str == "news.*" && m.arr[2].str == "news.tech" && m.arr[3].str == "go1.25" {
			sawPMsg = true
		}
	}
	if !sawMsg || !sawPMsg {
		t.Fatalf("expected message + pmessage, got %+v and %+v", m1, m2)
	}

	// Publish to alerts.1 -> hits only alerts.?
	if n := pub.cmd("PUBLISH", "alerts.1", "cpu-high"); n.kind != ':' || n.num != 1 {
		t.Fatalf("PUBLISH alerts.1 = %+v, want :1", n)
	}
	pm := sub.read()
	if len(pm.arr) != 4 || pm.arr[0].str != "pmessage" || pm.arr[1].str != "alerts.?" || pm.arr[2].str != "alerts.1" || pm.arr[3].str != "cpu-high" {
		t.Fatalf("pmessage = %+v", pm)
	}

	// PUNSUBSCRIBE specific pattern
	pu := sub.cmd("PUNSUBSCRIBE", "alerts.?")
	if len(pu.arr) != 3 || pu.arr[0].str != "punsubscribe" || pu.arr[1].str != "alerts.?" || pu.arr[2].num != 2 {
		t.Fatalf("PUNSUBSCRIBE specific = %+v", pu)
	}
	if np := pub.cmd("PUBSUB", "NUMPAT"); np.num != 1 {
		t.Fatalf("PUBSUB NUMPAT after punsubscribe = %+v, want :1", np)
	}

	// PUNSUBSCRIBE all remaining patterns (channel subscription stays active!)
	puAll := sub.cmd("PUNSUBSCRIBE")
	if len(puAll.arr) != 3 || puAll.arr[0].str != "punsubscribe" || puAll.arr[1].str != "news.*" || puAll.arr[2].num != 1 {
		t.Fatalf("PUNSUBSCRIBE all = %+v", puAll)
	}
	if np := pub.cmd("PUBSUB", "NUMPAT"); np.num != 0 {
		t.Fatalf("PUBSUB NUMPAT = %+v, want :0", np)
	}
	if n := pub.cmd("PUBLISH", "news.tech", "still-subscribed"); n.num != 1 {
		t.Fatalf("PUBLISH after PUNSUBSCRIBE = %+v, want :1", n)
	}
	msg := sub.read()
	if len(msg.arr) != 3 || msg.arr[0].str != "message" || msg.arr[2].str != "still-subscribed" {
		t.Fatalf("remaining channel message = %+v", msg)
	}
}

func TestWatchOptimisticLockingAndAtomicExec(t *testing.T) {
	svc, port := startTestRedis(t, t.TempDir(), false)
	defer func() { _ = svc.Stop(context.Background()) }()

	c1 := dialTestClient(t, port)
	defer c1.close()
	c2 := dialTestClient(t, port)
	defer c2.close()

	c1.cmd("SET", "acct", "100")

	// 1. WATCH unmodified -> EXEC succeeds
	if r := c1.cmd("WATCH", "acct"); r.str != "OK" {
		t.Fatalf("WATCH = %+v", r)
	}
	c1.cmd("MULTI")
	c1.cmd("SET", "acct", "150")
	ex := c1.cmd("EXEC")
	if ex.kind != '*' || ex.isNil || len(ex.arr) != 1 || ex.arr[0].str != "OK" {
		t.Fatalf("EXEC unmodified = %+v", ex)
	}
	if g := c1.cmd("GET", "acct"); g.str != "150" {
		t.Fatalf("GET acct = %+v", g)
	}

	// 2. WATCH modified by another client -> EXEC returns NullArray (*-1)
	c1.cmd("WATCH", "acct")
	c2.cmd("SET", "acct", "200")
	c1.cmd("MULTI")
	c1.cmd("SET", "acct", "999")
	ex = c1.cmd("EXEC")
	if ex.kind != '*' || !ex.isNil {
		t.Fatalf("EXEC on modified watched key = %+v, want NullArray", ex)
	}
	if g := c1.cmd("GET", "acct"); g.str != "200" {
		t.Fatalf("GET acct after abort = %+v, want 200", g)
	}

	// 3. WATCH + UNWATCH -> EXEC succeeds despite modification
	c1.cmd("WATCH", "acct")
	c2.cmd("SET", "acct", "250")
	c1.cmd("UNWATCH")
	c1.cmd("MULTI")
	c1.cmd("SET", "acct", "300")
	ex = c1.cmd("EXEC")
	if ex.kind != '*' || ex.isNil || len(ex.arr) != 1 {
		t.Fatalf("EXEC after UNWATCH = %+v", ex)
	}

	// 4. WATCH + FLUSHDB -> EXEC aborts
	c1.cmd("WATCH", "acct")
	c2.cmd("FLUSHDB")
	c1.cmd("MULTI")
	c1.cmd("SET", "acct", "400")
	ex = c1.cmd("EXEC")
	if ex.kind != '*' || !ex.isNil {
		t.Fatalf("EXEC after FLUSHDB = %+v, want NullArray", ex)
	}

	// 5. WATCH + TTL expiration -> EXEC aborts
	c1.cmd("SET", "expkey", "v", "PX", "40")
	c1.cmd("WATCH", "expkey")
	time.Sleep(65 * time.Millisecond)
	c1.cmd("MULTI")
	c1.cmd("SET", "expkey", "should-not-write")
	ex = c1.cmd("EXEC")
	if ex.kind != '*' || !ex.isNil {
		t.Fatalf("EXEC after key expiry = %+v, want NullArray", ex)
	}
	if g := c1.cmd("GET", "expkey"); !g.isNil {
		t.Fatalf("expkey should be nil after aborted tx, got %+v", g)
	}

	// 6. WATCH inside MULTI rejected
	c1.cmd("MULTI")
	wErr := c1.cmd("WATCH", "k")
	if wErr.kind != '-' || !strings.Contains(wErr.str, "WATCH inside MULTI") {
		t.Fatalf("WATCH inside MULTI = %+v", wErr)
	}
	c1.cmd("DISCARD")

	// 7. Concurrent CAS stress test under -race: 8 workers x 20 increments = 160 exact
	c1.cmd("SET", "cas:cnt", "0")
	const workers = 8
	const iters = 20
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			cli := dialTestClient(t, port)
			defer cli.close()
			for i := 0; i < iters; i++ {
				for {
					cli.cmd("WATCH", "cas:cnt")
					cur := cli.cmd("GET", "cas:cnt")
					n, _ := strconv.Atoi(cur.str)
					cli.cmd("MULTI")
					cli.cmd("SET", "cas:cnt", strconv.Itoa(n+1))
					res := cli.cmd("EXEC")
					if !res.isNil {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	if final := c1.cmd("GET", "cas:cnt"); final.str != strconv.Itoa(workers*iters) {
		t.Fatalf("CAS counter = %q, want %d", final.str, workers*iters)
	}
}

func TestBitmapsAndAOF(t *testing.T) {
	dir := t.TempDir()
	svc, port := startTestRedis(t, dir, true)

	c := dialTestClient(t, port)
	if r := c.cmd("SETBIT", "bm", "7", "1"); r.num != 0 {
		t.Fatalf("SETBIT 7 1 = %+v", r)
	}
	if r := c.cmd("SETBIT", "bm", "7", "0"); r.num != 1 {
		t.Fatalf("SETBIT 7 0 = %+v", r)
	}
	if r := c.cmd("SETBIT", "bm", "0", "1"); r.num != 0 {
		t.Fatalf("SETBIT 0 1 = %+v", r)
	}
	if r := c.cmd("SETBIT", "bm", "15", "1"); r.num != 0 {
		t.Fatalf("SETBIT 15 1 = %+v", r)
	}
	if r := c.cmd("GETBIT", "bm", "0"); r.num != 1 {
		t.Fatalf("GETBIT 0 = %+v", r)
	}
	if r := c.cmd("GETBIT", "bm", "15"); r.num != 1 {
		t.Fatalf("GETBIT 15 = %+v", r)
	}
	if r := c.cmd("GETBIT", "bm", "999"); r.num != 0 {
		t.Fatalf("GETBIT 999 = %+v", r)
	}

	// BITCOUNT matches Redis docs examples on "foobar"
	c.cmd("SET", "bc", "foobar")
	if r := c.cmd("BITCOUNT", "bc"); r.num != 26 {
		t.Fatalf("BITCOUNT all = %+v, want 26", r)
	}
	if r := c.cmd("BITCOUNT", "bc", "0", "0"); r.num != 4 {
		t.Fatalf("BITCOUNT 0 0 = %+v, want 4", r)
	}
	if r := c.cmd("BITCOUNT", "bc", "1", "1"); r.num != 6 {
		t.Fatalf("BITCOUNT 1 1 = %+v, want 6", r)
	}
	if r := c.cmd("BITCOUNT", "bc", "5", "30", "BIT"); r.num != 17 {
		t.Fatalf("BITCOUNT 5 30 BIT = %+v, want 17", r)
	}

	// BITPOS tests
	c.cmd("SET", "bp1", "\xff\xf0\x00")
	if r := c.cmd("BITPOS", "bp1", "0"); r.num != 12 {
		t.Fatalf("BITPOS bp1 0 = %+v, want 12", r)
	}
	c.cmd("SET", "bp2", "\x00\xff\xf0")
	if r := c.cmd("BITPOS", "bp2", "1", "0"); r.num != 8 {
		t.Fatalf("BITPOS bp2 1 0 = %+v, want 8", r)
	}
	if r := c.cmd("BITPOS", "bp2", "1", "2"); r.num != 16 {
		t.Fatalf("BITPOS bp2 1 2 = %+v, want 16", r)
	}
	if r := c.cmd("BITPOS", "bp2", "1", "9", "15", "BIT"); r.num != 9 {
		t.Fatalf("BITPOS bp2 1 9 15 BIT = %+v, want 9", r)
	}
	c.cmd("SET", "bp_ones", "\xff\xff\xff")
	if r := c.cmd("BITPOS", "bp_ones", "0"); r.num != 24 {
		t.Fatalf("BITPOS all-1s 0 = %+v, want 24", r)
	}
	if r := c.cmd("BITPOS", "bp_ones", "0", "0", "2"); r.num != -1 {
		t.Fatalf("BITPOS all-1s 0 0 2 = %+v, want -1", r)
	}

	// BITOP AND / OR / XOR / NOT
	c.cmd("SET", "b1", "\x0f\xf0")
	c.cmd("SET", "b2", "\xff\x0f")
	if r := c.cmd("BITOP", "AND", "b_and", "b1", "b2"); r.num != 2 {
		t.Fatalf("BITOP AND = %+v", r)
	}
	if g := c.cmd("GET", "b_and"); g.str != "\x0f\x00" {
		t.Fatalf("b_and = %x", g.str)
	}
	c.cmd("BITOP", "OR", "b_or", "b1", "b2")
	if g := c.cmd("GET", "b_or"); g.str != "\xff\xff" {
		t.Fatalf("b_or = %x", g.str)
	}
	c.cmd("BITOP", "XOR", "b_xor", "b1", "b2")
	if g := c.cmd("GET", "b_xor"); g.str != "\xf0\xff" {
		t.Fatalf("b_xor = %x", g.str)
	}
	c.cmd("BITOP", "NOT", "b_not", "b1")
	if g := c.cmd("GET", "b_not"); g.str != "\xf0\x0f" {
		t.Fatalf("b_not = %x", g.str)
	}
	if errRep := c.cmd("BITOP", "NOT", "b_bad", "b1", "b2"); errRep.kind != '-' {
		t.Fatalf("BITOP NOT 2 keys should fail, got %+v", errRep)
	}

	// Restart and verify AOF replay
	c.close()
	_ = svc.Stop(context.Background())

	svc2, port2 := startTestRedis(t, dir, true)
	defer func() { _ = svc2.Stop(context.Background()) }()
	c2 := dialTestClient(t, port2)
	defer c2.close()
	if r := c2.cmd("GETBIT", "bm", "15"); r.num != 1 {
		t.Fatalf("GETBIT after restart = %+v", r)
	}
	if g := c2.cmd("GET", "b_xor"); g.str != "\xf0\xff" {
		t.Fatalf("BITOP XOR after restart = %x", g.str)
	}
}

func TestStreamsConsumerGroupsBlockingAndAOF(t *testing.T) {
	dir := t.TempDir()
	svc, port := startTestRedis(t, dir, true)

	c := dialTestClient(t, port)
	c2 := dialTestClient(t, port)

	// NOMKSTREAM on nonexistent key returns nil
	if r := c.cmd("XADD", "s:no", "NOMKSTREAM", "*", "f", "v"); !r.isNil {
		t.Fatalf("XADD NOMKSTREAM = %+v", r)
	}

	// Explicit + auto IDs + monotonic validation
	id1 := c.cmd("XADD", "events", "1000-0", "kind", "signup", "user", "u1")
	if id1.str != "1000-0" {
		t.Fatalf("XADD id1 = %+v", id1)
	}
	if errRep := c.cmd("XADD", "events", "1000-0", "k", "v"); errRep.kind != '-' {
		t.Fatalf("XADD non-monotonic should error, got %+v", errRep)
	}
	id2 := c.cmd("XADD", "events", "1000-*", "kind", "click", "user", "u1")
	if id2.str != "1000-1" {
		t.Fatalf("XADD 1000-* = %+v, want 1000-1", id2)
	}
	id3 := c.cmd("XADD", "events", "*", "kind", "purchase", "amount", "42")
	if id3.kind != '$' || !strings.Contains(id3.str, "-") {
		t.Fatalf("XADD * = %+v", id3)
	}
	if n := c.cmd("XLEN", "events"); n.num != 3 {
		t.Fatalf("XLEN = %+v, want 3", n)
	}

	// XRANGE & XREVRANGE with inclusive / exclusive / COUNT
	xr := c.cmd("XRANGE", "events", "-", "+")
	if len(xr.arr) != 3 || xr.arr[0].arr[0].str != "1000-0" || xr.arr[2].arr[0].str != id3.str {
		t.Fatalf("XRANGE all = %+v", xr)
	}
	xrEx := c.cmd("XRANGE", "events", "(1000-0", "+", "COUNT", "1")
	if len(xrEx.arr) != 1 || xrEx.arr[0].arr[0].str != "1000-1" {
		t.Fatalf("XRANGE exclusive COUNT 1 = %+v", xrEx)
	}
	xrev := c.cmd("XREVRANGE", "events", "+", "-", "COUNT", "2")
	if len(xrev.arr) != 2 || xrev.arr[0].arr[0].str != id3.str || xrev.arr[1].arr[0].str != "1000-1" {
		t.Fatalf("XREVRANGE = %+v", xrev)
	}

	// XREAD non-blocking & blocking with $
	xrd := c.cmd("XREAD", "COUNT", "2", "STREAMS", "events", "1000-0")
	if len(xrd.arr) != 1 || xrd.arr[0].arr[0].str != "events" || len(xrd.arr[0].arr[1].arr) != 2 {
		t.Fatalf("XREAD = %+v", xrd)
	}
	blocked := make(chan testRESP, 1)
	go func() {
		blocked <- c2.cmd("XREAD", "BLOCK", "2000", "STREAMS", "events", "$")
	}()
	time.Sleep(25 * time.Millisecond)
	id4 := c.cmd("XADD", "events", "*", "kind", "live")
	gotBlock := <-blocked
	if len(gotBlock.arr) != 1 || gotBlock.arr[0].arr[1].arr[0].arr[0].str != id4.str {
		t.Fatalf("XREAD BLOCK wakeup = %+v, want id %s", gotBlock, id4.str)
	}

	// Consumer Groups: XGROUP CREATE / XREADGROUP / XPENDING / XACK / XGROUP DESTROY
	if r := c.cmd("XGROUP", "CREATE", "events", "workers", "0"); r.str != "OK" {
		t.Fatalf("XGROUP CREATE = %+v", r)
	}
	if errRep := c.cmd("XGROUP", "CREATE", "events", "workers", "0"); errRep.kind != '-' || !strings.HasPrefix(errRep.str, "BUSYGROUP") {
		t.Fatalf("duplicate XGROUP CREATE = %+v", errRep)
	}
	gRead := c.cmd("XREADGROUP", "GROUP", "workers", "c1", "COUNT", "2", "STREAMS", "events", ">")
	if len(gRead.arr) != 1 || len(gRead.arr[0].arr[1].arr) != 2 {
		t.Fatalf("XREADGROUP > COUNT 2 = %+v", gRead)
	}
	// Re-read pending with id "0"
	gPend := c.cmd("XREADGROUP", "GROUP", "workers", "c1", "STREAMS", "events", "0")
	if len(gPend.arr) != 1 || len(gPend.arr[0].arr[1].arr) != 2 {
		t.Fatalf("XREADGROUP 0 pending = %+v", gPend)
	}
	// XPENDING summary + detailed
	xpSum := c.cmd("XPENDING", "events", "workers")
	if len(xpSum.arr) != 4 || xpSum.arr[0].num != 2 || xpSum.arr[1].str != "1000-0" || xpSum.arr[2].str != "1000-1" {
		t.Fatalf("XPENDING summary = %+v", xpSum)
	}
	xpDet := c.cmd("XPENDING", "events", "workers", "-", "+", "10", "c1")
	if len(xpDet.arr) != 2 || xpDet.arr[0].arr[0].str != "1000-0" || xpDet.arr[0].arr[1].str != "c1" || xpDet.arr[0].arr[3].num != 2 {
		t.Fatalf("XPENDING detailed = %+v", xpDet)
	}
	// XACK one entry
	if ack := c.cmd("XACK", "events", "workers", "1000-0"); ack.num != 1 {
		t.Fatalf("XACK = %+v", ack)
	}
	xpAfter := c.cmd("XPENDING", "events", "workers")
	if xpAfter.arr[0].num != 1 || xpAfter.arr[1].str != "1000-1" {
		t.Fatalf("XPENDING after ack = %+v", xpAfter)
	}

	// XREADGROUP BLOCK wakeup on new XADD
	// Consume remaining 2 entries first so next ">" blocks
	c.cmd("XREADGROUP", "GROUP", "workers", "c2", "NOACK", "STREAMS", "events", ">")
	grpBlocked := make(chan testRESP, 1)
	go func() {
		grpBlocked <- c2.cmd("XREADGROUP", "GROUP", "workers", "c2", "BLOCK", "2000", "STREAMS", "events", ">")
	}()
	time.Sleep(25 * time.Millisecond)
	id5 := c.cmd("XADD", "events", "*", "kind", "grp-live")
	gotGrp := <-grpBlocked
	if len(gotGrp.arr) != 1 || gotGrp.arr[0].arr[1].arr[0].arr[0].str != id5.str {
		t.Fatalf("XREADGROUP BLOCK wakeup = %+v", gotGrp)
	}

	// XDEL & XTRIM & MAXLEN on XADD
	if delN := c.cmd("XDEL", "events", "1000-0"); delN.num != 1 {
		t.Fatalf("XDEL = %+v", delN)
	}
	c.cmd("XADD", "trimmed", "MAXLEN", "2", "1-0", "v", "1")
	c.cmd("XADD", "trimmed", "MAXLEN", "2", "2-0", "v", "2")
	c.cmd("XADD", "trimmed", "MAXLEN", "2", "3-0", "v", "3")
	if n := c.cmd("XLEN", "trimmed"); n.num != 2 {
		t.Fatalf("XADD MAXLEN 2 len = %+v", n)
	}
	if tr := c.cmd("XTRIM", "trimmed", "MINID", "3-0"); tr.num != 1 {
		t.Fatalf("XTRIM MINID = %+v", tr)
	}

	// BrowseKeys & InspectKey support for kindStream
	keys, _ := svc.store.BrowseKeys(0, "events", 10)
	if len(keys) != 1 || keys[0].Type != "stream" || keys[0].Length != 4 {
		t.Fatalf("BrowseKeys stream = %+v", keys)
	}
	detail, ok := svc.store.InspectKey(0, "events")
	if !ok || detail["type"] != "stream" {
		t.Fatalf("InspectKey stream = %+v, ok=%v", detail, ok)
	}

	// AOF append restart verification
	c.close()
	c2.close()
	_ = svc.Stop(context.Background())

	svc2, port2 := startTestRedis(t, dir, true)
	c3 := dialTestClient(t, port2)
	if n := c3.cmd("XLEN", "events"); n.num != 4 {
		t.Fatalf("XLEN after AOF replay = %+v, want 4", n)
	}
	xpReplay := c3.cmd("XPENDING", "events", "workers")
	if xpReplay.arr[0].num != 2 {
		t.Fatalf("XPENDING after AOF replay = %+v, want 2 pending (1000-1 + id5)", xpReplay)
	}

	// BGREWRITEAOF (SnapshotCommands) + restart verification
	if _, err := svc2.Inspect(context.Background(), "rewrite", nil); err != nil {
		t.Fatalf("rewrite AOF: %v", err)
	}
	c3.close()
	_ = svc2.Stop(context.Background())

	svc3, port3 := startTestRedis(t, dir, true)
	defer func() { _ = svc3.Stop(context.Background()) }()
	c4 := dialTestClient(t, port3)
	defer c4.close()
	if n := c4.cmd("XLEN", "events"); n.num != 4 {
		t.Fatalf("XLEN after rewrite replay = %+v, want 4", n)
	}
	if n := c4.cmd("XLEN", "trimmed"); n.num != 1 {
		t.Fatalf("trimmed XLEN after rewrite replay = %+v, want 1", n)
	}
	if d := c4.cmd("XGROUP", "DESTROY", "events", "workers"); d.num != 1 {
		t.Fatalf("XGROUP DESTROY after rewrite replay = %+v, want 1", d)
	}
}

func TestHighFrequencyCommandsAndLuaRO(t *testing.T) {
	dir := t.TempDir()
	svc, port := startTestRedis(t, dir, true)

	c := dialTestClient(t, port)

	// ZREVRANGEBYSCORE, ZREMRANGEBYRANK, ZPOPMIN, ZPOPMAX
	c.cmd("ZADD", "z1", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e")
	zrev := c.cmd("ZREVRANGEBYSCORE", "z1", "4", "(1", "WITHSCORES", "LIMIT", "1", "2")
	if len(zrev.arr) != 4 || zrev.arr[0].str != "c" || zrev.arr[1].str != "3" || zrev.arr[2].str != "b" || zrev.arr[3].str != "2" {
		t.Fatalf("ZREVRANGEBYSCORE = %+v", zrev)
	}
	if rem := c.cmd("ZREMRANGEBYRANK", "z1", "0", "0"); rem.num != 1 {
		t.Fatalf("ZREMRANGEBYRANK = %+v", rem)
	}
	pmin := c.cmd("ZPOPMIN", "z1", "1")
	if len(pmin.arr) != 2 || pmin.arr[0].str != "b" || pmin.arr[1].str != "2" {
		t.Fatalf("ZPOPMIN = %+v", pmin)
	}
	pmax := c.cmd("ZPOPMAX", "z1", "2")
	if len(pmax.arr) != 4 || pmax.arr[0].str != "e" || pmax.arr[2].str != "d" {
		t.Fatalf("ZPOPMAX = %+v", pmax)
	}

	// ZINTERSTORE / ZUNIONSTORE with WEIGHTS & AGGREGATE
	c.cmd("ZADD", "za", "1", "x", "2", "y")
	c.cmd("ZADD", "zb", "10", "y", "20", "z")
	if n := c.cmd("ZINTERSTORE", "zinter", "2", "za", "zb", "WEIGHTS", "2", "3", "AGGREGATE", "SUM"); n.num != 1 {
		t.Fatalf("ZINTERSTORE = %+v", n)
	}
	if sc := c.cmd("ZSCORE", "zinter", "y"); sc.str != "34" {
		t.Fatalf("ZINTERSTORE score y = %+v, want 34", sc)
	}
	if n := c.cmd("ZUNIONSTORE", "zunion", "2", "za", "zb", "WEIGHTS", "10", "1", "AGGREGATE", "MAX"); n.num != 3 {
		t.Fatalf("ZUNIONSTORE = %+v", n)
	}
	if sc := c.cmd("ZSCORE", "zunion", "y"); sc.str != "20" {
		t.Fatalf("ZUNIONSTORE score y = %+v, want 20", sc)
	}

	// SINTERSTORE / SUNIONSTORE / SDIFFSTORE / SMISMEMBER
	c.cmd("SADD", "s1", "a", "b", "c")
	c.cmd("SADD", "s2", "b", "c", "d")
	if n := c.cmd("SINTERSTORE", "si", "s1", "s2"); n.num != 2 {
		t.Fatalf("SINTERSTORE = %+v", n)
	}
	if n := c.cmd("SUNIONSTORE", "su", "s1", "s2"); n.num != 4 {
		t.Fatalf("SUNIONSTORE = %+v", n)
	}
	if n := c.cmd("SDIFFSTORE", "sd", "s1", "s2"); n.num != 1 {
		t.Fatalf("SDIFFSTORE = %+v", n)
	}
	sm := c.cmd("SMISMEMBER", "si", "a", "b", "c", "d")
	if len(sm.arr) != 4 || sm.arr[0].num != 0 || sm.arr[1].num != 1 || sm.arr[2].num != 1 || sm.arr[3].num != 0 {
		t.Fatalf("SMISMEMBER = %+v", sm)
	}

	// MSETNX / SETRANGE / GETEX / COPY
	if r := c.cmd("MSETNX", "m1", "v1", "m2", "v2"); r.num != 1 {
		t.Fatalf("MSETNX fresh = %+v", r)
	}
	if r := c.cmd("MSETNX", "m2", "new", "m3", "v3"); r.num != 0 {
		t.Fatalf("MSETNX conflict = %+v", r)
	}
	if g := c.cmd("GET", "m3"); !g.isNil {
		t.Fatalf("MSETNX should be atomic, m3 = %+v", g)
	}

	c.cmd("SET", "sr", "Hello World")
	if n := c.cmd("SETRANGE", "sr", "6", "Redis"); n.num != 11 {
		t.Fatalf("SETRANGE = %+v", n)
	}
	if g := c.cmd("GET", "sr"); g.str != "Hello Redis" {
		t.Fatalf("GET sr = %+v", g)
	}
	if n := c.cmd("SETRANGE", "sr_pad", "3", "ok"); n.num != 5 {
		t.Fatalf("SETRANGE pad = %+v", n)
	}
	if g := c.cmd("GET", "sr_pad"); g.str != "\x00\x00\x00ok" {
		t.Fatalf("GET sr_pad = %q", g.str)
	}

	if g := c.cmd("GETEX", "m1", "EX", "120"); g.str != "v1" {
		t.Fatalf("GETEX EX = %+v", g)
	}
	if ttl := c.cmd("TTL", "m1"); ttl.num <= 0 || ttl.num > 120 {
		t.Fatalf("TTL after GETEX EX = %+v", ttl)
	}
	if g := c.cmd("GETEX", "m1", "PERSIST"); g.str != "v1" {
		t.Fatalf("GETEX PERSIST = %+v", g)
	}
	if ttl := c.cmd("TTL", "m1"); ttl.num != -1 {
		t.Fatalf("TTL after GETEX PERSIST = %+v", ttl)
	}

	// COPY across DBs and deep-copy isolation
	if cp := c.cmd("COPY", "zunion", "zcopy", "DB", "3"); cp.num != 1 {
		t.Fatalf("COPY zunion to DB 3 = %+v", cp)
	}
	if cp := c.cmd("COPY", "zunion", "zcopy", "DB", "3"); cp.num != 0 {
		t.Fatalf("COPY without REPLACE should return 0, got %+v", cp)
	}
	if cp := c.cmd("COPY", "zunion", "zcopy", "DB", "3", "REPLACE"); cp.num != 1 {
		t.Fatalf("COPY with REPLACE = %+v", cp)
	}
	c.cmd("ZADD", "zunion", "999", "y")
	c.cmd("SELECT", "3")
	if sc := c.cmd("ZSCORE", "zcopy", "y"); sc.str != "20" {
		t.Fatalf("COPY deep-copy broken, db3 zcopy y = %+v, want 20", sc)
	}
	c.cmd("SELECT", "0")

	// EVAL_RO rejects all new write commands
	writeScripts := []string{
		`return redis.call('SETBIT', 'k', 1, 1)`,
		`return redis.call('BITOP', 'OR', 'd', 'k')`,
		`return redis.call('XADD', 'xs', '*', 'a', 'b')`,
		`return redis.call('XDEL', 'xs', '1-0')`,
		`return redis.call('XTRIM', 'xs', 'MAXLEN', 1)`,
		`return redis.call('XGROUP', 'CREATE', 'xs', 'g', '0', 'MKSTREAM')`,
		`return redis.call('XACK', 'xs', 'g', '1-0')`,
		`return redis.call('ZPOPMIN', 'z1')`,
		`return redis.call('ZPOPMAX', 'z1')`,
		`return redis.call('ZREMRANGEBYRANK', 'z1', 0, 0)`,
		`return redis.call('ZINTERSTORE', 'zd', 1, 'z1')`,
		`return redis.call('ZUNIONSTORE', 'zd', 1, 'z1')`,
		`return redis.call('SINTERSTORE', 'sd', 's1')`,
		`return redis.call('SUNIONSTORE', 'sd', 's1')`,
		`return redis.call('SDIFFSTORE', 'sd', 's1')`,
		`return redis.call('MSETNX', 'a', '1')`,
		`return redis.call('SETRANGE', 'sr', 0, 'x')`,
		`return redis.call('GETEX', 'm1', 'PERSIST')`,
		`return redis.call('COPY', 'm1', 'm1_cp')`,
	}
	for _, sc := range writeScripts {
		rep := c.cmd("EVAL_RO", sc, "0")
		if rep.kind != '-' || !strings.Contains(rep.str, "read-only") {
			t.Fatalf("EVAL_RO(%s) = %+v, want read-only error", sc, rep)
		}
	}
	// BLPOP disallowed in EVAL
	if rep := c.cmd("EVAL", `return redis.call('BLPOP', 'k', 1)`, "0"); rep.kind != '-' || !strings.Contains(rep.str, "not allowed") {
		t.Fatalf("EVAL BLPOP = %+v", rep)
	}

	// Verify AOF restart persistence for new commands
	c.close()
	_ = svc.Stop(context.Background())

	svc2, port2 := startTestRedis(t, dir, true)
	defer func() { _ = svc2.Stop(context.Background()) }()
	c2 := dialTestClient(t, port2)
	defer c2.close()
	if g := c2.cmd("GET", "sr"); g.str != "Hello Redis" {
		t.Fatalf("SETRANGE after restart = %+v", g)
	}
	if sc := c2.cmd("ZSCORE", "zinter", "y"); sc.str != "34" {
		t.Fatalf("ZINTERSTORE after restart = %+v", sc)
	}
	c2.cmd("SELECT", "3")
	if sc := c2.cmd("ZSCORE", "zcopy", "y"); sc.str != "20" {
		t.Fatalf("COPY db3 after restart = %+v", sc)
	}
}

func TestXInfoStreamGroupsConsumers(t *testing.T) {
	svc, port := startTestRedis(t, t.TempDir(), false)
	defer func() { _ = svc.Stop(context.Background()) }()
	c := dialTestClient(t, port)
	defer c.close()

	// Missing key returns ERR no such key
	if rep := c.cmd("XINFO", "STREAM", "missing"); rep.kind != '-' || !strings.Contains(rep.str, "no such key") {
		t.Fatalf("XINFO STREAM missing = %+v", rep)
	}
	if rep := c.cmd("XINFO", "GROUPS", "missing"); rep.kind != '-' || !strings.Contains(rep.str, "no such key") {
		t.Fatalf("XINFO GROUPS missing = %+v", rep)
	}

	// Wrong type returns WRONGTYPE
	c.cmd("SET", "plain", "v")
	if rep := c.cmd("XINFO", "STREAM", "plain"); rep.kind != '-' || !strings.Contains(rep.str, "WRONGTYPE") {
		t.Fatalf("XINFO STREAM wrongtype = %+v", rep)
	}

	// Stream + consumer group + pending consumer
	id1 := c.cmd("XADD", "s1", "*", "k", "v1").str
	id2 := c.cmd("XADD", "s1", "*", "k", "v2").str
	c.cmd("XGROUP", "CREATE", "s1", "g1", "0")
	c.cmd("XREADGROUP", "GROUP", "g1", "c1", "COUNT", "1", "STREAMS", "s1", ">")

	si := c.cmd("XINFO", "STREAM", "s1")
	if si.kind != '*' || len(si.arr) < 14 {
		t.Fatalf("XINFO STREAM = %+v", si)
	}
	kv := make(map[string]testRESP)
	for i := 0; i+1 < len(si.arr); i += 2 {
		kv[si.arr[i].str] = si.arr[i+1]
	}
	if kv["length"].num != 2 || kv["groups"].num != 1 || kv["last-generated-id"].str != id2 {
		t.Fatalf("unexpected XINFO STREAM kv: length=%v groups=%v last=%v", kv["length"], kv["groups"], kv["last-generated-id"])
	}
	if len(kv["first-entry"].arr) != 2 || kv["first-entry"].arr[0].str != id1 {
		t.Fatalf("unexpected first-entry: %+v", kv["first-entry"])
	}

	gi := c.cmd("XINFO", "GROUPS", "s1")
	if gi.kind != '*' || len(gi.arr) != 1 {
		t.Fatalf("XINFO GROUPS = %+v", gi)
	}
	gkv := make(map[string]testRESP)
	for i := 0; i+1 < len(gi.arr[0].arr); i += 2 {
		gkv[gi.arr[0].arr[i].str] = gi.arr[0].arr[i+1]
	}
	if gkv["name"].str != "g1" || gkv["consumers"].num != 1 || gkv["pending"].num != 1 || gkv["last-delivered-id"].str != id1 {
		t.Fatalf("unexpected XINFO GROUPS entry: %+v", gkv)
	}

	ci := c.cmd("XINFO", "CONSUMERS", "s1", "g1")
	if ci.kind != '*' || len(ci.arr) != 1 {
		t.Fatalf("XINFO CONSUMERS = %+v", ci)
	}
	if rep := c.cmd("XINFO", "CONSUMERS", "s1", "nogroup"); rep.kind != '-' || !strings.HasPrefix(rep.str, "NOGROUP") {
		t.Fatalf("XINFO CONSUMERS missing group = %+v", rep)
	}
	if rep := c.cmd("XINFO", "HELP"); rep.kind != '*' || len(rep.arr) == 0 {
		t.Fatalf("XINFO HELP = %+v", rep)
	}
}
