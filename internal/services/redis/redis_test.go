package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func sendCmd(t *testing.T, conn net.Conn, r *bufio.Reader, args ...string) string {
	t.Helper()
	if _, err := conn.Write(EncodeCommand(args)); err != nil {
		t.Fatalf("write %v: %v", args, err)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read reply for %v: %v", args, err)
	}
	return strings.TrimRight(line, "\r\n")
}

func TestRedisProtocolAndDataTypes(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)

	err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": true, "fsync": "always", "databases": 16},
	})
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial redis: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	// PING / SET / GET / INCR
	if got := sendCmd(t, conn, r, "PING"); got != "+PONG" {
		t.Fatalf("PING = %q, want +PONG", got)
	}
	if got := sendCmd(t, conn, r, "SET", "k1", "hello"); got != "+OK" {
		t.Fatalf("SET = %q", got)
	}
	if got := sendCmd(t, conn, r, "GET", "k1"); got != "$5" {
		t.Fatalf("GET hdr = %q", got)
	}
	val, _ := r.ReadString('\n')
	if strings.TrimRight(val, "\r\n") != "hello" {
		t.Fatalf("GET val = %q", val)
	}
	if got := sendCmd(t, conn, r, "INCRBY", "counter", "10"); got != ":10" {
		t.Fatalf("INCRBY = %q", got)
	}

	// Hash / List / Set / ZSet
	if got := sendCmd(t, conn, r, "HSET", "user:1", "name", "leo", "role", "admin"); got != ":2" {
		t.Fatalf("HSET = %q", got)
	}
	if got := sendCmd(t, conn, r, "RPUSH", "jobs", "a", "b", "c"); got != ":3" {
		t.Fatalf("RPUSH = %q", got)
	}
	if got := sendCmd(t, conn, r, "SADD", "tags", "go", "redis", "go"); got != ":2" {
		t.Fatalf("SADD = %q", got)
	}
	if got := sendCmd(t, conn, r, "ZADD", "scores", "10", "alice", "30", "charlie", "20", "bob"); got != ":3" {
		t.Fatalf("ZADD = %q", got)
	}
	if got := sendCmd(t, conn, r, "ZRANK", "scores", "bob"); got != ":1" {
		t.Fatalf("ZRANK bob = %q, want :1", got)
	}
	if got := sendCmd(t, conn, r, "ZREVRANK", "scores", "charlie"); got != ":0" {
		t.Fatalf("ZREVRANK charlie = %q, want :0", got)
	}

	// TTL expiration
	if got := sendCmd(t, conn, r, "SET", "ephemeral", "bye", "PX", "60"); got != "+OK" {
		t.Fatalf("SET PX = %q", got)
	}
	time.Sleep(85 * time.Millisecond)
	if got := sendCmd(t, conn, r, "GET", "ephemeral"); got != "$-1" {
		t.Fatalf("expected expired key, got %q", got)
	}

	// MULTI / EXEC
	if got := sendCmd(t, conn, r, "MULTI"); got != "+OK" {
		t.Fatalf("MULTI = %q", got)
	}
	if got := sendCmd(t, conn, r, "INCR", "tx_cnt"); got != "+QUEUED" {
		t.Fatalf("QUEUED = %q", got)
	}
	if got := sendCmd(t, conn, r, "INCR", "tx_cnt"); got != "+QUEUED" {
		t.Fatalf("QUEUED 2 = %q", got)
	}
	if got := sendCmd(t, conn, r, "EXEC"); got != "*2" {
		t.Fatalf("EXEC hdr = %q", got)
	}
	l1, _ := r.ReadString('\n')
	l2, _ := r.ReadString('\n')
	if strings.TrimSpace(l1) != ":1" || strings.TrimSpace(l2) != ":2" {
		t.Fatalf("EXEC replies = %q %q", l1, l2)
	}
}

func TestRedisAOFPersistenceAndRewrite(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)

	startOpts := core.StartOptions{
		Project: "persist",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": true, "fsync": "always", "databases": 4},
	}

	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("start svc1: %v", err)
	}
	svc1.store.Execute(0, []string{"SET", "persist:str", "v1"}, true)
	svc1.store.Execute(0, []string{"SET", "persist:str", "v2"}, true)
	svc1.store.Execute(0, []string{"ZADD", "persist:z", "1.5", "a", "2.5", "b"}, true)
	svc1.store.Execute(2, []string{"HSET", "db2:hash", "f", "ok"}, true)

	if _, err := svc1.Inspect(context.Background(), "rewrite", nil); err != nil {
		t.Fatalf("rewrite aof: %v", err)
	}
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "appendonly.aof")); err != nil {
		t.Fatalf("expected appendonly.aof: %v", err)
	}

	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("restart svc2: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	if rep := svc2.store.Execute(0, []string{"GET", "persist:str"}, false); rep.Str != "v2" {
		t.Fatalf("replayed str = %q, want v2", rep.Str)
	}
	if rep := svc2.store.Execute(0, []string{"ZSCORE", "persist:z", "b"}, false); rep.Str != "2.5" {
		t.Fatalf("replayed zset score = %q, want 2.5", rep.Str)
	}
	if rep := svc2.store.Execute(2, []string{"HGET", "db2:hash", "f"}, false); rep.Str != "ok" {
		t.Fatalf("replayed db2 hash = %q, want ok", rep.Str)
	}
}

func TestRedisPubSub(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "ps",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": false},
	}); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	subConn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer subConn.Close()
	subReader := bufio.NewReader(subConn)

	_, _ = subConn.Write(EncodeCommand([]string{"SUBSCRIBE", "news"}))
	// Consume subscribe ack (*3, $9, subscribe, $4, news, :1)
	for i := 0; i < 6; i++ {
		if _, err := subReader.ReadString('\n'); err != nil {
			t.Fatalf("read subscribe ack line %d: %v", i, err)
		}
	}

	pubConn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pubConn.Close()
	pubReader := bufio.NewReader(pubConn)

	if got := sendCmd(t, pubConn, pubReader, "PUBLISH", "news", "hello-midbox"); got != ":1" {
		t.Fatalf("PUBLISH = %q, want :1", got)
	}

	_ = subConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var lines []string
	for i := 0; i < 7; i++ {
		l, err := subReader.ReadString('\n')
		if err != nil {
			t.Fatalf("read pubsub msg line %d: %v", i, err)
		}
		lines = append(lines, strings.TrimSpace(l))
	}
	if lines[2] != "message" || lines[4] != "news" || lines[6] != "hello-midbox" {
		t.Fatalf("unexpected pubsub frame: %v", lines)
	}
}

func TestRedisHelloNegotiationAndWebCLIInfo(t *testing.T) {
	dir := t.TempDir()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": false},
	}); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	// RESP3 clients must receive -NOPROTO so they cleanly fall back to RESP2.
	if got := sendCmd(t, conn, r, "HELLO", "3"); !strings.HasPrefix(got, "-NOPROTO") {
		t.Fatalf("HELLO 3 = %q, want -NOPROTO...", got)
	}
	// HELLO 2 succeeds with an 8-element RESP2 array.
	if got := sendCmd(t, conn, r, "HELLO", "2"); got != "*8" {
		t.Fatalf("HELLO 2 header = %q, want *8", got)
	}
	for i := 0; i < 15; i++ {
		if _, err := r.ReadString('\n'); err != nil {
			t.Fatalf("drain HELLO 2 line %d: %v", i, err)
		}
	}

	if got := sendCmd(t, conn, r, "SET", "k:ttl", "v", "EX", "60"); got != "+OK" {
		t.Fatalf("SET EX = %q, want +OK", got)
	}

	res, err := svc.Inspect(context.Background(), "exec", map[string]any{"db": 0, "command": "INFO"})
	if err != nil {
		t.Fatalf("Inspect INFO: %v", err)
	}
	replyStr, _ := res.(map[string]any)["reply"].(string)
	if !strings.Contains(replyStr, "db0:keys=1,expires=1") {
		t.Fatalf("INFO reply = %q, want db0:keys=1,expires=1", replyStr)
	}
}

func BenchmarkStoreSet(b *testing.B) {
	store := newStore(16, nil)
	defer store.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Execute(0, []string{"SET", "k:" + strconv.Itoa(i%10000), "value-payload-32-bytes-0123456789"}, false)
	}
}

func BenchmarkStoreGet(b *testing.B) {
	store := newStore(16, nil)
	defer store.Close()
	for i := 0; i < 10000; i++ {
		store.Execute(0, []string{"SET", "k:" + strconv.Itoa(i), "value-payload-32-bytes-0123456789"}, false)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Execute(0, []string{"GET", "k:" + strconv.Itoa(i%10000)}, false)
	}
}

func BenchmarkZRangeTop10Of10k(b *testing.B) {
	store := newStore(16, nil)
	defer store.Close()
	for i := 0; i < 10000; i++ {
		store.Execute(0, []string{"ZADD", "board", strconv.Itoa(i), "member:" + strconv.Itoa(i)}, false)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Execute(0, []string{"ZREVRANGE", "board", "0", "9", "WITHSCORES"}, false)
	}
}

func BenchmarkTCPPipeline100Set(b *testing.B) {
	dir := b.TempDir()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{"aof": true, "fsync": "everysec"},
	}); err != nil {
		b.Fatalf("start: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		b.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReaderSize(conn, 64*1024)

	var batch []byte
	for i := 0; i < 100; i++ {
		batch = append(batch, EncodeCommand([]string{"SET", "p:" + strconv.Itoa(i), "payload-32-bytes-benchmark-value"})...)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := conn.Write(batch); err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 100; j++ {
			if _, err := r.ReadString('\n'); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func TestPermissiveAuthAndHello(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: t.TempDir(),
		Options: map[string]any{"aof": false, "password": "legacy-ignored-password"},
	}); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	send := func(args ...string) string {
		t.Helper()
		if _, err := conn.Write(EncodeCommand(args)); err != nil {
			t.Fatal(err)
		}
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(line)
	}

	// Direct command without AUTH works even if legacy password option was passed.
	if got := send("PING"); got != "+PONG" {
		t.Fatalf("PING without AUTH got %q, want +PONG", got)
	}
	// Arbitrary single-arg AUTH succeeds.
	if got := send("AUTH", "any-prod-password"); got != "+OK" {
		t.Fatalf("AUTH pass got %q, want +OK", got)
	}
	// Arbitrary user+pass AUTH succeeds.
	if got := send("AUTH", "prod-acl-user", "prod-acl-pass"); got != "+OK" {
		t.Fatalf("AUTH user pass got %q, want +OK", got)
	}
	// HELLO 2 AUTH with arbitrary credentials succeeds.
	if got := send("HELLO", "2", "AUTH", "other-user", "other-pass", "SETNAME", "dev-app"); !strings.HasPrefix(got, "*8") {
		t.Fatalf("HELLO 2 AUTH got %q, want *8 array header", got)
	}
}

func TestAutoAOFRewriteTriggersAndShrinks(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	startOpts := core.StartOptions{
		Project: "auto-rewrite",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{
			"aof":                    true,
			"fsync":                  "no",
			"databases":              4,
			"aof_rewrite_min_mb":     1,
			"aof_rewrite_percentage": 100,
		},
	}

	svc := New().(*Service)
	if err := svc.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("start redis: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	// Unit checks on ShouldAutoRewrite edge cases.
	if svc.aof.ShouldAutoRewrite(0, 100) {
		t.Fatalf("expected disabled auto-rewrite when minBytes == 0")
	}
	if svc.aof.ShouldAutoRewrite(1024, 0) {
		t.Fatalf("expected disabled auto-rewrite when pct == 0")
	}
	if svc.aof.ShouldAutoRewrite(1024*1024, 100) {
		t.Fatalf("expected false before reaching minBytes")
	}

	// Overwrite a small set of keys across DB 0 and DB 1 until AOF exceeds 1 MiB.
	pad := strings.Repeat("x", 512)
	const rounds = 2400
	for i := 0; i < rounds; i++ {
		k := fmt.Sprintf("hot:%d", i%10)
		v := fmt.Sprintf("v-%d-%s", i, pad)
		svc.store.Execute(i%2, []string{"SET", k, v}, true)
	}

	beforeSize := svc.aof.Size()
	if beforeSize < 1024*1024 {
		t.Fatalf("expected AOF size >= 1 MiB before auto-rewrite, got %d", beforeSize)
	}

	// Wait for the 1s background ticker to trigger and finish auto-rewrite.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := svc.aof.Stats()
		if st.RewriteCount >= 1 && !st.Rewriting {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	st := svc.aof.Stats()
	if st.RewriteCount < 1 || st.Rewriting {
		t.Fatalf("auto-rewrite did not complete in time: stats=%+v", st)
	}
	if st.FileSize >= 64*1024 {
		t.Fatalf("expected AOF to shrink dramatically below 64 KiB (was %d), got %d", beforeSize, st.FileSize)
	}
	if st.BaseSize != st.FileSize {
		t.Fatalf("expected baseSize (%d) == fileSize (%d) after rewrite", st.BaseSize, st.FileSize)
	}

	// Verify Metrics().Extra exposes the new AOF rewrite gauges.
	m := svc.Metrics()
	if got, _ := m.Extra["aof_rewrite_count"].(int64); got < 1 {
		t.Fatalf("Metrics().Extra[aof_rewrite_count] = %v, want >= 1", m.Extra["aof_rewrite_count"])
	}
	if got, _ := m.Extra["aof_base_bytes"].(int64); got != st.BaseSize {
		t.Fatalf("Metrics().Extra[aof_base_bytes] = %v, want %d", m.Extra["aof_base_bytes"], st.BaseSize)
	}
	if got, _ := m.Extra["aof_rewriting"].(bool); got {
		t.Fatalf("Metrics().Extra[aof_rewriting] = true, want false")
	}

	if _, err := os.Stat(filepath.Join(dir, "appendonly.aof.rewrite.tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected no leftover .rewrite.tmp file, stat err = %v", err)
	}

	// Capture expected final values before restart.
	expected := make(map[string]string)
	for db := 0; db < 2; db++ {
		for kIdx := 0; kIdx < 10; kIdx++ {
			k := fmt.Sprintf("hot:%d", kIdx)
			rep := svc.store.Execute(db, []string{"GET", k}, false)
			if rep.Type == ReplyBulkString && !rep.Null {
				expected[fmt.Sprintf("%d:%s", db, k)] = rep.Str
			}
		}
	}

	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc: %v", err)
	}

	// Restart fresh instance and verify replayed state matches exactly.
	startOpts.Port = freePort(t)
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("restart svc2: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	for db := 0; db < 2; db++ {
		for kIdx := 0; kIdx < 10; kIdx++ {
			k := fmt.Sprintf("hot:%d", kIdx)
			want, exists := expected[fmt.Sprintf("%d:%s", db, k)]
			rep := svc2.store.Execute(db, []string{"GET", k}, false)
			if !exists {
				if !rep.Null {
					t.Fatalf("db%d %s: got %+v, want null", db, k, rep)
				}
				continue
			}
			if rep.Type != ReplyBulkString || rep.Null || rep.Str != want {
				t.Fatalf("db%d %s: got %q, want %q", db, k, rep.Str, want)
			}
		}
	}
}

func TestConcurrentWritesDuringAOFRewriteNoDataLoss(t *testing.T) {
	dir := t.TempDir()
	startOpts := core.StartOptions{
		Project: "concurrent-rewrite",
		Host:    "127.0.0.1",
		Port:    freePort(t),
		DataDir: dir,
		Options: map[string]any{
			"aof":                    true,
			"fsync":                  "everysec",
			"databases":              4,
			"aof_rewrite_min_mb":     0, // controlled manually below
			"aof_rewrite_percentage": 100,
		},
	}

	svc := New().(*Service)
	if err := svc.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("start redis: %v", err)
	}

	// Seed baseline keys across DB 0 and DB 1 so snapshot work takes non-trivial time.
	for i := 0; i < 400; i++ {
		svc.store.Execute(i%2, []string{"SET", fmt.Sprintf("seed:%d", i), fmt.Sprintf("init-%d", i)}, true)
	}

	const numWriters = 8
	const opsPerWriter = 300

	var stopRewriter atomic.Bool
	var rewriteErrs sync.Mutex
	var recordedErrs []error
	var rewriteDoneWG sync.WaitGroup

	// Background rewriter firing repeated BGREWRITEAOF & RewriteAOFSync calls under load.
	rewriteDoneWG.Add(1)
	go func() {
		defer rewriteDoneWG.Done()
		iter := 0
		for !stopRewriter.Load() {
			iter++
			if iter%2 == 0 {
				_ = svc.store.StartBackgroundRewrite(func(err error) {
					if err != nil {
						rewriteErrs.Lock()
						recordedErrs = append(recordedErrs, err)
						rewriteErrs.Unlock()
					}
				})
				time.Sleep(3 * time.Millisecond)
			} else {
				if err := svc.store.RewriteAOFSync(context.Background()); err != nil {
					rewriteErrs.Lock()
					recordedErrs = append(recordedErrs, err)
					rewriteErrs.Unlock()
				}
			}
		}
	}()

	var writerWG sync.WaitGroup
	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(workerID int) {
			defer writerWG.Done()
			for i := 0; i < opsPerWriter; i++ {
				db := (workerID + i) % 2
				// Per-worker unique keys
				k := fmt.Sprintf("w%d:k%d", workerID, i%40)
				svc.store.Execute(db, []string{"SET", k, fmt.Sprintf("val-%d-%d", workerID, i)}, true)
				// Shared contended key overwritten across goroutines (verifies strict store/AOF order!)
				svc.store.Execute(db, []string{"SET", fmt.Sprintf("shared:hot:%d", i%5), fmt.Sprintf("w%d-i%d", workerID, i)}, true)
				// Shared atomic counter (verifies zero double-apply or lost delta!)
				svc.store.Execute(db, []string{"INCR", "shared:counter"}, true)
				// Hash updates
				svc.store.Execute(db, []string{"HSET", fmt.Sprintf("h:%d", workerID), fmt.Sprintf("f%d", i%20), fmt.Sprintf("hv-%d", i)}, true)
				// Periodic DEL
				if i%7 == 0 {
					svc.store.Execute(db, []string{"DEL", fmt.Sprintf("w%d:k%d", workerID, (i+13)%40)}, true)
				}
			}
		}(w)
	}

	writerWG.Wait()
	stopRewriter.Store(true)
	rewriteDoneWG.Wait()

	// Wait for any final background rewrite to settle.
	if err := svc.store.RewriteAOFSync(context.Background()); err != nil {
		t.Fatalf("final RewriteAOFSync: %v", err)
	}

	rewriteErrs.Lock()
	if len(recordedErrs) > 0 {
		t.Fatalf("unexpected rewrite errors during concurrent load: %v", recordedErrs)
	}
	rewriteErrs.Unlock()

	st := svc.aof.Stats()
	if st.RewriteCount < 2 {
		t.Fatalf("expected multiple rewrites to have completed, got %d", st.RewriteCount)
	}
	if _, err := os.Stat(filepath.Join(dir, "appendonly.aof.rewrite.tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected no leftover .rewrite.tmp file, stat err = %v", err)
	}

	// Snapshot entire in-memory state of DB 0 and DB 1.
	captureDB := func(store *Store, db int) map[string]any {
		keysRep := store.Execute(db, []string{"KEYS", "*"}, false)
		out := make(map[string]any, len(keysRep.Array))
		for _, kr := range keysRep.Array {
			key := kr.Str
			detail, ok := store.InspectKey(db, key)
			if !ok {
				continue
			}
			out[key] = detail["value"]
		}
		return out
	}

	wantDB0 := captureDB(svc.store, 0)
	wantDB1 := captureDB(svc.store, 1)

	// Sanity check shared counters sum to exact total increments across DB 0 + DB 1.
	c0, _ := strconv.Atoi(fmt.Sprint(wantDB0["shared:counter"]))
	c1, _ := strconv.Atoi(fmt.Sprint(wantDB1["shared:counter"]))
	if c0+c1 != numWriters*opsPerWriter {
		t.Fatalf("in-memory shared:counter sum = %d + %d = %d, want %d", c0, c1, c0+c1, numWriters*opsPerWriter)
	}

	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc: %v", err)
	}

	// Replay AOF into a fresh Store via restarted Service and assert 100% exact equality.
	startOpts.Port = freePort(t)
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), startOpts); err != nil {
		t.Fatalf("restart svc2: %v", err)
	}
	defer func() { _ = svc2.Stop(context.Background()) }()

	gotDB0 := captureDB(svc2.store, 0)
	gotDB1 := captureDB(svc2.store, 1)

	if !reflect.DeepEqual(gotDB0, wantDB0) {
		t.Fatalf("DB 0 mismatch after AOF replay: got %d keys, want %d keys", len(gotDB0), len(wantDB0))
	}
	if !reflect.DeepEqual(gotDB1, wantDB1) {
		t.Fatalf("DB 1 mismatch after AOF replay: got %d keys, want %d keys", len(gotDB1), len(wantDB1))
	}
}

func TestAOFRewriteAbortsCleanlyOnStop(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		dir := t.TempDir()
		startOpts := core.StartOptions{
			Project: "abort-rewrite",
			Host:    "127.0.0.1",
			Port:    freePort(t),
			DataDir: dir,
			Options: map[string]any{
				"aof":                    true,
				"fsync":                  "no",
				"databases":              2,
				"aof_rewrite_min_mb":     0,
				"aof_rewrite_percentage": 100,
			},
		}

		svc := New().(*Service)
		if err := svc.Start(context.Background(), startOpts); err != nil {
			t.Fatalf("iter %d start: %v", iter, err)
		}

		payload := strings.Repeat("a", 256)
		for i := 0; i < 1500; i++ {
			svc.store.Execute(i%2, []string{"SET", fmt.Sprintf("k:%d", i), payload}, true)
		}

		// Launch background rewrite and immediately race with concurrent writes + Stop().
		_ = svc.store.StartBackgroundRewrite(nil)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				svc.store.Execute(0, []string{"SET", fmt.Sprintf("tail:%d", i), "ok"}, true)
			}
		}()

		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := svc.Stop(stopCtx)
		cancel()
		wg.Wait()
		if err != nil {
			t.Fatalf("iter %d stop: %v", iter, err)
		}

		// No temp file may linger after Stop().
		if _, err := os.Stat(filepath.Join(dir, "appendonly.aof.rewrite.tmp")); !os.IsNotExist(err) {
			t.Fatalf("iter %d: leftover .rewrite.tmp after Stop(), err=%v", iter, err)
		}

		// Restarting on the same DataDir must cleanly replay without error and retain baseline keys.
		startOpts.Port = freePort(t)
		svc2 := New().(*Service)
		if err := svc2.Start(context.Background(), startOpts); err != nil {
			t.Fatalf("iter %d restart after abort: %v", iter, err)
		}
		if rep := svc2.store.Execute(0, []string{"GET", "k:0"}, false); rep.Str != payload {
			_ = svc2.Stop(context.Background())
			t.Fatalf("iter %d k:0 after restart = len %d, want %d", iter, len(rep.Str), len(payload))
		}
		if err := svc2.Stop(context.Background()); err != nil {
			t.Fatalf("iter %d stop svc2: %v", iter, err)
		}
	}
}

func TestAOFRewriteUnavailableAndInProgressErrors(t *testing.T) {
	dir := t.TempDir()
	aof, err := openAOF(filepath.Join(dir, "appendonly.aof"), "no")
	if err != nil {
		t.Fatalf("openAOF: %v", err)
	}
	store := newStore(4, aof)
	defer func() {
		store.Close()
		_ = aof.Close()
	}()

	// Hold an active rewrite slot so BGREWRITEAOF deterministically observes in-progress.
	if err := aof.BeginRewrite(); err != nil {
		t.Fatalf("BeginRewrite: %v", err)
	}
	rep := store.Execute(0, []string{"BGREWRITEAOF"}, false)
	if rep.Type != ReplyError || !strings.Contains(rep.Str, "already in progress") {
		t.Fatalf("BGREWRITEAOF while rewriting = %+v, want already in progress error", rep)
	}
	// Release the held rewrite slot cleanly.
	if err := aof.finishRewrite(nil); err != nil {
		t.Fatalf("finishRewrite: %v", err)
	}

	// Simulate an unavailable live file (a.file == nil && !a.closed) and verify
	// RewriteAOFSync and BGREWRITEAOF return errAOFUnavailable immediately (no busy-spin).
	aof.mu.Lock()
	origFile := aof.file
	aof.file = nil
	aof.mu.Unlock()
	defer func() {
		aof.mu.Lock()
		aof.file = origFile
		aof.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := store.RewriteAOFSync(ctx); !errors.Is(err, errAOFUnavailable) {
		t.Fatalf("RewriteAOFSync with nil file = %v, want errAOFUnavailable", err)
	}
	rep = store.Execute(0, []string{"BGREWRITEAOF"}, false)
	if rep.Type != ReplyError || !strings.Contains(rep.Str, "unavailable") {
		t.Fatalf("BGREWRITEAOF with nil file = %+v, want unavailable error", rep)
	}
}

func TestRedisConfigGetRealValues(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	svc := New().(*Service)

	err := svc.Start(context.Background(), core.StartOptions{
		Project: "cfg-test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: dir,
		Options: map[string]any{
			"aof":                    true,
			"fsync":                  "always",
			"databases":              8,
			"aof_rewrite_min_mb":     32,
			"aof_rewrite_percentage": 200,
			"lua_time_limit_ms":      2500,
		},
	})
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	replyStrings := func(rep Reply) []string {
		t.Helper()
		if rep.Type != ReplyArray {
			t.Fatalf("expected ReplyArray, got %+v", rep)
		}
		out := make([]string, len(rep.Array))
		for i, el := range rep.Array {
			if el.Type != ReplyBulkString {
				t.Fatalf("elem %d: expected ReplyBulkString, got %+v", i, el)
			}
			out[i] = el.Str
		}
		return out
	}

	// Single key lookups.
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "save"}, false)); !reflect.DeepEqual(got, []string{"save", ""}) {
		t.Fatalf("CONFIG GET save = %v, want [save \"\"]", got)
	}
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "appendonly"}, false)); !reflect.DeepEqual(got, []string{"appendonly", "yes"}) {
		t.Fatalf("CONFIG GET appendonly = %v, want [appendonly yes]", got)
	}

	// Multi-key lookup (exact redis-benchmark probe) + case-insensitive & deduplicated.
	wantBench := []string{"appendonly", "yes", "save", ""}
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "save", "appendonly"}, false)); !reflect.DeepEqual(got, wantBench) {
		t.Fatalf("CONFIG GET save appendonly = %v, want %v", got, wantBench)
	}
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "SAVE", "AppendOnly", "save"}, false)); !reflect.DeepEqual(got, wantBench) {
		t.Fatalf("CONFIG GET case-insensitive dedup = %v, want %v", got, wantBench)
	}

	// Prefix glob lookup.
	wantAppend := []string{
		"appendfilename", "appendonly.aof",
		"appendfsync", "always",
		"appendonly", "yes",
	}
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "append*"}, false)); !reflect.DeepEqual(got, wantAppend) {
		t.Fatalf("CONFIG GET append* = %v, want %v", got, wantAppend)
	}

	// Full wildcard lookup verifying all live runtime config keys in sorted order.
	wantAll := []string{
		"appendfilename", "appendonly.aof",
		"appendfsync", "always",
		"appendonly", "yes",
		"auto-aof-rewrite-min-size", strconv.FormatInt(32*1024*1024, 10),
		"auto-aof-rewrite-percentage", "200",
		"bind", "127.0.0.1",
		"databases", "8",
		"dir", dir,
		"lua-time-limit", "2500",
		"maxmemory", "0",
		"maxmemory-policy", "noeviction",
		"port", strconv.Itoa(port),
		"requirepass", "",
		"save", "",
	}
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "*"}, false)); !reflect.DeepEqual(got, wantAll) {
		t.Fatalf("CONFIG GET * =\n%v\nwant:\n%v", got, wantAll)
	}

	// Unknown key returns empty array.
	if got := replyStrings(svc.store.Execute(0, []string{"CONFIG", "GET", "does-not-exist"}, false)); len(got) != 0 {
		t.Fatalf("CONFIG GET unknown = %v, want []", got)
	}

	// Wire protocol round-trip for redis-benchmark probe.
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("dial redis: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	if _, err := conn.Write(EncodeCommand([]string{"CONFIG", "GET", "save", "appendonly"})); err != nil {
		t.Fatalf("write CONFIG GET: %v", err)
	}
	gotWire, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("read CONFIG GET wire reply: %v", err)
	}
	if !reflect.DeepEqual(gotWire, wantBench) {
		t.Fatalf("wire CONFIG GET save appendonly = %v, want %v", gotWire, wantBench)
	}

	// CONFIG SET / RESETSTAT / REWRITE and wrong arg counts.
	for _, okCmd := range [][]string{
		{"CONFIG", "SET", "maxmemory", "0"},
		{"CONFIG", "SET", "save", "", "appendfsync", "everysec"},
		{"CONFIG", "RESETSTAT"},
		{"CONFIG", "REWRITE"},
	} {
		if rep := svc.store.Execute(0, okCmd, false); rep.Type != ReplySimpleString || rep.Str != "OK" {
			t.Fatalf("%v = %+v, want +OK", okCmd, rep)
		}
	}
	for _, badCmd := range [][]string{
		{"CONFIG"},
		{"CONFIG", "GET"},
		{"CONFIG", "SET"},
		{"CONFIG", "SET", "save"},
		{"CONFIG", "SET", "save", "", "appendonly"},
		{"CONFIG", "RESETSTAT", "extra"},
		{"CONFIG", "REWRITE", "extra"},
	} {
		if rep := svc.store.Execute(0, badCmd, false); rep.Type != ReplyError || !strings.Contains(rep.Str, "wrong number of arguments for 'config'") {
			t.Fatalf("%v = %+v, want wrongArgs(config)", badCmd, rep)
		}
	}

	// Verify AOF disabled reports appendonly=no.
	svcNoAOF := New().(*Service)
	if err := svcNoAOF.Start(context.Background(), core.StartOptions{
		Project: "cfg-noaof",
		Host:    "127.0.0.1",
		Port:    freePort(t),
		DataDir: t.TempDir(),
		Options: map[string]any{"aof": false},
	}); err != nil {
		t.Fatalf("start redis without aof: %v", err)
	}
	defer func() { _ = svcNoAOF.Stop(context.Background()) }()
	if got := replyStrings(svcNoAOF.store.Execute(0, []string{"CONFIG", "GET", "appendonly"}, false)); !reflect.DeepEqual(got, []string{"appendonly", "no"}) {
		t.Fatalf("CONFIG GET appendonly (aof=false) = %v, want [appendonly no]", got)
	}
}
