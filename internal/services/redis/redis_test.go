package redis

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
