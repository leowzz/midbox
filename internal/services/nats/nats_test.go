package nats

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// --- Minimal real TCP NATS wire client helper for tests ---

type wireMsg struct {
	isHMsg     bool
	subject    string
	sid        string
	replyTo    string
	rawHeaders []byte
	payload    []byte
}

type testClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
	info ServerInfo
}

func dialTestClient(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial nats %s: %v", addr, err)
	}
	br := bufio.NewReaderSize(conn, 32*1024)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := readControlLine(br, maxControlLineBytes)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read INFO: %v", err)
	}
	if !strings.HasPrefix(line, "INFO ") {
		_ = conn.Close()
		t.Fatalf("expected INFO greeting, got %q", line)
	}
	var info ServerInfo
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "INFO ")), &info); err != nil {
		_ = conn.Close()
		t.Fatalf("parse INFO JSON %q: %v", line, err)
	}
	return &testClient{t: t, conn: conn, br: br, info: info}
}

func (c *testClient) close() { _ = c.conn.Close() }

func (c *testClient) writeRaw(s string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c.conn, s); err != nil {
		c.t.Fatalf("write %q: %v", s, err)
	}
}

func (c *testClient) readLine(timeout time.Duration) string {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	line, err := readControlLine(c.br, maxControlLineBytes)
	if err != nil {
		c.t.Fatalf("read line: %v", err)
	}
	return line
}

func (c *testClient) readMsg(timeout time.Duration) wireMsg {
	c.t.Helper()
	line := c.readLine(timeout)
	op, rest := splitOp(line)
	fields := strings.Fields(rest)
	switch op {
	case "MSG":
		var subject, sid, replyTo, sizeStr string
		if len(fields) == 3 {
			subject, sid, sizeStr = fields[0], fields[1], fields[2]
		} else if len(fields) == 4 {
			subject, sid, replyTo, sizeStr = fields[0], fields[1], fields[2], fields[3]
		} else {
			c.t.Fatalf("malformed MSG line: %q", line)
		}
		n, err := strconv.Atoi(sizeStr)
		if err != nil {
			c.t.Fatalf("parse MSG size %q: %v", sizeStr, err)
		}
		payload, err := readPayloadWithCRLF(c.br, n)
		if err != nil {
			c.t.Fatalf("read MSG payload: %v", err)
		}
		return wireMsg{subject: subject, sid: sid, replyTo: replyTo, payload: payload}

	case "HMSG":
		var subject, sid, replyTo, hdrStr, totStr string
		if len(fields) == 4 {
			subject, sid, hdrStr, totStr = fields[0], fields[1], fields[2], fields[3]
		} else if len(fields) == 5 {
			subject, sid, replyTo, hdrStr, totStr = fields[0], fields[1], fields[2], fields[3], fields[4]
		} else {
			c.t.Fatalf("malformed HMSG line: %q", line)
		}
		hdrLen, err1 := strconv.Atoi(hdrStr)
		totLen, err2 := strconv.Atoi(totStr)
		if err1 != nil || err2 != nil {
			c.t.Fatalf("parse HMSG lengths %q: %v %v", line, err1, err2)
		}
		body, err := readPayloadWithCRLF(c.br, totLen)
		if err != nil {
			c.t.Fatalf("read HMSG body: %v", err)
		}
		return wireMsg{
			isHMsg:     true,
			subject:    subject,
			sid:        sid,
			replyTo:    replyTo,
			rawHeaders: body[:hdrLen],
			payload:    body[hdrLen:],
		}
	default:
		c.t.Fatalf("expected MSG/HMSG, got %q", line)
		return wireMsg{}
	}
}

func (c *testClient) expectNoData(d time.Duration) {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(d))
	line, err := readControlLine(c.br, maxControlLineBytes)
	if err == nil {
		c.t.Fatalf("expected no data, but got %q", line)
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		c.t.Fatalf("expected timeout waiting for silence, got %v", err)
	}
}

func startTestService(t *testing.T, opts map[string]any, dataDir string) *Service {
	t.Helper()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	}); err != nil {
		t.Fatalf("start nats service: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc
}

// --- 1. Subject validation & matching tests ---

func TestSubjectValidationAndMatch(t *testing.T) {
	validPub := []string{"foo", "foo.bar", "a.b.c.d", "_INBOX.123.abc", "$SYS.info"}
	for _, s := range validPub {
		if err := ValidatePublishSubject(s); err != nil {
			t.Fatalf("expected valid publish subject %q, got %v", s, err)
		}
		if err := ValidateSubscribeSubject(s); err != nil {
			t.Fatalf("expected valid subscribe subject %q, got %v", s, err)
		}
	}

	invalidPub := []string{"", ".", ".foo", "foo.", "foo..bar", "foo.*", "foo.>", "foo bar", "foo\tbar"}
	for _, s := range invalidPub {
		if err := ValidatePublishSubject(s); err == nil {
			t.Fatalf("expected invalid publish subject %q", s)
		}
	}

	validSub := []string{"*", ">", "foo.*", "foo.>", "*.bar.*", "a.*.c.>"}
	for _, s := range validSub {
		if err := ValidateSubscribeSubject(s); err != nil {
			t.Fatalf("expected valid subscribe subject %q, got %v", s, err)
		}
	}

	invalidSub := []string{"", ".", ".a", "a.", "a..b", "a.>.b", "foo*", "*bar", "foo>", "a b"}
	for _, s := range invalidSub {
		if err := ValidateSubscribeSubject(s); err == nil {
			t.Fatalf("expected invalid subscribe subject %q", s)
		}
	}

	cases := []struct {
		pattern string
		subject string
		want    bool
	}{
		{"foo.bar", "foo.bar", true},
		{"foo.bar", "foo.baz", false},
		{"foo.*", "foo.bar", true},
		{"foo.*", "foo.bar.baz", false},
		{"foo.*", "foo", false},
		{"*.bar.*", "a.bar.c", true},
		{"*.bar.*", "a.bar.c.d", false},
		{"foo.>", "foo.bar", true},
		{"foo.>", "foo.bar.baz", true},
		{"foo.>", "foo", false},
		{">", "a", true},
		{">", "a.b.c", true},
		{"orders.*.created", "orders.us.created", true},
		{"orders.*.created", "orders.us.paid", false},
	}
	for _, tc := range cases {
		if got := MatchSubject(tc.pattern, tc.subject); got != tc.want {
			t.Fatalf("MatchSubject(%q, %q) = %v, want %v", tc.pattern, tc.subject, got, tc.want)
		}
	}
}

// --- 2. Router tests (wildcards, queue groups, echo, max_msgs) ---

func TestSubjectRouterQueueAndAutoUnsub(t *testing.T) {
	r := NewSubjectRouter()

	sBroadcast := &Subscription{ClientID: 1, SID: "1", Subject: "jobs.>"}
	sQueue1 := &Subscription{ClientID: 2, SID: "1", Subject: "jobs.*", QueueGroup: "workers"}
	sQueue2 := &Subscription{ClientID: 3, SID: "1", Subject: "jobs.*", QueueGroup: "workers"}
	if err := r.Subscribe(sBroadcast); err != nil {
		t.Fatal(err)
	}
	if err := r.Subscribe(sQueue1); err != nil {
		t.Fatal(err)
	}
	if err := r.Subscribe(sQueue2); err != nil {
		t.Fatal(err)
	}

	counts := map[uint64]int{}
	for i := 0; i < 6; i++ {
		matched := r.Match("jobs.build", 0)
		if len(matched) != 2 {
			t.Fatalf("expected 2 matches (1 broadcast + 1 queue), got %d", len(matched))
		}
		for _, m := range matched {
			counts[m.ClientID]++
		}
	}
	if counts[1] != 6 || counts[2] != 3 || counts[3] != 3 {
		t.Fatalf("unexpected delivery distribution: %+v", counts)
	}

	// Exclude client 2 (echo: false) -> queue picks client 3 every time.
	for i := 0; i < 4; i++ {
		matched := r.Match("jobs.build", 2)
		for _, m := range matched {
			if m.ClientID == 2 {
				t.Fatalf("client 2 must be excluded when echo=false")
			}
		}
	}

	// Unsubscribe and verify trie pruning.
	r.Unsubscribe(sBroadcast)
	r.Unsubscribe(sQueue1)
	r.Unsubscribe(sQueue2)
	if r.Count() != 0 {
		t.Fatalf("expected 0 subs after unsubscribe, got %d", r.Count())
	}
	if len(r.root.children) != 0 {
		t.Fatalf("expected pruned empty trie root, got %d children", len(r.root.children))
	}
}

// --- 3. Real TCP Wire Protocol Tests ---

func TestWireProtocolAuthAndErrors(t *testing.T) {
	svc := startTestService(t, map[string]any{
		"auth_token":     "s3cr3t-token",
		"max_payload_kb": 64,
		"persist_history": false,
	}, t.TempDir())

	// INFO reports auth_required=true and configured fields.
	bad := dialTestClient(t, svc.Addr())
	defer bad.close()
	if !bad.info.AuthRequired || !bad.info.Headers || bad.info.ServerName != "midbox-nats" || bad.info.MaxPayload != 64*1024 {
		t.Fatalf("unexpected INFO: %+v", bad.info)
	}

	// Wrong token -> Authorization Violation and close.
	bad.writeRaw("CONNECT {\"auth_token\":\"wrong\",\"verbose\":false}\r\n")
	errLine := bad.readLine(2 * time.Second)
	if !strings.Contains(errLine, "Authorization Violation") {
		t.Fatalf("expected Authorization Violation, got %q", errLine)
	}
	_ = bad.conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := bad.br.ReadByte(); err == nil {
		t.Fatalf("expected connection closed after auth violation")
	}

	// Valid token + verbose:true -> +OK, PING -> PONG, invalid subject -> -ERR, unknown op -> -ERR.
	good := dialTestClient(t, svc.Addr())
	defer good.close()
	good.writeRaw("CONNECT {\"auth_token\":\"s3cr3t-token\",\"verbose\":true,\"pedantic\":true,\"name\":\"tester\",\"lang\":\"go\"}\r\n")
	if got := good.readLine(2 * time.Second); got != "+OK" {
		t.Fatalf("expected +OK for verbose CONNECT, got %q", got)
	}
	good.writeRaw("PING\r\n")
	if got := good.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}
	good.writeRaw("SUB foo..bar 1\r\n")
	if got := good.readLine(2 * time.Second); !strings.Contains(got, "Invalid Subject") {
		t.Fatalf("expected Invalid Subject, got %q", got)
	}
	good.writeRaw("BOGUS_CMD 123\r\n")
	if got := good.readLine(2 * time.Second); !strings.Contains(got, "Unknown Protocol Operation") {
		t.Fatalf("expected Unknown Protocol Operation, got %q", got)
	}

	// Oversized PUB -> Maximum Payload Violation.
	good.writeRaw(fmt.Sprintf("PUB huge.msg %d\r\n", 64*1024+1))
	if got := good.readLine(2 * time.Second); !strings.Contains(got, "Maximum Payload Violation") {
		t.Fatalf("expected Maximum Payload Violation, got %q", got)
	}
}

func TestWireProtocolPubSubHeadersNoRespondersAndUnsub(t *testing.T) {
	svc := startTestService(t, map[string]any{
		"persist_history": false,
	}, t.TempDir())

	// Subscriber with headers: true
	subHdr := dialTestClient(t, svc.Addr())
	defer subHdr.close()
	subHdr.writeRaw("CONNECT {\"verbose\":false,\"headers\":true,\"name\":\"hdr-sub\"}\r\n")
	subHdr.writeRaw("SUB orders.* 1\r\n")
	subHdr.writeRaw("PING\r\n")
	if got := subHdr.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	// Subscriber without headers (headers: false) -> must receive downgraded MSG
	subPlain := dialTestClient(t, svc.Addr())
	defer subPlain.close()
	subPlain.writeRaw("CONNECT {\"verbose\":false,\"headers\":false,\"name\":\"plain-sub\"}\r\n")
	subPlain.writeRaw("SUB orders.> 2\r\n")
	subPlain.writeRaw("UNSUB 2 2\r\n") // auto-unsub after 2 messages
	subPlain.writeRaw("PING\r\n")
	if got := subPlain.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	// Publisher with headers: true, no_responders: true, echo: false
	pub := dialTestClient(t, svc.Addr())
	defer pub.close()
	pub.writeRaw("CONNECT {\"verbose\":false,\"headers\":true,\"no_responders\":true,\"echo\":false,\"name\":\"pub-req\"}\r\n")
	pub.writeRaw("SUB orders.created 9\r\n") // should NOT receive its own echo
	pub.writeRaw("SUB _INBOX.req.* 10\r\n")
	pub.writeRaw("PING\r\n")
	if got := pub.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	// 1. HPUB with headers
	hdrBlock := "NATS/1.0\r\nX-Trace: abc-123\r\n\r\n"
	body := "hello-hdr"
	pub.writeRaw(fmt.Sprintf("HPUB orders.created %d %d\r\n%s%s\r\n", len(hdrBlock), len(hdrBlock)+len(body), hdrBlock, body))

	m1 := subHdr.readMsg(2 * time.Second)
	if !m1.isHMsg || m1.subject != "orders.created" || string(m1.rawHeaders) != hdrBlock || string(m1.payload) != body {
		t.Fatalf("unexpected HMSG on hdr-sub: %+v", m1)
	}
	m2 := subPlain.readMsg(2 * time.Second)
	if m2.isHMsg || m2.subject != "orders.created" || string(m2.payload) != body {
		t.Fatalf("expected downgraded MSG on plain-sub, got %+v", m2)
	}
	// Publisher has echo: false -> must not receive orders.created on sid 9
	pub.expectNoData(100 * time.Millisecond)

	// 2. Second & third PUB to verify UNSUB max_msgs=2 on subPlain
	pub.writeRaw("PUB orders.paid 3\r\nm-2\r\n")
	pub.writeRaw("PUB orders.shipped 3\r\nm-3\r\n")
	_ = subHdr.readMsg(2 * time.Second)
	_ = subHdr.readMsg(2 * time.Second)
	mPlain2 := subPlain.readMsg(2 * time.Second)
	if string(mPlain2.payload) != "m-2" {
		t.Fatalf("expected m-2 on plain-sub, got %q", mPlain2.payload)
	}
	subPlain.expectNoData(100 * time.Millisecond)

	// 3. No Responders: publish with reply-to to subject with 0 matching subscribers (including self when echo:false!)
	pub.writeRaw("PUB nobody.listening _INBOX.req.1 4\r\nping\r\n")
	nr := pub.readMsg(2 * time.Second)
	if !nr.isHMsg || nr.subject != "_INBOX.req.1" || nr.sid != "10" || string(nr.rawHeaders) != "NATS/1.0 503\r\n\r\n" || len(nr.payload) != 0 {
		t.Fatalf("expected 503 No Responders HMSG, got %+v (hdr=%q)", nr, string(nr.rawHeaders))
	}

	// 4. Self-only subscriber with echo:false must also trigger 503 No Responders
	pub.writeRaw("SUB self.only 11\r\n")
	pub.writeRaw("PING\r\n")
	if got := pub.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}
	pub.writeRaw("PUB self.only _INBOX.req.2 4\r\nping\r\n")
	nrSelf := pub.readMsg(2 * time.Second)
	if !nrSelf.isHMsg || nrSelf.subject != "_INBOX.req.2" || string(nrSelf.rawHeaders) != "NATS/1.0 503\r\n\r\n" {
		t.Fatalf("expected 503 No Responders for self-only echo:false, got %+v", nrSelf)
	}
}

func TestUsernamePasswordAuth(t *testing.T) {
	svc := startTestService(t, map[string]any{
		"username":        "admin",
		"password":        "pass123",
		"persist_history": false,
	}, t.TempDir())

	bad := dialTestClient(t, svc.Addr())
	defer bad.close()
	bad.writeRaw("CONNECT {\"user\":\"admin\",\"pass\":\"wrong\",\"verbose\":false}\r\n")
	if got := bad.readLine(2 * time.Second); !strings.Contains(got, "Authorization Violation") {
		t.Fatalf("expected Authorization Violation for wrong pass, got %q", got)
	}

	good := dialTestClient(t, svc.Addr())
	defer good.close()
	good.writeRaw("CONNECT {\"user\":\"admin\",\"pass\":\"pass123\",\"verbose\":true}\r\n")
	if got := good.readLine(2 * time.Second); got != "+OK" {
		t.Fatalf("expected +OK for valid user/pass, got %q", got)
	}
}

func TestMalformedHPUBHeaderRejected(t *testing.T) {
	svc := startTestService(t, map[string]any{
		"persist_history": false,
	}, t.TempDir())

	c := dialTestClient(t, svc.Addr())
	defer c.close()
	c.writeRaw("CONNECT {\"verbose\":false,\"headers\":true}\r\n")

	// Missing blank-line \r\n\r\n terminator -> must return -ERR 'Invalid Header'
	badHdr := "NATS/1.0\r\nX-Foo: bar\r\n"
	body := "hi"
	c.writeRaw(fmt.Sprintf("HPUB bad.hdr %d %d\r\n%s%s\r\n", len(badHdr), len(badHdr)+len(body), badHdr, body))
	if got := c.readLine(2 * time.Second); !strings.Contains(got, "Invalid Header") {
		t.Fatalf("expected Invalid Header error, got %q", got)
	}

	// Bad version line without space/CRLF -> must return -ERR 'Invalid Header'
	badVer := "NATS/1.0junk\r\n\r\n"
	c.writeRaw(fmt.Sprintf("HPUB bad.ver %d %d\r\n%s%s\r\n", len(badVer), len(badVer)+len(body), badVer, body))
	if got := c.readLine(2 * time.Second); !strings.Contains(got, "Invalid Header") {
		t.Fatalf("expected Invalid Header error for bad version line, got %q", got)
	}
}

func TestConcurrentQueueGroupAutoUnsubNoDrops(t *testing.T) {
	b, err := newBroker(brokerConfig{
		Host:            "127.0.0.1",
		Port:            4222,
		MaxPayloadBytes: defaultMaxPayloadBytes,
		MaxMessageRing:  500,
		PersistHistory:  false,
	})
	if err != nil {
		t.Fatal(err)
	}

	var limitedGot, unlimitedGot int64
	var mu sync.Mutex
	subLimited := &Subscription{
		ClientID:   1,
		SID:        "1",
		Subject:    "jobs.work",
		QueueGroup: "pool",
		maxMsgs:    25,
		onDeliver: func(_, _ string, _, _ []byte) {
			mu.Lock()
			limitedGot++
			mu.Unlock()
		},
	}
	subUnlimited := &Subscription{
		ClientID:   2,
		SID:        "1",
		Subject:    "jobs.work",
		QueueGroup: "pool",
		onDeliver: func(_, _ string, _, _ []byte) {
			mu.Lock()
			unlimitedGot++
			mu.Unlock()
		},
	}
	if err := b.router.Subscribe(subLimited); err != nil {
		t.Fatal(err)
	}
	if err := b.router.Subscribe(subUnlimited); err != nil {
		t.Fatal(err)
	}

	const publishers = 8
	const perPub = 50
	const total = publishers * perPub

	var wg sync.WaitGroup
	var dropped int64
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perPub; i++ {
				_, matched := b.Publish("pub", "jobs.work", "", nil, []byte("x"))
				if matched != 1 {
					mu.Lock()
					dropped++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()

	if dropped != 0 {
		t.Fatalf("expected 0 dropped messages during concurrent UNSUB max_msgs, got %d", dropped)
	}
	if limitedGot != 25 {
		t.Fatalf("expected limited worker to receive exactly 25 messages, got %d", limitedGot)
	}
	if limitedGot+unlimitedGot != total {
		t.Fatalf("expected total %d deliveries, got limited=%d unlimited=%d", total, limitedGot, unlimitedGot)
	}
}

func TestHistoryPersistenceAndInspector(t *testing.T) {
	dir := t.TempDir()
	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{
			"max_message_ring": 100,
			"persist_history":  true,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Seed demo + inspector publish
	resSeed, err := svc1.Inspect(context.Background(), "seed_demo", nil)
	if err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	if resSeed.(map[string]any)["status"] != "seeded" {
		t.Fatalf("unexpected seed result: %+v", resSeed)
	}
	_, err = svc1.Inspect(context.Background(), "publish", map[string]any{
		"subject": "custom.persist.check",
		"headers": map[string]any{"X-Env": "dev"},
		"payload": `{"persisted":true}`,
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Stop -> must flush history.jsonl atomically
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "history.jsonl")); err != nil {
		t.Fatalf("expected history.jsonl to exist: %v", err)
	}

	// Restart a brand new Service pointing at the same DataDir
	svc2 := startTestService(t, map[string]any{
		"max_message_ring": 100,
		"persist_history":  true,
	}, dir)

	resMsgs, err := svc2.Inspect(context.Background(), "messages", map[string]any{
		"subject": "custom.>",
		"q":       "persisted",
		"limit":   10,
	})
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	msgs := resMsgs.(map[string]any)["messages"].([]HistoryMessage)
	if len(msgs) != 1 || msgs[0].Subject != "custom.persist.check" || msgs[0].Headers["X-Env"] != "dev" {
		t.Fatalf("persisted message mismatch after restart: %+v", msgs)
	}

	// Clear history
	if _, err := svc2.Inspect(context.Background(), "clear_history", nil); err != nil {
		t.Fatalf("clear_history: %v", err)
	}
	resAfterClear, _ := svc2.Inspect(context.Background(), "messages", nil)
	if len(resAfterClear.(map[string]any)["messages"].([]HistoryMessage)) != 0 {
		t.Fatalf("expected 0 messages after clear_history")
	}
}

// --- 4. Benchmarks ---

func BenchmarkSubjectMatch(b *testing.B) {
	patterns := []string{
		"orders.us.created",
		"orders.*.created",
		"orders.>",
		"telemetry.*.node-01.>",
		">",
	}
	subjects := []string{
		"orders.us.created",
		"orders.eu.created",
		"orders.us.paid",
		"telemetry.prod.node-01.cpu.load",
		"payments.settled",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = MatchSubject(patterns[i%len(patterns)], subjects[i%len(subjects)])
	}
}

func BenchmarkNATSPubSub(b *testing.B) {
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"max_message_ring": 1000,
			"persist_history":  false,
		},
	}); err != nil {
		b.Fatal(err)
	}
	defer svc.Stop(context.Background())

	subConn, err := net.Dial("tcp", svc.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer subConn.Close()
	subBR := bufio.NewReaderSize(subConn, 64*1024)
	_, _ = readControlLine(subBR, maxControlLineBytes) // INFO
	_, _ = io.WriteString(subConn, "CONNECT {\"verbose\":false}\r\nSUB bench.* 1\r\nPING\r\n")
	_, _ = readControlLine(subBR, maxControlLineBytes) // PONG

	pubConn, err := net.Dial("tcp", svc.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer pubConn.Close()
	pubBR := bufio.NewReaderSize(pubConn, 64*1024)
	_, _ = readControlLine(pubBR, maxControlLineBytes) // INFO
	_, _ = io.WriteString(pubConn, "CONNECT {\"verbose\":false}\r\nPING\r\n")
	_, _ = readControlLine(pubBR, maxControlLineBytes) // PONG

	pubBW := bufio.NewWriterSize(pubConn, 64*1024)
	pubFrame := []byte("PUB bench.item 11\r\nhello-bench\r\n")

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var discard [13]byte
		for i := 0; i < b.N; i++ {
			if _, err := readControlLine(subBR, maxControlLineBytes); err != nil {
				return
			}
			if _, err := io.ReadFull(subBR, discard[:]); err != nil {
				return
			}
		}
	}()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := pubBW.Write(pubFrame); err != nil {
			b.Fatal(err)
		}
		if i&31 == 31 || i == b.N-1 {
			if err := pubBW.Flush(); err != nil {
				b.Fatal(err)
			}
		}
	}
	wg.Wait()
	b.StopTimer()
}
