package smoke

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// --- Real TCP NATS Wire Client for Smoke Tests ---

type natsWireMsg struct {
	isHMsg     bool
	subject    string
	sid        string
	replyTo    string
	rawHeaders string
	payload    string
}

type natsClient struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
	info map[string]any
}

func dialNATS(t *testing.T, addr string) *natsClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial nats %s: %v", addr, err)
	}
	br := bufio.NewReaderSize(conn, 32*1024)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	line, err := br.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read nats INFO: %v", err)
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "INFO ") {
		_ = conn.Close()
		t.Fatalf("expected INFO greeting, got %q", line)
	}
	var info map[string]any
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "INFO ")), &info); err != nil {
		_ = conn.Close()
		t.Fatalf("decode INFO JSON: %v", err)
	}
	return &natsClient{t: t, conn: conn, br: br, info: info}
}

func (c *natsClient) close() { _ = c.conn.Close() }

func (c *natsClient) send(raw string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c.conn, raw); err != nil {
		c.t.Fatalf("nats write: %v", err)
	}
}

func (c *natsClient) readLine(timeout time.Duration) string {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	line, err := c.br.ReadString('\n')
	if err != nil {
		c.t.Fatalf("nats readLine: %v", err)
	}
	return strings.TrimRight(line, "\r\n")
}

func (c *natsClient) connect(opts map[string]any) {
	c.t.Helper()
	raw, err := json.Marshal(opts)
	if err != nil {
		c.t.Fatalf("marshal CONNECT: %v", err)
	}
	c.send(fmt.Sprintf("CONNECT %s\r\n", raw))
	if v, ok := opts["verbose"].(bool); !ok || v {
		if got := c.readLine(2 * time.Second); got != "+OK" {
			c.t.Fatalf("expected +OK after verbose CONNECT, got %q", got)
		}
	}
}

func (c *natsClient) ping() {
	c.t.Helper()
	c.send("PING\r\n")
	if got := c.readLine(2 * time.Second); got != "PONG" {
		c.t.Fatalf("expected PONG, got %q", got)
	}
}

func (c *natsClient) readMsg(timeout time.Duration) natsWireMsg {
	c.t.Helper()
	line := c.readLine(timeout)
	fields := strings.Fields(line)
	if len(fields) < 4 {
		c.t.Fatalf("unexpected frame header %q", line)
	}
	switch fields[0] {
	case "MSG":
		var subject, sid, replyTo, sizeStr string
		if len(fields) == 4 {
			subject, sid, sizeStr = fields[1], fields[2], fields[3]
		} else if len(fields) == 5 {
			subject, sid, replyTo, sizeStr = fields[1], fields[2], fields[3], fields[4]
		} else {
			c.t.Fatalf("malformed MSG header %q", line)
		}
		n, err := strconv.Atoi(sizeStr)
		if err != nil {
			c.t.Fatalf("parse MSG size %q: %v", sizeStr, err)
		}
		buf := make([]byte, n+2)
		_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
		if _, err := io.ReadFull(c.br, buf); err != nil {
			c.t.Fatalf("read MSG payload: %v", err)
		}
		return natsWireMsg{
			subject: subject,
			sid:     sid,
			replyTo: replyTo,
			payload: string(buf[:n]),
		}

	case "HMSG":
		var subject, sid, replyTo, hdrStr, totStr string
		if len(fields) == 5 {
			subject, sid, hdrStr, totStr = fields[1], fields[2], fields[3], fields[4]
		} else if len(fields) == 6 {
			subject, sid, replyTo, hdrStr, totStr = fields[1], fields[2], fields[3], fields[4], fields[5]
		} else {
			c.t.Fatalf("malformed HMSG header %q", line)
		}
		hdrLen, err1 := strconv.Atoi(hdrStr)
		totLen, err2 := strconv.Atoi(totStr)
		if err1 != nil || err2 != nil {
			c.t.Fatalf("parse HMSG lengths %q: %v %v", line, err1, err2)
		}
		buf := make([]byte, totLen+2)
		_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
		if _, err := io.ReadFull(c.br, buf); err != nil {
			c.t.Fatalf("read HMSG body: %v", err)
		}
		return natsWireMsg{
			isHMsg:     true,
			subject:    subject,
			sid:        sid,
			replyTo:    replyTo,
			rawHeaders: string(buf[:hdrLen]),
			payload:    string(buf[hdrLen:totLen]),
		}

	default:
		c.t.Fatalf("expected MSG/HMSG, got %q", line)
		return natsWireMsg{}
	}
}

func (c *natsClient) expectSilence(d time.Duration) {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(d))
	line, err := c.br.ReadString('\n')
	if err == nil {
		c.t.Fatalf("expected silence, got %q", strings.TrimSpace(line))
	}
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		c.t.Fatalf("expected read timeout, got %v", err)
	}
}

func TestSmokeNATS(t *testing.T) {
	env := startEnv(t)

	addr := env.startService(t, "nats", map[string]any{
		"max_payload_kb":   512,
		"max_message_ring": 500,
		"persist_history":  true,
	})

	t.Run("protocol/info_connect_auth", func(t *testing.T) {
		cAny := dialNATS(t, addr)
		defer cAny.close()
		if cAny.info["server_name"] != "midbox-nats" || cAny.info["headers"] != true || cAny.info["jetstream"] != true || cAny.info["auth_required"] != false {
			t.Fatalf("unexpected INFO payload: %+v", cAny.info)
		}
		// Arbitrary auth_token / user / pass are accepted and ignored in dev mode.
		cAny.connect(map[string]any{
			"auth_token": "any-dev-token",
			"verbose":    true,
			"name":       "smoke-any-token",
			"lang":       "go",
		})
		cAny.ping()

		cUser := dialNATS(t, addr)
		defer cUser.close()
		cUser.connect(map[string]any{
			"user":    "prod-user",
			"pass":    "prod-secret",
			"verbose": true,
			"name":    "smoke-any-userpass",
			"lang":    "go",
		})
		cUser.ping()
	})

	t.Run("protocol/wildcards_queue_echo_unsub", func(t *testing.T) {
		subStar := dialNATS(t, addr)
		defer subStar.close()
		subStar.connect(map[string]any{"verbose": false, "name": "sub-star"})
		subStar.send("SUB orders.*.created 1\r\n")
		subStar.ping()

		subTail := dialNATS(t, addr)
		defer subTail.close()
		subTail.connect(map[string]any{"verbose": false, "name": "sub-tail"})
		subTail.send("SUB orders.> 1\r\n")
		subTail.send("UNSUB 1 2\r\n") // auto-unsub after 2 messages
		subTail.ping()

		q1 := dialNATS(t, addr)
		defer q1.close()
		q1.connect(map[string]any{"verbose": false, "name": "q-worker-1"})
		q1.send("SUB jobs.* workers 1\r\n")
		q1.ping()

		q2 := dialNATS(t, addr)
		defer q2.close()
		q2.connect(map[string]any{"verbose": false, "name": "q-worker-2"})
		q2.send("SUB jobs.* workers 1\r\n")
		q2.ping()

		nonQueue := dialNATS(t, addr)
		defer nonQueue.close()
		nonQueue.connect(map[string]any{"verbose": false, "name": "jobs-auditor"})
		nonQueue.send("SUB jobs.* 1\r\n")
		nonQueue.ping()

		pub := dialNATS(t, addr)
		defer pub.close()
		pub.connect(map[string]any{"verbose": false, "echo": false, "name": "smoke-pub"})
		pub.send("SUB orders.us.created 1\r\n") // must NOT echo back to pub
		pub.ping()

		// Wildcard + UNSUB max_msgs + echo:false
		pub.send("PUB orders.us.created 2\r\no1\r\n")
		pub.send("PUB orders.eu.created 2\r\no2\r\n")
		pub.send("PUB orders.ap.created 2\r\no3\r\n")

		for i, want := range []string{"o1", "o2", "o3"} {
			m := subStar.readMsg(2 * time.Second)
			if m.payload != want {
				t.Fatalf("subStar[%d] = %q, want %q", i, m.payload, want)
			}
		}
		if m1 := subTail.readMsg(2 * time.Second); m1.payload != "o1" {
			t.Fatalf("subTail[0] = %q, want o1", m1.payload)
		}
		if m2 := subTail.readMsg(2 * time.Second); m2.payload != "o2" {
			t.Fatalf("subTail[1] = %q, want o2", m2.payload)
		}
		subTail.expectSilence(120 * time.Millisecond)
		pub.expectSilence(120 * time.Millisecond)

		// Queue group single-delivery + non-queue broadcast
		for i := 0; i < 4; i++ {
			payload := fmt.Sprintf("job-%d", i)
			pub.send(fmt.Sprintf("PUB jobs.run %d\r\n%s\r\n", len(payload), payload))
		}
		for i := 0; i < 2; i++ {
			_ = q1.readMsg(2 * time.Second)
			_ = q2.readMsg(2 * time.Second)
		}
		q1.expectSilence(100 * time.Millisecond)
		q2.expectSilence(100 * time.Millisecond)
		for i := 0; i < 4; i++ {
			_ = nonQueue.readMsg(2 * time.Second)
		}
	})

	t.Run("protocol/headers_request_reply_and_no_responders", func(t *testing.T) {
		hdrSub := dialNATS(t, addr)
		defer hdrSub.close()
		hdrSub.connect(map[string]any{"verbose": false, "headers": true, "name": "rpc-responder"})
		hdrSub.send("SUB rpc.echo 1\r\n")
		hdrSub.ping()

		plainSub := dialNATS(t, addr)
		defer plainSub.close()
		plainSub.connect(map[string]any{"verbose": false, "headers": false, "name": "plain-sniffer"})
		plainSub.send("SUB rpc.echo 1\r\n")
		plainSub.ping()

		req := dialNATS(t, addr)
		defer req.close()
		req.connect(map[string]any{
			"verbose":       false,
			"headers":       true,
			"no_responders": true,
			"echo":          false,
			"name":          "rpc-caller",
		})
		req.send("SUB _INBOX.smoke.* 1\r\n")
		req.ping()

		// HPUB request with headers + reply-to
		hdr := "NATS/1.0\r\nX-Req-Id: req-42\r\n\r\n"
		body := "ping-rpc"
		req.send(fmt.Sprintf("HPUB rpc.echo _INBOX.smoke.1 %d %d\r\n%s%s\r\n", len(hdr), len(hdr)+len(body), hdr, body))

		gotHdr := hdrSub.readMsg(2 * time.Second)
		if !gotHdr.isHMsg || gotHdr.replyTo != "_INBOX.smoke.1" || gotHdr.rawHeaders != hdr || gotHdr.payload != body {
			t.Fatalf("HMSG mismatch on responder: %+v", gotHdr)
		}
		gotPlain := plainSub.readMsg(2 * time.Second)
		if gotPlain.isHMsg || gotPlain.payload != body {
			t.Fatalf("expected downgraded MSG on plain subscriber, got %+v", gotPlain)
		}

		// Responder replies to reply-to
		repHdr := "NATS/1.0\r\nX-Resp: ok\r\n\r\n"
		repBody := "pong-rpc"
		hdrSub.send(fmt.Sprintf("HPUB %s %d %d\r\n%s%s\r\n", gotHdr.replyTo, len(repHdr), len(repHdr)+len(repBody), repHdr, repBody))

		reply := req.readMsg(2 * time.Second)
		if !reply.isHMsg || reply.subject != "_INBOX.smoke.1" || reply.rawHeaders != repHdr || reply.payload != repBody {
			t.Fatalf("unexpected RPC reply: %+v", reply)
		}

		// No Responders -> instant 503 HMSG
		req.send("PUB rpc.unheard _INBOX.smoke.2 2\r\nhi\r\n")
		nr := req.readMsg(2 * time.Second)
		if !nr.isHMsg || nr.subject != "_INBOX.smoke.2" || nr.sid != "1" || nr.rawHeaders != "NATS/1.0 503\r\n\r\n" || nr.payload != "" {
			t.Fatalf("expected instant 503 No Responders HMSG, got %+v", nr)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "nats", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["published"].(float64)) < 5 {
			t.Fatalf("seed_demo unexpected: %+v", seed)
		}

		pub := env.inspect(t, "nats", "publish", map[string]any{
			"subject": "smoke.insp.event",
			"headers": map[string]any{"X-Origin": "smoke"},
			"payload": `{"ok":true}`,
		})
		if pub["status"] != "published" {
			t.Fatalf("inspector publish unexpected: %+v", pub)
		}

		msgs := env.inspect(t, "nats", "messages", map[string]any{
			"subject": "smoke.insp.*",
			"q":       "smoke",
			"limit":   20,
		})
		if len(msgs["messages"].([]any)) != 1 {
			t.Fatalf("inspector messages unexpected: %+v", msgs)
		}

		// Live responder for Inspector request action
		responder := dialNATS(t, addr)
		defer responder.close()
		responder.connect(map[string]any{"verbose": false, "headers": true, "name": "insp-responder"})
		responder.send("SUB svc.quote workers 1\r\n")
		responder.ping()

		done := make(chan struct{})
		go func() {
			defer close(done)
			m := responder.readMsg(3 * time.Second)
			repHdr := "NATS/1.0\r\nX-Responder: live\r\n\r\n"
			repBody := `{"price":42}`
			responder.send(fmt.Sprintf("HPUB %s %d %d\r\n%s%s\r\n", m.replyTo, len(repHdr), len(repHdr)+len(repBody), repHdr, repBody))
		}()

		reqRes := env.inspect(t, "nats", "request", map[string]any{
			"subject":    "svc.quote",
			"payload":    `{"sku":"PRO"}`,
			"timeout_ms": 2000,
		})
		<-done
		if reqRes["status"] != "ok" || reqRes["payload"] != `{"price":42}` {
			t.Fatalf("inspector request unexpected: %+v", reqRes)
		}

		// Inspector request to subject with no responders -> instant no_responders
		nrRes := env.inspect(t, "nats", "request", map[string]any{
			"subject":    "svc.missing",
			"payload":    "hi",
			"timeout_ms": 2000,
		})
		if nrRes["status"] != "no_responders" {
			t.Fatalf("expected no_responders, got %+v", nrRes)
		}

		subs := env.inspect(t, "nats", "subscriptions", nil)
		if int(subs["total"].(float64)) < 1 {
			t.Fatalf("inspector subscriptions unexpected: %+v", subs)
		}

		clients := env.inspect(t, "nats", "clients", nil)
		if int(clients["connected"].(float64)) < 1 {
			t.Fatalf("inspector clients unexpected: %+v", clients)
		}
		clientList := clients["clients"].([]any)
		firstID := clientList[0].(map[string]any)["id"]
		kick := env.inspect(t, "nats", "kick_client", map[string]any{"client_id": firstID})
		if kick["kicked"] != true {
			t.Fatalf("kick_client unexpected: %+v", kick)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		_ = env.inspect(t, "nats", "publish", map[string]any{
			"subject": "persist.survive.test",
			"headers": map[string]any{"X-Keep": "yes"},
			"payload": `{"restart":"ok"}`,
		})

		addr = env.restartService(t, "nats")

		msgs := env.inspect(t, "nats", "messages", map[string]any{
			"subject": "persist.>",
			"limit":   10,
		})
		list := msgs["messages"].([]any)
		if len(list) != 1 {
			t.Fatalf("expected 1 persisted message after restart, got %+v", msgs)
		}
		first := list[0].(map[string]any)
		if first["subject"] != "persist.survive.test" || first["payload"] != `{"restart":"ok"}` {
			t.Fatalf("persisted message content mismatch: %+v", first)
		}
	})

	t.Run("jetstream/streams_consumers_kv_persistence", func(t *testing.T) {
		js := dialNATS(t, addr)
		defer js.close()
		js.connect(map[string]any{"verbose": false, "headers": true, "no_responders": true, "echo": false, "name": "smoke-js"})
		js.send("SUB _INBOX.js.* 1\r\n")
		js.ping()

		reqSeq := 0
		jsReq := func(subject, rawHdr, body string) natsWireMsg {
			t.Helper()
			reqSeq++
			inbox := fmt.Sprintf("_INBOX.js.%d", reqSeq)
			if rawHdr != "" {
				js.send(fmt.Sprintf("HPUB %s %s %d %d\r\n%s%s\r\n", subject, inbox, len(rawHdr), len(rawHdr)+len(body), rawHdr, body))
			} else {
				js.send(fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", subject, inbox, len(body), body))
			}
			return js.readMsg(3 * time.Second)
		}

		// 1. $JS.API.INFO
		infoMsg := jsReq("$JS.API.INFO", "", "")
		var acct map[string]any
		if err := json.Unmarshal([]byte(infoMsg.payload), &acct); err != nil || acct["error"] != nil {
			t.Fatalf("$JS.API.INFO failed: %q %v", infoMsg.payload, err)
		}

		// 2. Create stream + durable pull consumer + publish + dedup + fetch + ack
		createStream := `{"name":"SMOKE_ORDERS","subjects":["smoke.ord.>"],"storage":"file","allow_direct":true,"allow_rollup_hdrs":true}`
		sResp := jsReq("$JS.API.STREAM.CREATE.SMOKE_ORDERS", "", createStream)
		if !strings.Contains(sResp.payload, `"did_create":true`) {
			t.Fatalf("stream create unexpected: %s", sResp.payload)
		}

		ack1 := jsReq("smoke.ord.1", "NATS/1.0\r\nNats-Msg-Id: smk-1\r\n\r\n", `{"id":1}`)
		if !strings.Contains(ack1.payload, `"seq":1`) {
			t.Fatalf("pub ack1 unexpected: %s", ack1.payload)
		}
		ackDup := jsReq("smoke.ord.1", "NATS/1.0\r\nNats-Msg-Id: smk-1\r\n\r\n", `{"id":1}`)
		if !strings.Contains(ackDup.payload, `"duplicate":true`) {
			t.Fatalf("expected duplicate ack, got %s", ackDup.payload)
		}
		ack2 := jsReq("smoke.ord.2", "", `{"id":2}`)
		if !strings.Contains(ack2.payload, `"seq":2`) {
			t.Fatalf("pub ack2 unexpected: %s", ack2.payload)
		}

		cCreate := `{"stream_name":"SMOKE_ORDERS","config":{"durable_name":"D1","ack_policy":"explicit"}}`
		cResp := jsReq("$JS.API.CONSUMER.DURABLE.CREATE.SMOKE_ORDERS.D1", "", cCreate)
		if !strings.Contains(cResp.payload, `"name":"D1"`) {
			t.Fatalf("consumer create unexpected: %s", cResp.payload)
		}

		// Fetch 1 message and sync-ack it, leaving seq 2 pending across restart
		pullMsg := jsReq("$JS.API.CONSUMER.MSG.NEXT.SMOKE_ORDERS.D1", "", "1")
		if pullMsg.subject != "smoke.ord.1" || pullMsg.payload != `{"id":1}` || !strings.HasPrefix(pullMsg.replyTo, "$JS.ACK.SMOKE_ORDERS.D1.") {
			t.Fatalf("pull msg unexpected: %+v", pullMsg)
		}
		_ = jsReq(pullMsg.replyTo, "", "+ACK")

		// 3. KV bucket create + CAS Create + Direct Get + Inspector
		kvCreate := `{"name":"KV_smoke","subjects":["$KV.smoke.>"],"max_msgs_per_subject":3,"discard":"new","allow_direct":true,"allow_rollup_hdrs":true,"deny_delete":true}`
		kvResp := jsReq("$JS.API.STREAM.CREATE.KV_smoke", "", kvCreate)
		if !strings.Contains(kvResp.payload, `"KV_smoke"`) {
			t.Fatalf("kv bucket create unexpected: %s", kvResp.payload)
		}
		kvPut := jsReq("$KV.smoke.app.mode", "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n", "prod")
		if !strings.Contains(kvPut.payload, `"seq":1`) {
			t.Fatalf("kv create CAS unexpected: %s", kvPut.payload)
		}
		kvConflict := jsReq("$KV.smoke.app.mode", "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n", "dev")
		if !strings.Contains(kvConflict.payload, `"err_code":10071`) {
			t.Fatalf("expected 10071 CAS conflict, got %s", kvConflict.payload)
		}
		dg := jsReq("$JS.API.DIRECT.GET.LAST.KV_smoke.$KV.smoke.app.mode", "", "")
		if !dg.isHMsg || dg.payload != "prod" || !strings.Contains(dg.rawHeaders, "Nats-Sequence: 1") {
			t.Fatalf("direct get unexpected: %+v", dg)
		}

		// Check Inspector JetStream endpoints
		jsBuckets := env.inspect(t, "nats", "js_kv_buckets", nil)
		if int(jsBuckets["total"].(float64)) != 1 {
			t.Fatalf("inspector js_kv_buckets unexpected: %+v", jsBuckets)
		}
		js.close()

		// 4. Restart NATS service and verify streams, KV, and durable consumer ack-floor survive!
		addr = env.restartService(t, "nats")
		js2 := dialNATS(t, addr)
		defer js2.close()
		js2.connect(map[string]any{"verbose": false, "headers": true, "no_responders": true, "echo": false, "name": "smoke-js-after"})
		js2.send("SUB _INBOX.js2.* 1\r\n")
		js2.ping()

		js2.send("PUB $JS.API.DIRECT.GET.LAST.KV_smoke.$KV.smoke.app.mode _INBOX.js2.1 0\r\n\r\n")
		dgAfter := js2.readMsg(3 * time.Second)
		if !dgAfter.isHMsg || dgAfter.payload != "prod" {
			t.Fatalf("KV entry did not survive restart: %+v", dgAfter)
		}

		js2.send("PUB $JS.API.CONSUMER.MSG.NEXT.SMOKE_ORDERS.D1 _INBOX.js2.2 1\r\n1\r\n")
		m2After := js2.readMsg(3 * time.Second)
		if m2After.subject != "smoke.ord.2" || m2After.payload != `{"id":2}` {
			t.Fatalf("durable consumer did not resume at seq 2 after restart: %+v", m2After)
		}
	})
}
