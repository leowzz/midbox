package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type jsTestClient struct {
	*testClient
	inboxPrefix string
	inboxSeq    atomic.Uint64
}

func dialJSTestClient(t *testing.T, addr string) *jsTestClient {
	t.Helper()
	c := dialTestClient(t, addr)
	prefix := fmt.Sprintf("_INBOX.c%d", c.info.ClientID)
	c.writeRaw("CONNECT {\"verbose\":false,\"headers\":true,\"no_responders\":true,\"echo\":false,\"name\":\"js-test\"}\r\n")
	c.writeRaw(fmt.Sprintf("SUB %s.* 1\r\n", prefix))
	c.writeRaw("PING\r\n")
	if got := c.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}
	return &jsTestClient{testClient: c, inboxPrefix: prefix}
}

func (c *jsTestClient) nextInbox() string {
	return fmt.Sprintf("%s.%d", c.inboxPrefix, c.inboxSeq.Add(1))
}

func (c *jsTestClient) request(subject string, headers map[string]string, payload []byte) wireMsg {
	c.t.Helper()
	inbox := c.nextInbox()
	if len(headers) > 0 {
		rawHdr := BuildHeaderBlock(headers, "")
		c.writeRaw(fmt.Sprintf("HPUB %s %s %d %d\r\n%s%s\r\n",
			subject, inbox, len(rawHdr), len(rawHdr)+len(payload), rawHdr, payload))
	} else {
		c.writeRaw(fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", subject, inbox, len(payload), payload))
	}
	return c.readMsg(3 * time.Second)
}

func (c *jsTestClient) requestJSON(subject string, reqBody any, respOut any) {
	c.t.Helper()
	var raw []byte
	if reqBody != nil {
		var err error
		raw, err = json.Marshal(reqBody)
		if err != nil {
			c.t.Fatalf("marshal req: %v", err)
		}
	}
	m := c.request(subject, nil, raw)
	if respOut != nil {
		if err := json.Unmarshal(m.payload, respOut); err != nil {
			c.t.Fatalf("unmarshal %s resp %q: %v", subject, string(m.payload), err)
		}
	}
}

func (c *jsTestClient) pubJS(subject string, headers map[string]string, payload string) PubAck {
	c.t.Helper()
	m := c.request(subject, headers, []byte(payload))
	var ack PubAck
	if err := json.Unmarshal(m.payload, &ack); err != nil {
		c.t.Fatalf("unmarshal PubAck %q: %v", string(m.payload), err)
	}
	return ack
}

func TestJetStreamInfoAndAccountInfo(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())

	c := dialJSTestClient(t, svc.Addr())
	defer c.close()
	if !c.info.JetStream {
		t.Fatalf("expected INFO.jetstream=true, got %+v", c.info)
	}

	var acct JSApiAccountInfoResponse
	c.requestJSON("$JS.API.INFO", nil, &acct)
	if acct.Error != nil || acct.Type != jsTypeAccountInfo || acct.Streams != 0 || acct.Consumers != 0 || acct.API.Level < 1 {
		t.Fatalf("unexpected account info: %+v", acct)
	}

	// Verify jetstream can be disabled via option
	svcOff := startTestService(t, map[string]any{"jetstream": false, "persist_history": false}, t.TempDir())
	cOff := dialTestClient(t, svcOff.Addr())
	defer cOff.close()
	if cOff.info.JetStream {
		t.Fatalf("expected INFO.jetstream=false when disabled")
	}
}

func TestJetStreamStreamCRUDLimitsDedupAndCAS(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
	c := dialJSTestClient(t, svc.Addr())
	defer c.close()

	// Core NATS subscriber to verify normal fan-out is preserved alongside JetStream capture.
	coreSub := dialTestClient(t, svc.Addr())
	defer coreSub.close()
	coreSub.writeRaw("CONNECT {\"verbose\":false,\"headers\":true}\r\nSUB orders.> 1\r\nPING\r\n")
	if got := coreSub.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	// 1. Create stream
	var created StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.ORDERS", StreamConfig{
		Name:              "ORDERS",
		Description:       "Order events",
		Subjects:          []string{"orders.>"},
		Storage:           "file",
		Retention:         "limits",
		MaxMsgs:           5,
		MaxMsgsPerSubject: 3,
		MaxMsgSize:        64,
		AllowDirect:       true,
		AllowRollup:       true,
		Duplicates:        time.Minute,
	}, &created)
	if created.Error != nil || !created.DidCreate || created.Config.Name != "ORDERS" {
		t.Fatalf("create ORDERS failed: %+v", created)
	}

	// Idempotent create with same config -> DidCreate=false, no error
	var idem StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.ORDERS", created.Config, &idem)
	if idem.Error != nil || idem.DidCreate {
		t.Fatalf("expected idempotent create, got %+v", idem)
	}

	// Overlapping subjects rejected with 10065
	var overlap StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.ORDERS_DUP", StreamConfig{
		Name:     "ORDERS_DUP",
		Subjects: []string{"orders.us.*"},
	}, &overlap)
	if overlap.Error == nil || overlap.Error.ErrCode != jsErrCodeSubjectOverlap {
		t.Fatalf("expected subject overlap 10065, got %+v", overlap)
	}

	// 2. Publish with dedup & verify Core NATS fan-out
	ack1 := c.pubJS("orders.us.new", map[string]string{hdrMsgID: "m-1", "X-App": "shop"}, "order-1")
	if ack1.Error != nil || ack1.Stream != "ORDERS" || ack1.Seq != 1 || ack1.Duplicate {
		t.Fatalf("unexpected ack1: %+v", ack1)
	}
	coreMsg := coreSub.readMsg(2 * time.Second)
	if coreMsg.subject != "orders.us.new" || string(coreMsg.payload) != "order-1" {
		t.Fatalf("core fan-out mismatch: %+v", coreMsg)
	}

	// Duplicate Nats-Msg-Id returns duplicate: true with original seq
	ackDup := c.pubJS("orders.us.new", map[string]string{hdrMsgID: "m-1"}, "order-1")
	if ackDup.Error != nil || !ackDup.Duplicate || ackDup.Seq != 1 {
		t.Fatalf("expected duplicate ack seq=1, got %+v", ackDup)
	}

	// 3. Expected headers checks
	badStream := c.pubJS("orders.us.new", map[string]string{hdrExpectedStream: "WRONG"}, "x")
	if badStream.Error == nil || badStream.Error.ErrCode != jsErrCodeStreamNotMatch {
		t.Fatalf("expected 10060 stream mismatch, got %+v", badStream)
	}
	badMsgID := c.pubJS("orders.us.new", map[string]string{hdrExpectedLastMsgID: "wrong-id"}, "x")
	if badMsgID.Error == nil || badMsgID.Error.ErrCode != jsErrCodeWrongLastMsgID {
		t.Fatalf("expected 10070 wrong last msg id, got %+v", badMsgID)
	}
	badSeq := c.pubJS("orders.us.new", map[string]string{hdrExpectedLastSeq: "99"}, "x")
	if badSeq.Error == nil || badSeq.Error.ErrCode != jsErrCodeWrongLastSeq {
		t.Fatalf("expected 10071 wrong last seq, got %+v", badSeq)
	}
	badSubjSeq := c.pubJS("orders.us.new", map[string]string{hdrExpectedSubjSeq: "0"}, "x")
	if badSubjSeq.Error == nil || badSubjSeq.Error.ErrCode != jsErrCodeWrongLastSeq {
		t.Fatalf("expected 10071 wrong last subject seq, got %+v", badSubjSeq)
	}
	tooBig := c.pubJS("orders.us.new", nil, strings.Repeat("A", 65))
	if tooBig.Error == nil || tooBig.Error.ErrCode != jsErrCodeMaxMsgSize {
		t.Fatalf("expected 10054 max_msg_size, got %+v", tooBig)
	}

	// 4. Per-subject limit (3) & stream limit (5)
	ack2 := c.pubJS("orders.us.new", map[string]string{hdrExpectedSubjSeq: "1"}, "order-2")
	ack3 := c.pubJS("orders.us.new", nil, "order-3")
	ack4 := c.pubJS("orders.us.new", nil, "order-4") // evicts seq 1 (max_msgs_per_subject=3)
	if ack2.Seq != 2 || ack3.Seq != 3 || ack4.Seq != 4 {
		t.Fatalf("unexpected seqs: %d %d %d", ack2.Seq, ack3.Seq, ack4.Seq)
	}
	_ = c.pubJS("orders.eu.new", nil, "eu-1") // seq 5
	_ = c.pubJS("orders.eu.new", nil, "eu-2") // seq 6
	_ = c.pubJS("orders.ap.new", nil, "ap-1") // seq 7 -> stream has 6, evicts oldest seq 2 -> 5 remain

	// 5. STREAM.INFO with subjects_filter & deleted_details
	var delResp StreamMsgDeleteResponse
	c.requestJSON("$JS.API.STREAM.MSG.DELETE.ORDERS", StreamMsgDeleteRequest{Seq: 4}, &delResp)
	if delResp.Error != nil || !delResp.Success {
		t.Fatalf("msg delete failed: %+v", delResp)
	}

	var info StreamInfo
	c.requestJSON("$JS.API.STREAM.INFO.ORDERS", StreamInfoRequest{
		SubjectsFilter: ">",
		DeletedDetails: true,
	}, &info)
	if info.State.Msgs != 4 || info.State.FirstSeq != 3 || info.State.LastSeq != 7 {
		t.Fatalf("unexpected stream state: %+v", info.State)
	}
	if len(info.State.Deleted) != 1 || info.State.Deleted[0] != 4 {
		t.Fatalf("expected deleted=[4], got %+v", info.State.Deleted)
	}
	if info.State.Subjects["orders.eu.new"] != 2 || info.State.Subjects["orders.ap.new"] != 1 {
		t.Fatalf("unexpected subjects map: %+v", info.State.Subjects)
	}

	// 6. STREAM.MSG.GET (seq, last_by_subj, next_by_subj)
	var msgResp StreamMsgGetResponse
	c.requestJSON("$JS.API.STREAM.MSG.GET.ORDERS", StreamMsgGetRequest{LastBySubj: "orders.eu.new"}, &msgResp)
	if msgResp.Error != nil || msgResp.Message == nil || msgResp.Message.Seq != 6 || string(msgResp.Message.Data) != "eu-2" {
		t.Fatalf("unexpected last_by_subj: %+v", msgResp)
	}
	msgResp = StreamMsgGetResponse{}
	c.requestJSON("$JS.API.STREAM.MSG.GET.ORDERS", StreamMsgGetRequest{NextBySubj: "orders.eu.*", Seq: 5}, &msgResp)
	if msgResp.Message == nil || msgResp.Message.Seq != 5 {
		t.Fatalf("unexpected next_by_subj: %+v", msgResp)
	}

	// 7. DIRECT.GET (JSON body + DIRECT.GET.<stream>.<subject> + DIRECT.GET.LAST.<stream>.<subject>)
	dg1 := c.request("$JS.API.DIRECT.GET.ORDERS.orders.eu.new", nil, nil)
	if !dg1.isHMsg || string(dg1.payload) != "eu-2" {
		t.Fatalf("direct get <stream>.<subject> failed: %+v", dg1)
	}
	_, dgHdrs, _ := ParseHeaderBlock(dg1.rawHeaders)
	if dgHdrs[hdrStream] != "ORDERS" || dgHdrs[hdrSequence] != "6" || dgHdrs[hdrSubject] != "orders.eu.new" || dgHdrs[hdrTimeStamp] == "" {
		t.Fatalf("missing direct get headers: %+v", dgHdrs)
	}

	dgLast := c.request("$JS.API.DIRECT.GET.LAST.ORDERS.orders.ap.new", nil, nil)
	if !dgLast.isHMsg || string(dgLast.payload) != "ap-1" {
		t.Fatalf("direct get LAST failed: %+v", dgLast)
	}

	dgMissing := c.request("$JS.API.DIRECT.GET.ORDERS.orders.none", nil, nil)
	st, _, _ := ParseHeaderBlock(dgMissing.rawHeaders)
	if !strings.HasPrefix(st, "404") {
		t.Fatalf("expected 404 on missing direct get, got status=%q", st)
	}

	// 8. Rollup sub
	ackRoll := c.pubJS("orders.eu.new", map[string]string{hdrRollup: "sub"}, "eu-rollup")
	if ackRoll.Error != nil || ackRoll.Seq != 8 {
		t.Fatalf("rollup failed: %+v", ackRoll)
	}
	c.requestJSON("$JS.API.STREAM.INFO.ORDERS", StreamInfoRequest{SubjectsFilter: "orders.eu.new"}, &info)
	if info.State.Subjects["orders.eu.new"] != 1 {
		t.Fatalf("expected 1 message for orders.eu.new after rollup, got %+v", info.State.Subjects)
	}

	// 9. STREAM.NAMES & LIST with subject filter
	var namesResp StreamNamesResponse
	c.requestJSON("$JS.API.STREAM.NAMES", StreamListRequest{Subject: "orders.ap.new"}, &namesResp)
	if namesResp.Total != 1 || len(namesResp.Streams) != 1 || namesResp.Streams[0] != "ORDERS" {
		t.Fatalf("unexpected STREAM.NAMES: %+v", namesResp)
	}
	var listResp StreamListResponse
	c.requestJSON("$JS.API.STREAM.LIST", StreamListRequest{}, &listResp)
	if listResp.Total != 1 || len(listResp.Streams) != 1 {
		t.Fatalf("unexpected STREAM.LIST: %+v", listResp)
	}

	// 10. STREAM.PURGE with keep + full purge + STREAM.UPDATE + STREAM.DELETE
	var purgeResp StreamPurgeResponse
	c.requestJSON("$JS.API.STREAM.PURGE.ORDERS", StreamPurgeRequest{Keep: 1}, &purgeResp)
	if purgeResp.Error != nil || !purgeResp.Success || purgeResp.Purged == 0 {
		t.Fatalf("unexpected purge keep: %+v", purgeResp)
	}
	updatedCfg := created.Config
	updatedCfg.MaxMsgs = 100
	var updated StreamInfo
	c.requestJSON("$JS.API.STREAM.UPDATE.ORDERS", updatedCfg, &updated)
	if updated.Error != nil || updated.Config.MaxMsgs != 100 {
		t.Fatalf("stream update failed: %+v", updated)
	}

	var delStream StreamDeleteResponse
	c.requestJSON("$JS.API.STREAM.DELETE.ORDERS", nil, &delStream)
	if delStream.Error != nil || !delStream.Success {
		t.Fatalf("stream delete failed: %+v", delStream)
	}
}

func TestJetStreamPullConsumersAcksAndWorkQueue(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
	c := dialJSTestClient(t, svc.Addr())
	defer c.close()

	// Create workqueue stream
	var sInfo StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.JOBS", StreamConfig{
		Name:      "JOBS",
		Subjects:  []string{"jobs.>"},
		Retention: "workqueue",
	}, &sInfo)
	if sInfo.Error != nil {
		t.Fatalf("create JOBS: %+v", sInfo)
	}

	for i := 1; i <= 3; i++ {
		ack := c.pubJS("jobs.run", nil, fmt.Sprintf("job-%d", i))
		if ack.Error != nil {
			t.Fatalf("pub job %d: %+v", i, ack)
		}
	}

	// Create durable pull consumer with max_ack_pending=2 and short ack_wait
	var cInfo ConsumerInfo
	c.requestJSON("$JS.API.CONSUMER.CREATE.JOBS.WORKER.jobs.>", CreateConsumerRequest{
		Stream: "JOBS",
		Config: ConsumerConfig{
			Durable:       "WORKER",
			AckPolicy:     "explicit",
			AckWait:       180 * time.Millisecond,
			MaxAckPending: 2,
		},
	}, &cInfo)
	if cInfo.Error != nil || cInfo.Name != "WORKER" || cInfo.NumPending != 3 {
		t.Fatalf("create consumer failed: %+v", cInfo)
	}

	// Pull batch=3 -> capped to 2 by max_ack_pending=2
	pullInbox := c.nextInbox()
	pullBody := `{"batch":3,"no_wait":true}`
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.JOBS.WORKER %s %d\r\n%s\r\n", pullInbox, len(pullBody), pullBody))
	m1 := c.readMsg(2 * time.Second)
	m2 := c.readMsg(2 * time.Second)
	mStatus := c.readMsg(2 * time.Second)
	if m1.subject != "jobs.run" || string(m1.payload) != "job-1" || !strings.HasPrefix(m1.replyTo, "$JS.ACK.JOBS.WORKER.1.1.1.") {
		t.Fatalf("unexpected m1: %+v", m1)
	}
	if m2.subject != "jobs.run" || string(m2.payload) != "job-2" {
		t.Fatalf("unexpected m2: %+v", m2)
	}
	st, _, _ := ParseHeaderBlock(mStatus.rawHeaders)
	if !strings.HasPrefix(st, "404") {
		t.Fatalf("expected 404 No Messages for 3rd slot blocked by max_ack_pending, got %q", st)
	}

	// Sync Ack m1 -> frees pending slot AND deletes seq 1 from workqueue stream!
	syncReply := c.request(m1.replyTo, nil, []byte("+ACK"))
	if len(syncReply.payload) != 0 {
		t.Fatalf("expected empty AckSync reply, got %+v", syncReply)
	}

	// -NAK m2 -> redelivered immediately on next pull with delivered count = 2
	c.writeRaw(fmt.Sprintf("PUB %s 4\r\n-NAK\r\n", m2.replyTo))
	c.writeRaw("PING\r\n")
	if got := c.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	pullInbox2 := c.nextInbox()
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.JOBS.WORKER %s 1\r\n2\r\n", pullInbox2))
	m2Redeliv := c.readMsg(2 * time.Second)
	m3 := c.readMsg(2 * time.Second)
	if string(m2Redeliv.payload) != "job-2" || !strings.HasPrefix(m2Redeliv.replyTo, "$JS.ACK.JOBS.WORKER.2.2.") {
		t.Fatalf("expected redelivered job-2 (count=2), got %+v", m2Redeliv)
	}
	if string(m3.payload) != "job-3" {
		t.Fatalf("expected job-3, got %+v", m3)
	}

	// +TERM m2 and +ACK m3 -> workqueue stream must now have 0 messages!
	c.request(m2Redeliv.replyTo, nil, []byte("+TERM"))
	c.request(m3.replyTo, nil, []byte("+ACK"))

	c.requestJSON("$JS.API.STREAM.INFO.JOBS", nil, &sInfo)
	if sInfo.State.Msgs != 0 {
		t.Fatalf("expected workqueue stream empty after ack/term, got %+v", sInfo.State)
	}

	// Waiting pull timeout -> 408 Request Timeout
	pullTimeout := c.nextInbox()
	reqJSON := fmt.Sprintf(`{"batch":1,"expires":%d}`, int64(120*time.Millisecond))
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.JOBS.WORKER %s %d\r\n%s\r\n", pullTimeout, len(reqJSON), reqJSON))
	toMsg := c.readMsg(2 * time.Second)
	toStatus, _, _ := ParseHeaderBlock(toMsg.rawHeaders)
	if !strings.HasPrefix(toStatus, "408") {
		t.Fatalf("expected 408 Request Timeout, got %q", toStatus)
	}

	// Waiting pull woken up immediately by new publish
	pullWake := c.nextInbox()
	reqJSON2 := fmt.Sprintf(`{"batch":1,"expires":%d}`, int64(2*time.Second))
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.JOBS.WORKER %s %d\r\n%s\r\n", pullWake, len(reqJSON2), reqJSON2))
	c.writeRaw("PING\r\n")
	_ = c.readLine(2 * time.Second)

	pub := dialJSTestClient(t, svc.Addr())
	defer pub.close()
	_ = pub.pubJS("jobs.run", nil, "job-4")
	woken := c.readMsg(2 * time.Second)
	if woken.subject != "jobs.run" || string(woken.payload) != "job-4" {
		t.Fatalf("expected woken job-4, got %+v", woken)
	}
	c.request(woken.replyTo, nil, []byte("+ACK"))
}

func TestJetStreamPushConsumersAndDeliverPolicies(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
	c := dialJSTestClient(t, svc.Addr())
	defer c.close()

	var sInfo StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.EVENTS", StreamConfig{
		Name:     "EVENTS",
		Subjects: []string{"ev.>"},
	}, &sInfo)

	_ = c.pubJS("ev.a", map[string]string{"X-Tag": "v1"}, "a1")
	_ = c.pubJS("ev.b", map[string]string{"X-Tag": "v1"}, "b1")
	_ = c.pubJS("ev.a", map[string]string{"X-Tag": "v2"}, "a2")

	// Push consumer with deliver_policy=last_per_subject and headers_only=true
	pushSub := dialTestClient(t, svc.Addr())
	defer pushSub.close()
	pushSub.writeRaw("CONNECT {\"verbose\":false,\"headers\":true}\r\nSUB _INBOX.push.1 5\r\nPING\r\n")
	if got := pushSub.readLine(2 * time.Second); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}

	var cInfo ConsumerInfo
	c.requestJSON("$JS.API.CONSUMER.CREATE.EVENTS", CreateConsumerRequest{
		Stream: "EVENTS",
		Config: ConsumerConfig{
			DeliverPolicy:  "last_per_subject",
			AckPolicy:      "none",
			DeliverSubject: "_INBOX.push.1",
			HeadersOnly:    true,
		},
	}, &cInfo)
	if cInfo.Error != nil || !cInfo.PushBound {
		t.Fatalf("create push consumer failed: %+v", cInfo)
	}

	// Should receive seq 2 (ev.b) and seq 3 (ev.a), headers only, wire subject == original subject!
	pm1 := pushSub.readMsg(2 * time.Second)
	pm2 := pushSub.readMsg(2 * time.Second)
	if pm1.subject != "ev.b" || pm1.sid != "5" || len(pm1.payload) != 0 {
		t.Fatalf("unexpected pm1: %+v", pm1)
	}
	_, h1, _ := ParseHeaderBlock(pm1.rawHeaders)
	if h1[hdrMsgSize] != "2" || h1["X-Tag"] != "v1" {
		t.Fatalf("unexpected pm1 headers: %+v", h1)
	}
	if pm2.subject != "ev.a" || pm2.sid != "5" || len(pm2.payload) != 0 || !strings.HasSuffix(pm2.replyTo, ".0") {
		t.Fatalf("unexpected pm2 (should end with pending=0): %+v", pm2)
	}

	// Subsequent live publish also pushed immediately
	_ = c.pubJS("ev.c", nil, "c1")
	pm3 := pushSub.readMsg(2 * time.Second)
	if pm3.subject != "ev.c" || pm3.sid != "5" {
		t.Fatalf("unexpected live push pm3: %+v", pm3)
	}

	// by_start_sequence consumer
	var cSeq ConsumerInfo
	c.requestJSON("$JS.API.CONSUMER.CREATE.EVENTS.FROM3", CreateConsumerRequest{
		Stream: "EVENTS",
		Config: ConsumerConfig{
			DeliverPolicy: "by_start_sequence",
			OptStartSeq:   3,
			AckPolicy:     "explicit",
		},
	}, &cSeq)
	if cSeq.NumPending != 2 {
		t.Fatalf("expected 2 pending from seq 3 (seqs 3 and 4), got %+v", cSeq)
	}
}

func TestJetStreamKVFullLifecycleAndInspect(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
	c := dialJSTestClient(t, svc.Addr())
	defer c.close()

	// 1. Create KV bucket exactly as nats.go CreateKeyValue does
	var sInfo StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.KV_cfg", StreamConfig{
		Name:              "KV_cfg",
		Subjects:          []string{"$KV.cfg.>"},
		MaxMsgsPerSubject: 3,
		Discard:           "new", // KV sets DiscardNew at stream level while rolling per-subject history!
		AllowRollup:       true,
		DenyDelete:        true,
		AllowDirect:       true,
	}, &sInfo)
	if sInfo.Error != nil {
		t.Fatalf("create KV_cfg: %+v", sInfo)
	}

	// 2. Create CAS (expected subj seq 0 -> succeeds, duplicate fails 10071)
	r1 := c.pubJS("$KV.cfg.theme", map[string]string{hdrExpectedSubjSeq: "0"}, "dark")
	if r1.Error != nil || r1.Seq != 1 {
		t.Fatalf("kv create failed: %+v", r1)
	}
	rDup := c.pubJS("$KV.cfg.theme", map[string]string{hdrExpectedSubjSeq: "0"}, "light")
	if rDup.Error == nil || rDup.Error.ErrCode != jsErrCodeWrongLastSeq {
		t.Fatalf("expected ErrKeyExists (10071), got %+v", rDup)
	}

	// 3. Update CAS + rolling history (4 writes with history=3 keeps last 3)
	r2 := c.pubJS("$KV.cfg.theme", map[string]string{hdrExpectedSubjSeq: "1"}, "light")
	if r2.Error != nil || r2.Seq != 2 {
		t.Fatalf("kv update failed: %+v", r2)
	}
	_ = c.pubJS("$KV.cfg.theme", nil, "solarized") // seq 3
	_ = c.pubJS("$KV.cfg.theme", nil, "nord")      // seq 4 (evicts seq 1)
	_ = c.pubJS("$KV.cfg.lang", nil, "zh-CN")      // seq 5

	// 4. Get via Direct Get
	getMsg := c.request("$JS.API.DIRECT.GET.LAST.KV_cfg.$KV.cfg.theme", nil, nil)
	if !getMsg.isHMsg || string(getMsg.payload) != "nord" {
		t.Fatalf("kv get mismatch: %+v", getMsg)
	}
	_, getHdrs, _ := ParseHeaderBlock(getMsg.rawHeaders)
	if getHdrs[hdrSequence] != "4" {
		t.Fatalf("expected rev 4, got %+v", getHdrs)
	}

	// 5. Delete (keeps history) & Purge (rollup sub clears history)
	_ = c.pubJS("$KV.cfg.lang", map[string]string{hdrKVOperation: "DEL"}, "")                     // seq 6
	_ = c.pubJS("$KV.cfg.temp", nil, "v1")                                                        // seq 7
	_ = c.pubJS("$KV.cfg.temp", nil, "v2")                                                        // seq 8
	_ = c.pubJS("$KV.cfg.temp", map[string]string{hdrKVOperation: "PURGE", hdrRollup: "sub"}, "") // seq 9

	// 6. History on theme -> 3 revisions (2, 3, 4)
	histSub := dialTestClient(t, svc.Addr())
	defer histSub.close()
	histSub.writeRaw("CONNECT {\"verbose\":false,\"headers\":true}\r\nSUB _INBOX.hist.1 1\r\nPING\r\n")
	_ = histSub.readLine(2 * time.Second)
	var histCons ConsumerInfo
	c.requestJSON("$JS.API.CONSUMER.CREATE.KV_cfg", CreateConsumerRequest{
		Stream: "KV_cfg",
		Config: ConsumerConfig{
			DeliverPolicy:  "all",
			AckPolicy:      "none",
			FilterSubject:  "$KV.cfg.theme",
			DeliverSubject: "_INBOX.hist.1",
		},
	}, &histCons)
	var vals []string
	for i := 0; i < 3; i++ {
		m := histSub.readMsg(2 * time.Second)
		vals = append(vals, string(m.payload))
	}
	if strings.Join(vals, ",") != "light,solarized,nord" {
		t.Fatalf("unexpected theme history: %v", vals)
	}

	// 7. Inspector verification (overview, js_kv_buckets, js_kv_entries)
	ov, err := svc.Inspect(context.Background(), "overview", nil)
	if err != nil {
		t.Fatalf("overview: %v", err)
	}
	ovMap := ov.(map[string]any)
	if ovMap["jetstream"] != true || ovMap["js_kv_buckets"] != 1 {
		t.Fatalf("unexpected overview JS fields: %+v", ovMap)
	}

	bucketsRes, err := svc.Inspect(context.Background(), "js_kv_buckets", nil)
	if err != nil {
		t.Fatalf("js_kv_buckets: %v", err)
	}
	buckets := bucketsRes.(map[string]any)["buckets"].([]JSKVBucketSummary)
	if len(buckets) != 1 || buckets[0].Bucket != "cfg" || buckets[0].Keys != 1 {
		t.Fatalf("unexpected kv buckets (only theme is live, lang=DEL, temp=PURGE): %+v", buckets)
	}

	entriesRes, err := svc.Inspect(context.Background(), "js_kv_entries", map[string]any{"bucket": "cfg"})
	if err != nil {
		t.Fatalf("js_kv_entries: %v", err)
	}
	entries := entriesRes.(map[string]any)["entries"].([]JSKVEntryView)
	if len(entries) != 1 || entries[0].Key != "theme" || entries[0].Value != "nord" || entries[0].Revision != 4 {
		t.Fatalf("unexpected live kv entries: %+v", entries)
	}
}

func TestJetStreamPersistenceAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	svc1 := startTestService(t, map[string]any{"persist_history": true}, dir)
	c1 := dialJSTestClient(t, svc1.Addr())

	// Create file stream, KV bucket, and memory stream
	var sInfo StreamInfo
	c1.requestJSON("$JS.API.STREAM.CREATE.EVENTS", StreamConfig{
		Name:        "EVENTS",
		Subjects:    []string{"ev.>"},
		Storage:     "file",
		AllowDirect: true,
	}, &sInfo)
	c1.requestJSON("$JS.API.STREAM.CREATE.MEM_ONLY", StreamConfig{
		Name:     "MEM_ONLY",
		Subjects: []string{"mem.>"},
		Storage:  "memory",
	}, &sInfo)
	c1.requestJSON("$JS.API.STREAM.CREATE.KV_prefs", StreamConfig{
		Name:        "KV_prefs",
		Subjects:    []string{"$KV.prefs.>"},
		Storage:     "file",
		AllowDirect: true,
		AllowRollup: true,
	}, &sInfo)

	_ = c1.pubJS("ev.1", map[string]string{hdrMsgID: "id-1"}, "m1")
	_ = c1.pubJS("ev.2", nil, "m2")
	_ = c1.pubJS("ev.3", nil, "m3")
	_ = c1.pubJS("mem.1", nil, "ephemeral")
	_ = c1.pubJS("$KV.prefs.tz", nil, "UTC+8")

	// Durable pull consumer: fetch 3, ack first 2, leave 3rd unacked
	var cInfo ConsumerInfo
	c1.requestJSON("$JS.API.CONSUMER.DURABLE.CREATE.EVENTS.DUR1", CreateConsumerRequest{
		Stream: "EVENTS",
		Config: ConsumerConfig{Durable: "DUR1", AckPolicy: "explicit"},
	}, &cInfo)
	c1.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.EVENTS.DUR1 %s 1\r\n3\r\n", c1.nextInbox()))
	m1 := c1.readMsg(2 * time.Second)
	m2 := c1.readMsg(2 * time.Second)
	_ = c1.readMsg(2 * time.Second) // m3 left unacked!
	c1.request(m1.replyTo, nil, []byte("+ACK"))
	c1.request(m2.replyTo, nil, []byte("+ACK"))
	c1.close()

	// Stop svc1 and verify disk files exist
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "jetstream", "meta.json")); err != nil {
		t.Fatalf("expected jetstream/meta.json: %v", err)
	}

	// Start brand new svc2 on same DataDir
	svc2 := startTestService(t, map[string]any{"persist_history": true}, dir)
	c2 := dialJSTestClient(t, svc2.Addr())
	defer c2.close()

	// Memory stream must be gone; EVENTS and KV_prefs must survive
	var names StreamNamesResponse
	c2.requestJSON("$JS.API.STREAM.NAMES", nil, &names)
	if names.Total != 2 || strings.Join(names.Streams, ",") != "EVENTS,KV_prefs" {
		t.Fatalf("unexpected persisted streams: %+v", names)
	}

	// Dedup still remembers id-1
	dup := c2.pubJS("ev.1", map[string]string{hdrMsgID: "id-1"}, "m1")
	if !dup.Duplicate || dup.Seq != 1 {
		t.Fatalf("expected persisted dedup seq=1, got %+v", dup)
	}

	// KV value survived
	kvGet := c2.request("$JS.API.DIRECT.GET.LAST.KV_prefs.$KV.prefs.tz", nil, nil)
	if string(kvGet.payload) != "UTC+8" {
		t.Fatalf("expected UTC+8 after restart, got %+v", kvGet)
	}

	// Durable consumer ack floor survived (2), and unacked seq 3 is redelivered!
	c2.requestJSON("$JS.API.CONSUMER.INFO.EVENTS.DUR1", nil, &cInfo)
	if cInfo.AckFloor.Stream != 2 {
		t.Fatalf("expected persisted ack_floor.stream=2, got %+v", cInfo.AckFloor)
	}
	c2.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.EVENTS.DUR1 %s 1\r\n1\r\n", c2.nextInbox()))
	m3After := c2.readMsg(2 * time.Second)
	if m3After.subject != "ev.3" || string(m3After.payload) != "m3" {
		t.Fatalf("expected unacked m3 after restart, got %+v", m3After)
	}
	// Verify ack floor parses seq=3 from replyTo
	tokens := strings.Split(m3After.replyTo, ".")
	if len(tokens) != 9 || tokens[5] != strconv.Itoa(3) {
		t.Fatalf("unexpected ack subject after restart: %q", m3After.replyTo)
	}
}

func TestJetStreamAdvancedAckRedeliveryInterestDiscardAndPolicies(t *testing.T) {
	svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
	c := dialJSTestClient(t, svc.Addr())
	defer c.close()

	// 1. DiscardNew + MaxAge + MaxBytes
	var sInfo StreamInfo
	c.requestJSON("$JS.API.STREAM.CREATE.STRICT", StreamConfig{
		Name:     "STRICT",
		Subjects: []string{"strict.>"},
		MaxMsgs:  2,
		Discard:  "new",
		MaxAge:   120 * time.Millisecond,
	}, &sInfo)
	_ = c.pubJS("strict.1", nil, "a")
	_ = c.pubJS("strict.2", nil, "b")
	rej := c.pubJS("strict.3", nil, "c")
	if rej.Error == nil || rej.Error.ErrCode != jsErrCodeDiscardNew {
		t.Fatalf("expected 10077 DiscardNew, got %+v", rej)
	}
	// Wait for max_age expiration -> publish succeeds again
	time.Sleep(160 * time.Millisecond)
	okAfterAge := c.pubJS("strict.4", nil, "d")
	if okAfterAge.Error != nil || okAfterAge.Seq != 3 {
		t.Fatalf("expected publish after max_age expiry, got %+v", okAfterAge)
	}

	// 2. Interest retention + ack_policy=all + ack_wait redelivery + +WPI + +NXT + delayed -NAK
	c.requestJSON("$JS.API.STREAM.CREATE.INT", StreamConfig{
		Name:      "INT",
		Subjects:  []string{"int.>"},
		Retention: "interest",
	}, &sInfo)
	// No consumer yet -> message dropped immediately under interest retention
	_ = c.pubJS("int.x", nil, "dropped")
	c.requestJSON("$JS.API.STREAM.INFO.INT", nil, &sInfo)
	if sInfo.State.Msgs != 0 {
		t.Fatalf("expected 0 msgs with no consumers on interest stream, got %+v", sInfo.State)
	}

	// Create pull consumer with filter_subjects and short ack_wait
	var cInfo ConsumerInfo
	c.requestJSON("$JS.API.CONSUMER.CREATE.INT.C_ALL", CreateConsumerRequest{
		Stream: "INT",
		Config: ConsumerConfig{
			Durable:        "C_ALL",
			AckPolicy:      "all",
			AckWait:        140 * time.Millisecond,
			FilterSubjects: []string{"int.a", "int.b"},
		},
	}, &cInfo)

	_ = c.pubJS("int.a", nil, "m1")      // seq 2
	_ = c.pubJS("int.c", nil, "ignored") // seq 3 (unmatched -> dropped)
	_ = c.pubJS("int.b", nil, "m2")      // seq 4
	_ = c.pubJS("int.a", nil, "m3")      // seq 5

	// Fetch m1, send +WPI once, then let ack_wait expire -> redelivered!
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.INT.C_ALL %s 1\r\n1\r\n", c.nextInbox()))
	m1 := c.readMsg(2 * time.Second)
	if string(m1.payload) != "m1" {
		t.Fatalf("expected m1, got %+v", m1)
	}
	c.writeRaw(fmt.Sprintf("PUB %s 4\r\n+WPI\r\n", m1.replyTo))
	time.Sleep(180 * time.Millisecond)

	// Pull again -> should get redelivered m1 (delivered count 2)
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.INT.C_ALL %s 1\r\n1\r\n", c.nextInbox()))
	m1Again := c.readMsg(2 * time.Second)
	if string(m1Again.payload) != "m1" || !strings.HasPrefix(m1Again.replyTo, "$JS.ACK.INT.C_ALL.2.") {
		t.Fatalf("expected ack_wait redelivery of m1, got %+v", m1Again)
	}

	// +NXT on m1Again -> acks m1 AND pulls m2 in one roundtrip!
	m2 := c.request(m1Again.replyTo, nil, []byte("+NXT 1"))
	if string(m2.payload) != "m2" {
		t.Fatalf("expected +NXT to deliver m2, got %+v", m2)
	}
	// Delayed -NAK on m2 (80ms)
	nakBody := fmt.Sprintf(`-NAK {"delay":%d}`, int64(80*time.Millisecond))
	c.writeRaw(fmt.Sprintf("PUB %s %d\r\n%s\r\n", m2.replyTo, len(nakBody), nakBody))
	c.writeRaw("PING\r\n")
	_ = c.readLine(2 * time.Second)

	// Fetch m3 (while m2 is delayed)
	c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.INT.C_ALL %s 1\r\n1\r\n", c.nextInbox()))
	m3 := c.readMsg(2 * time.Second)
	if string(m3.payload) != "m3" {
		t.Fatalf("expected m3 while m2 is NAK-delayed, got %+v", m3)
	}
	// Ack m3 with ack_policy=all -> acks BOTH m2 and m3 and cleans up interest stream!
	c.request(m3.replyTo, nil, []byte("+ACK"))
	c.requestJSON("$JS.API.STREAM.INFO.INT", nil, &sInfo)
	if sInfo.State.Msgs != 0 {
		t.Fatalf("expected interest stream empty after ack_policy=all, got %+v", sInfo.State)
	}

	// CONSUMER.NAMES, CONSUMER.LIST, CONSUMER.DELETE
	var cNames ConsumerNamesResponse
	c.requestJSON("$JS.API.CONSUMER.NAMES.INT", nil, &cNames)
	if cNames.Total != 1 || len(cNames.Consumers) != 1 || cNames.Consumers[0] != "C_ALL" {
		t.Fatalf("unexpected CONSUMER.NAMES: %+v", cNames)
	}
	var cList ConsumerListResponse
	c.requestJSON("$JS.API.CONSUMER.LIST.INT", nil, &cList)
	if cList.Total != 1 || len(cList.Consumers) != 1 {
		t.Fatalf("unexpected CONSUMER.LIST: %+v", cList)
	}
	var cDel ConsumerDeleteResponse
	c.requestJSON("$JS.API.CONSUMER.DELETE.INT.C_ALL", nil, &cDel)
	if cDel.Error != nil || !cDel.Success {
		t.Fatalf("CONSUMER.DELETE failed: %+v", cDel)
	}
}

func TestJetStreamReviewRegressionFixes(t *testing.T) {
	t.Run("push_deliver_group_isolation_and_push_bound", func(t *testing.T) {
		svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
		c := dialJSTestClient(t, svc.Addr())
		defer c.close()

		var sInfo StreamInfo
		c.requestJSON("$JS.API.STREAM.CREATE.QPUSH", StreamConfig{
			Name:     "QPUSH",
			Subjects: []string{"qp.>"},
		}, &sInfo)
		_ = c.pubJS("qp.1", nil, "m1")
		_ = c.pubJS("qp.2", nil, "m2")

		// Non-queue subscriber and wrong queue group subscriber on push.target
		nonQ := dialTestClient(t, svc.Addr())
		defer nonQ.close()
		nonQ.writeRaw("CONNECT {\"verbose\":false}\r\nSUB push.target 1\r\nPING\r\n")
		_ = nonQ.readLine(2 * time.Second)

		wrongQ := dialTestClient(t, svc.Addr())
		defer wrongQ.close()
		wrongQ.writeRaw("CONNECT {\"verbose\":false}\r\nSUB push.target other 1\r\nPING\r\n")
		_ = wrongQ.readLine(2 * time.Second)

		// Create push consumer scoped to deliver_group="workers" -> PushBound MUST be false!
		var cInfo ConsumerInfo
		c.requestJSON("$JS.API.CONSUMER.CREATE.QPUSH.QC", CreateConsumerRequest{
			Stream: "QPUSH",
			Config: ConsumerConfig{
				Durable:        "QC",
				DeliverSubject: "push.target",
				DeliverGroup:   "workers",
				AckPolicy:      "none",
			},
		}, &cInfo)
		if cInfo.Error != nil || cInfo.PushBound || cInfo.NumPending != 2 {
			t.Fatalf("expected PushBound=false and 2 pending when no 'workers' subscriber exists, got %+v", cInfo)
		}
		nonQ.expectNoData(80 * time.Millisecond)
		wrongQ.expectNoData(80 * time.Millisecond)

		// Attach worker w1 in queue group "workers" -> triggers immediate delivery ONLY to workers
		w1 := dialTestClient(t, svc.Addr())
		defer w1.close()
		w1.writeRaw("CONNECT {\"verbose\":false}\r\nSUB push.target workers 1\r\n")

		m1 := w1.readMsg(2 * time.Second)
		m2 := w1.readMsg(2 * time.Second)
		if m1.subject != "qp.1" || m2.subject != "qp.2" {
			t.Fatalf("unexpected worker deliveries: %+v %+v", m1, m2)
		}
		nonQ.expectNoData(80 * time.Millisecond)
		wrongQ.expectNoData(80 * time.Millisecond)

		// Attach second worker w2 and verify queue-group round-robin delivery (1 msg each, 0 to nonQ/wrongQ)
		w2 := dialTestClient(t, svc.Addr())
		defer w2.close()
		w2.writeRaw("CONNECT {\"verbose\":false}\r\nSUB push.target workers 1\r\nPING\r\n")
		if got := w2.readLine(2 * time.Second); got != "PONG" {
			t.Fatalf("expected PONG on w2, got %q", got)
		}
		_ = c.pubJS("qp.3", nil, "m3")
		_ = c.pubJS("qp.4", nil, "m4")
		w1Next := w1.readMsg(2 * time.Second)
		w2Next := w2.readMsg(2 * time.Second)
		if (string(w1Next.payload) == string(w2Next.payload)) || (string(w1Next.payload) != "m3" && string(w1Next.payload) != "m4") {
			t.Fatalf("expected distinct m3/m4 across workers, got w1=%q w2=%q", w1Next.payload, w2Next.payload)
		}
		nonQ.expectNoData(80 * time.Millisecond)
		wrongQ.expectNoData(80 * time.Millisecond)

		c.requestJSON("$JS.API.CONSUMER.INFO.QPUSH.QC", nil, &cInfo)
		if !cInfo.PushBound {
			t.Fatalf("expected PushBound=true once 'workers' subscriber attached")
		}
	})

	t.Run("deleted_stream_jsonl_removed_on_immediate_stop", func(t *testing.T) {
		dir := t.TempDir()
		svc1 := startTestService(t, map[string]any{"persist_history": false}, dir)
		c1 := dialJSTestClient(t, svc1.Addr())

		var sInfo StreamInfo
		c1.requestJSON("$JS.API.STREAM.CREATE.TEMP_LOG", StreamConfig{
			Name:     "TEMP_LOG",
			Subjects: []string{"tmplog.>"},
			Storage:  "file",
		}, &sInfo)
		_ = c1.pubJS("tmplog.1", nil, "hello")
		c1.close()
		if err := svc1.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}

		// Verify stream .jsonl file exists after flush
		streamsDir := filepath.Join(dir, "jetstream", "streams")
		entries, err := os.ReadDir(streamsDir)
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected 1 stream file in %s, got %v (err=%v)", streamsDir, entries, err)
		}

		// Restart, delete stream, and Stop immediately before 100ms debounce timer fires
		svc2 := startTestService(t, map[string]any{"persist_history": false}, dir)
		c2 := dialJSTestClient(t, svc2.Addr())
		var del StreamDeleteResponse
		c2.requestJSON("$JS.API.STREAM.DELETE.TEMP_LOG", nil, &del)
		if del.Error != nil || !del.Success {
			t.Fatalf("delete stream failed: %+v", del)
		}
		c2.close()
		if err := svc2.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}

		entriesAfter, err := os.ReadDir(streamsDir)
		if err != nil || len(entriesAfter) != 0 {
			t.Fatalf("expected deleted stream .jsonl file removed on Flush(true), still have: %v (err=%v)", entriesAfter, err)
		}
	})

	t.Run("interest_out_of_order_ack_and_stale_ack_guard", func(t *testing.T) {
		svc := startTestService(t, map[string]any{"persist_history": false}, t.TempDir())
		c := dialJSTestClient(t, svc.Addr())
		defer c.close()

		var sInfo StreamInfo
		c.requestJSON("$JS.API.STREAM.CREATE.INT_OOO", StreamConfig{
			Name:      "INT_OOO",
			Subjects:  []string{"ooo.>"},
			Retention: "interest",
		}, &sInfo)

		var cInfo ConsumerInfo
		c.requestJSON("$JS.API.CONSUMER.CREATE.INT_OOO.C1", CreateConsumerRequest{
			Stream: "INT_OOO",
			Config: ConsumerConfig{Durable: "C1", AckPolicy: "explicit"},
		}, &cInfo)

		_ = c.pubJS("ooo.1", nil, "one")
		_ = c.pubJS("ooo.2", nil, "two")
		_ = c.pubJS("ooo.3", nil, "three")

		// Pull first 2 messages (leave seq 3 undelivered)
		c.writeRaw(fmt.Sprintf("PUB $JS.API.CONSUMER.MSG.NEXT.INT_OOO.C1 %s 1\r\n2\r\n", c.nextInbox()))
		m1 := c.readMsg(2 * time.Second)
		m2 := c.readMsg(2 * time.Second)

		// Bogus/stale ack for undelivered seq 99 must NOT advance ackFloor (still replies AckSync)
		bogusReply := c.request("$JS.ACK.INT_OOO.C1.1.99.99.1000.0", nil, []byte("+ACK"))
		if len(bogusReply.payload) != 0 {
			t.Fatalf("expected empty AckSync reply for stale ack, got %+v", bogusReply)
		}
		c.requestJSON("$JS.API.CONSUMER.INFO.INT_OOO.C1", nil, &cInfo)
		if cInfo.AckFloor.Stream != 0 {
			t.Fatalf("bogus ack must not advance ackFloor, got %+v", cInfo.AckFloor)
		}

		// Out-of-order ack: ack seq 2 first, then seq 1 -> BOTH seq 1 and seq 2 must be deleted!
		c.request(m2.replyTo, nil, []byte("+ACK"))
		c.requestJSON("$JS.API.STREAM.INFO.INT_OOO", nil, &sInfo)
		if sInfo.State.Msgs != 3 {
			t.Fatalf("expected 3 msgs while seq 1 still unacked, got %+v", sInfo.State)
		}

		c.request(m1.replyTo, nil, []byte("+ACK"))
		c.requestJSON("$JS.API.CONSUMER.INFO.INT_OOO.C1", nil, &cInfo)
		if cInfo.AckFloor.Stream != 2 {
			t.Fatalf("expected ackFloor.Stream=2 after out-of-order acks, got %+v", cInfo.AckFloor)
		}
		c.requestJSON("$JS.API.STREAM.INFO.INT_OOO", nil, &sInfo)
		if sInfo.State.Msgs != 1 || sInfo.State.FirstSeq != 3 {
			t.Fatalf("expected only seq 3 remaining after out-of-order acks on interest stream, got %+v", sInfo.State)
		}
	})
}
