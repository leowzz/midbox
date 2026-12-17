package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// ---- Test Client Helper ----

type testClient struct {
	t     testing.TB
	conn  net.Conn
	br    *bufio.Reader
	proto byte
}

func dialMQTT(t testing.TB, addr string, proto byte) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &testClient{
		t:     t,
		conn:  conn,
		br:    bufio.NewReader(conn),
		proto: proto,
	}
}

func (c *testClient) close() {
	_ = c.conn.Close()
}

func (c *testClient) send(pkt Packet) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := WritePacket(c.conn, pkt, c.proto); err != nil {
		c.t.Fatalf("write %T: %v", pkt, err)
	}
}

func (c *testClient) read(timeout time.Duration) (Packet, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return ReadPacket(c.br, c.proto)
}

func (c *testClient) mustRead(timeout time.Duration) Packet {
	c.t.Helper()
	pkt, err := c.read(timeout)
	if err != nil {
		c.t.Fatalf("read packet: %v", err)
	}
	return pkt
}

func (c *testClient) connect(pkt *ConnectPacket) *ConnAckPacket {
	c.t.Helper()
	if pkt.ProtocolName == "" {
		pkt.ProtocolName = "MQTT"
	}
	if pkt.ProtocolVersion == 0 {
		pkt.ProtocolVersion = c.proto
	}
	c.send(pkt)
	resp := c.mustRead(3 * time.Second)
	ack, ok := resp.(*ConnAckPacket)
	if !ok {
		c.t.Fatalf("expected CONNACK, got %T", resp)
	}
	return ack
}

func (c *testClient) subscribe(pid uint16, subs ...SubOption) *SubAckPacket {
	c.t.Helper()
	c.send(&SubscribePacket{PacketID: pid, Subscriptions: subs})
	resp := c.mustRead(3 * time.Second)
	ack, ok := resp.(*SubAckPacket)
	if !ok {
		c.t.Fatalf("expected SUBACK, got %T", resp)
	}
	return ack
}

func startTestBroker(t testing.TB, dataDir string, opts map[string]any) (*Service, string) {
	t.Helper()
	if dataDir == "" {
		dataDir = t.TempDir()
	}
	svc := New().(*Service)
	if opts == nil {
		opts = map[string]any{"sys_interval_sec": 0}
	} else if _, ok := opts["sys_interval_sec"]; !ok {
		opts["sys_interval_sec"] = 0
	}
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	})
	if err != nil {
		t.Fatalf("start mqtt service: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc, svc.Addr()
}

// ---- 1. Packet Codec Tests ----

func TestPacketCodecV311AndV5(t *testing.T) {
	exp := uint32(120)
	sessExp := uint32(3600)
	alias := uint16(7)
	subID := uint32(42)

	v5Pub := &PublishPacket{
		Dup:      false,
		QoS:      2,
		Retain:   true,
		Topic:    "sensors/room1/temp",
		PacketID: 19,
		Payload:  []byte(`{"c":23.5}`),
		Props: &Properties{
			MessageExpiryInterval:  &exp,
			TopicAlias:             &alias,
			ResponseTopic:          "reply/room1",
			CorrelationData:        []byte("corr-99"),
			ContentType:            "application/json",
			SubscriptionIdentifier: &subID,
			UserProperties: []UserProperty{
				{Key: "env", Value: "prod"},
				{Key: "region", Value: "cn-hz"},
			},
		},
	}

	raw, err := EncodePacket(v5Pub, Proto5)
	if err != nil {
		t.Fatalf("encode v5 publish: %v", err)
	}
	got, err := ReadPacket(bufio.NewReader(bytes.NewReader(raw)), Proto5)
	if err != nil {
		t.Fatalf("decode v5 publish: %v", err)
	}
	gp, ok := got.(*PublishPacket)
	if !ok {
		t.Fatalf("expected PublishPacket, got %T", got)
	}
	if gp.Topic != v5Pub.Topic || gp.QoS != 2 || !gp.Retain || gp.PacketID != 19 || string(gp.Payload) != `{"c":23.5}` {
		t.Fatalf("publish mismatch: %+v", gp)
	}
	if gp.Props == nil || gp.Props.ContentType != "application/json" || gp.Props.ResponseTopic != "reply/room1" {
		t.Fatalf("props mismatch: %+v", gp.Props)
	}
	if string(gp.Props.CorrelationData) != "corr-99" || *gp.Props.MessageExpiryInterval != 120 || *gp.Props.TopicAlias != 7 || *gp.Props.SubscriptionIdentifier != 42 {
		t.Fatalf("props fields mismatch: %+v", gp.Props)
	}
	if len(gp.Props.UserProperties) != 2 || gp.Props.UserProperties[1].Value != "cn-hz" {
		t.Fatalf("user properties mismatch: %+v", gp.Props.UserProperties)
	}

	// CONNECT v5 with SessionExpiryInterval and LWT
	v5Conn := &ConnectPacket{
		ProtocolName:    "MQTT",
		ProtocolVersion: Proto5,
		CleanStart:      false,
		KeepAlive:       60,
		ClientID:        "dev-1",
		Username:        "alice",
		Password:        "secret",
		WillFlag:        true,
		WillQoS:         1,
		WillRetain:      true,
		WillTopic:       "status/dev-1",
		WillPayload:     []byte("offline"),
		Props:           &Properties{SessionExpiryInterval: &sessExp},
		WillProps:       &Properties{ContentType: "text/plain"},
	}
	rawConn, err := EncodePacket(v5Conn, Proto5)
	if err != nil {
		t.Fatalf("encode connect: %v", err)
	}
	decConn, err := ReadPacket(bufio.NewReader(bytes.NewReader(rawConn)), Proto5)
	if err != nil {
		t.Fatalf("decode connect: %v", err)
	}
	gc := decConn.(*ConnectPacket)
	if gc.ClientID != "dev-1" || gc.Username != "alice" || gc.Password != "secret" || !gc.WillFlag || gc.WillTopic != "status/dev-1" || string(gc.WillPayload) != "offline" {
		t.Fatalf("connect mismatch: %+v", gc)
	}
	if gc.Props == nil || *gc.Props.SessionExpiryInterval != 3600 || gc.WillProps == nil || gc.WillProps.ContentType != "text/plain" {
		t.Fatalf("connect props mismatch: %+v %+v", gc.Props, gc.WillProps)
	}
}

// ---- 2. Topic Trie Router Unit Tests ----

func TestTopicRouterWildcardsAndDollarRule(t *testing.T) {
	r := NewTopicRouter()
	_ = r.Subscribe("c-all", SubOption{Filter: "#", QoS: 0})
	_ = r.Subscribe("c-plus", SubOption{Filter: "+/monitor/clients", QoS: 1})
	_ = r.Subscribe("c-parent", SubOption{Filter: "sport/tennis/player1/#", QoS: 1})
	_ = r.Subscribe("c-sys", SubOption{Filter: "$SYS/#", QoS: 0})
	_ = r.Subscribe("c-leading", SubOption{Filter: "/+", QoS: 0})

	has := func(subs []MatchedSub, id string) bool {
		for _, s := range subs {
			if s.ClientID == id {
				return true
			}
		}
		return false
	}

	// Normal topic matches '#' and parent '#'
	m := r.Match("sport/tennis/player1", nil)
	if !has(m, "c-all") || !has(m, "c-parent") {
		t.Fatalf("expected c-all and c-parent to match parent level, got %+v", m)
	}

	// '$' rule: '#' and '+/...' MUST NOT match $SYS topics
	mSys := r.Match("$SYS/monitor/clients", nil)
	if has(mSys, "c-all") || has(mSys, "c-plus") {
		t.Fatalf("$SYS topic must not match root # or +, got %+v", mSys)
	}
	if !has(mSys, "c-sys") {
		t.Fatalf("$SYS/# should match $SYS/monitor/clients, got %+v", mSys)
	}

	// Leading empty level
	mLead := r.Match("/finance", nil)
	if !has(mLead, "c-leading") || !has(mLead, "c-all") {
		t.Fatalf("/finance should match /+ and #, got %+v", mLead)
	}
	if has(r.Match("finance", nil), "c-leading") {
		t.Fatalf("finance should not match /+")
	}

	// Unsubscribe cleans up
	if !r.Unsubscribe("c-parent", "sport/tennis/player1/#") {
		t.Fatalf("expected unsubscribe true")
	}
	if has(r.Match("sport/tennis/player1/score", nil), "c-parent") {
		t.Fatalf("c-parent should no longer match after unsubscribe")
	}
}

func TestTopicRouterSharedSubscriptionsRoundRobin(t *testing.T) {
	r := NewTopicRouter()
	_ = r.Subscribe("w1", SubOption{Filter: "$share/workers/jobs/+", QoS: 1})
	_ = r.Subscribe("w2", SubOption{Filter: "$share/workers/jobs/+", QoS: 1})
	_ = r.Subscribe("w3", SubOption{Filter: "$share/workers/jobs/+", QoS: 1})
	_ = r.Subscribe("audit", SubOption{Filter: "jobs/#", QoS: 0})

	counts := map[string]int{}
	for i := 0; i < 9; i++ {
		matched := r.Match("jobs/encode", nil)
		if len(matched) != 2 {
			t.Fatalf("expected 1 worker + 1 audit = 2 matches, got %+v", matched)
		}
		for _, m := range matched {
			counts[m.ClientID]++
		}
	}
	if counts["w1"] != 3 || counts["w2"] != 3 || counts["w3"] != 3 || counts["audit"] != 9 {
		t.Fatalf("unexpected round-robin distribution: %+v", counts)
	}
}

// ---- 3. Real TCP Wire Protocol Integration Tests ----

func TestTCPV311AndV5PubSubWithPropertiesAndTopicAlias(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	sub3 := dialMQTT(t, addr, Proto311)
	defer sub3.close()
	ack3 := sub3.connect(&ConnectPacket{ClientID: "sub-v3", CleanStart: true, KeepAlive: 30})
	if ack3.ReasonCode != V3ConnAccepted {
		t.Fatalf("v3 connack failed: %d", ack3.ReasonCode)
	}
	sub3.subscribe(1, SubOption{Filter: "factory/+/temp", QoS: 1})

	sub5 := dialMQTT(t, addr, Proto5)
	defer sub5.close()
	ack5 := sub5.connect(&ConnectPacket{ClientID: "sub-v5", CleanStart: true, KeepAlive: 30})
	if ack5.ReasonCode != ReasonSuccess {
		t.Fatalf("v5 connack failed: %d", ack5.ReasonCode)
	}
	sub5.subscribe(1, SubOption{Filter: "factory/#", QoS: 1})

	pub5 := dialMQTT(t, addr, Proto5)
	defer pub5.close()
	pub5.connect(&ConnectPacket{ClientID: "pub-v5", CleanStart: true, KeepAlive: 30})

	// First publish registers TopicAlias = 3
	alias := uint16(3)
	pub5.send(&PublishPacket{
		Topic:    "factory/line-a/temp",
		Payload:  []byte(`{"c":70}`),
		QoS:      1,
		PacketID: 10,
		Props: &Properties{
			TopicAlias:      &alias,
			ContentType:     "application/json",
			ResponseTopic:   "resp/temp",
			CorrelationData: []byte("id-1"),
			UserProperties:  []UserProperty{{Key: "site", Value: "hz"}},
		},
	})
	pa := pub5.mustRead(2 * time.Second).(*AckPacket)
	if pa.Kind != PacketPubAck || pa.PacketID != 10 {
		t.Fatalf("expected PUBACK 10, got %+v", pa)
	}

	// Second publish uses TopicAlias = 3 with empty Topic name!
	pub5.send(&PublishPacket{
		Topic:   "",
		Payload: []byte(`{"c":71}`),
		QoS:     0,
		Props:   &Properties{TopicAlias: &alias},
	})

	// Verify v3 subscriber got both messages
	m1 := sub3.mustRead(2 * time.Second).(*PublishPacket)
	if m1.Topic != "factory/line-a/temp" || string(m1.Payload) != `{"c":70}` || m1.QoS != 1 {
		t.Fatalf("v3 msg1 mismatch: %+v", m1)
	}
	sub3.send(&AckPacket{Kind: PacketPubAck, PacketID: m1.PacketID})
	m2 := sub3.mustRead(2 * time.Second).(*PublishPacket)
	if m2.Topic != "factory/line-a/temp" || string(m2.Payload) != `{"c":71}` {
		t.Fatalf("v3 alias msg2 mismatch: %+v", m2)
	}

	// Verify v5 subscriber received MQTT 5.0 properties (and stripped TopicAlias)
	v5m1 := sub5.mustRead(2 * time.Second).(*PublishPacket)
	if v5m1.Props == nil || v5m1.Props.ContentType != "application/json" || v5m1.Props.ResponseTopic != "resp/temp" || string(v5m1.Props.CorrelationData) != "id-1" {
		t.Fatalf("v5 subscriber missing properties: %+v", v5m1.Props)
	}
	if v5m1.Props.TopicAlias != nil {
		t.Fatalf("TopicAlias must not be forwarded to subscribers")
	}
	sub5.send(&AckPacket{Kind: PacketPubAck, PacketID: v5m1.PacketID})
	_ = sub5.mustRead(2 * time.Second).(*PublishPacket)

	// PINGREQ -> PINGRESP
	pub5.send(&PingReqPacket{})
	if _, ok := pub5.mustRead(2 * time.Second).(*PingRespPacket); !ok {
		t.Fatalf("expected PINGRESP")
	}
	pub5.send(&DisconnectPacket{})
}

func TestQoS2FourStepHandshakeEndToEnd(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	sub := dialMQTT(t, addr, Proto5)
	defer sub.close()
	sub.connect(&ConnectPacket{ClientID: "qos2-sub", CleanStart: true})
	sub.subscribe(1, SubOption{Filter: "payments/#", QoS: 2})

	pub := dialMQTT(t, addr, Proto5)
	defer pub.close()
	pub.connect(&ConnectPacket{ClientID: "qos2-pub", CleanStart: true})

	// Publisher -> Broker: PUBLISH(QoS=2, pid=77)
	pub.send(&PublishPacket{Topic: "payments/settled", Payload: []byte("tx-100"), QoS: 2, PacketID: 77})
	// Broker -> Publisher: PUBREC(pid=77)
	pubRec := pub.mustRead(2 * time.Second).(*AckPacket)
	if pubRec.Kind != PacketPubRec || pubRec.PacketID != 77 {
		t.Fatalf("expected PUBREC 77, got %+v", pubRec)
	}
	// Duplicate PUBLISH(DUP=1, pid=77) before PUBREL must NOT duplicate delivery
	pub.send(&PublishPacket{Dup: true, Topic: "payments/settled", Payload: []byte("tx-100"), QoS: 2, PacketID: 77})
	pubRecDup := pub.mustRead(2 * time.Second).(*AckPacket)
	if pubRecDup.Kind != PacketPubRec || pubRecDup.PacketID != 77 {
		t.Fatalf("expected duplicate PUBREC 77, got %+v", pubRecDup)
	}
	// Publisher -> Broker: PUBREL(pid=77)
	pub.send(&AckPacket{Kind: PacketPubRel, PacketID: 77})
	// Broker -> Publisher: PUBCOMP(pid=77)
	pubComp := pub.mustRead(2 * time.Second).(*AckPacket)
	if pubComp.Kind != PacketPubComp || pubComp.PacketID != 77 {
		t.Fatalf("expected PUBCOMP 77, got %+v", pubComp)
	}

	// Subscriber receives PUBLISH(QoS=2) -> replies PUBREC -> receives PUBREL -> replies PUBCOMP
	deliv := sub.mustRead(2 * time.Second).(*PublishPacket)
	if deliv.QoS != 2 || string(deliv.Payload) != "tx-100" {
		t.Fatalf("expected QoS 2 delivery, got %+v", deliv)
	}
	sub.send(&AckPacket{Kind: PacketPubRec, PacketID: deliv.PacketID})
	subRel := sub.mustRead(2 * time.Second).(*AckPacket)
	if subRel.Kind != PacketPubRel || subRel.PacketID != deliv.PacketID {
		t.Fatalf("expected PUBREL %d, got %+v", deliv.PacketID, subRel)
	}
	sub.send(&AckPacket{Kind: PacketPubComp, PacketID: deliv.PacketID})

	// Ensure no duplicate delivery arrived
	if pkt, err := sub.read(120 * time.Millisecond); err == nil {
		t.Fatalf("unexpected duplicate packet on QoS 2 subscriber: %+v", pkt)
	}
}

func TestRetainedMessagesPersistenceAcrossRestart(t *testing.T) {
	dataDir := t.TempDir()
	svc1, addr1 := startTestBroker(t, dataDir, map[string]any{"persist_retained": true})

	pub := dialMQTT(t, addr1, Proto311)
	pub.connect(&ConnectPacket{ClientID: "ret-pub", CleanStart: true})
	pub.send(&PublishPacket{Topic: "device/a/state", Payload: []byte("ready"), QoS: 1, Retain: true, PacketID: 1})
	_ = pub.mustRead(2 * time.Second)
	pub.send(&PublishPacket{Topic: "device/b/state", Payload: []byte("temp"), QoS: 1, Retain: true, PacketID: 2})
	_ = pub.mustRead(2 * time.Second)
	// Empty payload deletes retained message for device/b/state
	pub.send(&PublishPacket{Topic: "device/b/state", Payload: nil, QoS: 1, Retain: true, PacketID: 3})
	_ = pub.mustRead(2 * time.Second)
	pub.send(&DisconnectPacket{})
	pub.close()

	// Stop first broker and restart a fresh broker on the same DataDir
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}
	_, addr2 := startTestBroker(t, dataDir, map[string]any{"persist_retained": true})

	sub := dialMQTT(t, addr2, Proto311)
	defer sub.close()
	sub.connect(&ConnectPacket{ClientID: "ret-sub", CleanStart: true})
	sub.subscribe(1, SubOption{Filter: "device/+/state", QoS: 1})

	msg := sub.mustRead(2 * time.Second).(*PublishPacket)
	if msg.Topic != "device/a/state" || string(msg.Payload) != "ready" || !msg.Retain {
		t.Fatalf("expected persisted retained message for device/a/state, got %+v", msg)
	}
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: msg.PacketID})

	// Deleted retained topic device/b/state must NOT arrive
	if pkt, err := sub.read(150 * time.Millisecond); err == nil {
		t.Fatalf("unexpected retained message after deletion: %+v", pkt)
	}
}

func TestPersistentSessionOfflineQueueAndReconnect(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	// Client connects with CleanSession=false, subscribes, then disconnects
	sub := dialMQTT(t, addr, Proto311)
	ack1 := sub.connect(&ConnectPacket{ClientID: "persist-1", CleanStart: false})
	if ack1.SessionPresent {
		t.Fatalf("first connect must have SessionPresent=false")
	}
	sub.subscribe(1, SubOption{Filter: "orders/+", QoS: 1})
	sub.send(&DisconnectPacket{})
	sub.close()

	time.Sleep(50 * time.Millisecond)

	// Publisher sends QoS 1 message while persist-1 is offline
	pub := dialMQTT(t, addr, Proto311)
	defer pub.close()
	pub.connect(&ConnectPacket{ClientID: "order-pub", CleanStart: true})
	pub.send(&PublishPacket{Topic: "orders/1001", Payload: []byte("paid"), QoS: 1, PacketID: 1})
	_ = pub.mustRead(2 * time.Second)

	// Client reconnects with CleanSession=false -> receives SessionPresent=true and queued message
	sub2 := dialMQTT(t, addr, Proto311)
	defer sub2.close()
	ack2 := sub2.connect(&ConnectPacket{ClientID: "persist-1", CleanStart: false})
	if !ack2.SessionPresent {
		t.Fatalf("reconnect must have SessionPresent=true")
	}
	queued := sub2.mustRead(2 * time.Second).(*PublishPacket)
	if queued.Topic != "orders/1001" || string(queued.Payload) != "paid" || queued.QoS != 1 {
		t.Fatalf("unexpected offline queued message: %+v", queued)
	}
	sub2.send(&AckPacket{Kind: PacketPubAck, PacketID: queued.PacketID})
}

func TestLastWillAndTestamentAndTakeover(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	watcher := dialMQTT(t, addr, Proto311)
	defer watcher.close()
	watcher.connect(&ConnectPacket{ClientID: "watcher", CleanStart: true})
	watcher.subscribe(1, SubOption{Filter: "status/#", QoS: 1})

	// 1. Abrupt close fires LWT
	abrupt := dialMQTT(t, addr, Proto311)
	abrupt.connect(&ConnectPacket{
		ClientID:    "sensor-abrupt",
		CleanStart:  true,
		WillFlag:    true,
		WillQoS:     1,
		WillRetain:  false,
		WillTopic:   "status/sensor-abrupt",
		WillPayload: []byte("dead"),
	})
	abrupt.close() // ungraceful close without DISCONNECT

	lwt := watcher.mustRead(2 * time.Second).(*PublishPacket)
	if lwt.Topic != "status/sensor-abrupt" || string(lwt.Payload) != "dead" {
		t.Fatalf("expected LWT message, got %+v", lwt)
	}
	watcher.send(&AckPacket{Kind: PacketPubAck, PacketID: lwt.PacketID})

	// 2. Graceful DISCONNECT suppresses LWT
	graceful := dialMQTT(t, addr, Proto311)
	graceful.connect(&ConnectPacket{
		ClientID:    "sensor-graceful",
		CleanStart:  true,
		WillFlag:    true,
		WillQoS:     1,
		WillTopic:   "status/sensor-graceful",
		WillPayload: []byte("dead"),
	})
	graceful.send(&DisconnectPacket{})
	graceful.close()
	if pkt, err := watcher.read(150 * time.Millisecond); err == nil {
		t.Fatalf("graceful disconnect must not trigger LWT, got %+v", pkt)
	}

	// 3. Client takeover on duplicate ClientID
	c1 := dialMQTT(t, addr, Proto5)
	defer c1.close()
	c1.connect(&ConnectPacket{ClientID: "dup-id", CleanStart: true})

	c2 := dialMQTT(t, addr, Proto5)
	defer c2.close()
	ack2 := c2.connect(&ConnectPacket{ClientID: "dup-id", CleanStart: true})
	if ack2.ReasonCode != ReasonSuccess {
		t.Fatalf("takeover connect failed: %d", ack2.ReasonCode)
	}
	// Old client c1 should get DISCONNECT(0x8E) or EOF
	pkt, err := c1.read(2 * time.Second)
	if err == nil {
		if d, ok := pkt.(*DisconnectPacket); !ok || d.ReasonCode != ReasonSessionTakenOver {
			t.Fatalf("expected DISCONNECT(SessionTakenOver) or EOF on taken-over client, got %+v", pkt)
		}
	}
}

func TestAuthenticationAndKeepAliveTimeout(t *testing.T) {
	_, addr := startTestBroker(t, "", map[string]any{
		"username": "iot",
		"password": "secret",
	})

	// Wrong credentials rejected on v3.1.1
	bad3 := dialMQTT(t, addr, Proto311)
	ackBad3 := bad3.connect(&ConnectPacket{ClientID: "bad3", CleanStart: true, Username: "iot", Password: "wrong"})
	bad3.close()
	if ackBad3.ReasonCode != V3ConnBadUsernameOrPassword {
		t.Fatalf("expected v3 bad auth (4), got %d", ackBad3.ReasonCode)
	}

	// Wrong credentials rejected on v5.0
	bad5 := dialMQTT(t, addr, Proto5)
	ackBad5 := bad5.connect(&ConnectPacket{ClientID: "bad5", CleanStart: true, Username: "wrong", Password: "secret"})
	bad5.close()
	if ackBad5.ReasonCode != ReasonBadUserNameOrPassword {
		t.Fatalf("expected v5 bad auth (0x86), got 0x%02x", ackBad5.ReasonCode)
	}

	// Valid credentials + KeepAlive=1s timeout test
	watcher := dialMQTT(t, addr, Proto311)
	defer watcher.close()
	watcher.connect(&ConnectPacket{ClientID: "ka-watch", CleanStart: true, Username: "iot", Password: "secret"})
	watcher.subscribe(1, SubOption{Filter: "ka/#", QoS: 0})

	idle := dialMQTT(t, addr, Proto311)
	defer idle.close()
	ack := idle.connect(&ConnectPacket{
		ClientID:    "ka-idle",
		CleanStart:  true,
		KeepAlive:   1,
		Username:    "iot",
		Password:    "secret",
		WillFlag:    true,
		WillTopic:   "ka/timeout",
		WillPayload: []byte("expired"),
	})
	if ack.ReasonCode != V3ConnAccepted {
		t.Fatalf("valid auth failed: %d", ack.ReasonCode)
	}
	// Do not send PINGREQ; broker should expire after 1.5s and publish LWT.
	lwt := watcher.mustRead(3 * time.Second).(*PublishPacket)
	if lwt.Topic != "ka/timeout" || string(lwt.Payload) != "expired" {
		t.Fatalf("expected keepalive LWT, got %+v", lwt)
	}
}

func TestWebSocketMQTTUpgradeSamePort(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer conn.Close()

	wsKey := "dGhlIHNhbXBsZSBub25jZQ=="
	req := "GET /mqtt HTTP/1.1\r\n" +
		"Host: " + addr + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + wsKey + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Protocol: mqtt\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatalf("write ws upgrade: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read ws response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("expected 101, got %d", resp.StatusCode)
	}
	h := sha1.Sum([]byte(wsKey + wsMagicGUID))
	expectedAccept := base64.StdEncoding.EncodeToString(h[:])
	if resp.Header.Get("Sec-WebSocket-Accept") != expectedAccept {
		t.Fatalf("bad Sec-WebSocket-Accept: got %q want %q", resp.Header.Get("Sec-WebSocket-Accept"), expectedAccept)
	}
	if resp.Header.Get("Sec-WebSocket-Protocol") != "mqtt" {
		t.Fatalf("expected subprotocol mqtt, got %q", resp.Header.Get("Sec-WebSocket-Protocol"))
	}

	writeMaskedWS := func(payload []byte) {
		t.Helper()
		mask := [4]byte{0x12, 0x34, 0x56, 0x78}
		var frame []byte
		frame = append(frame, 0x82) // FIN + binary
		if len(payload) < 126 {
			frame = append(frame, 0x80|byte(len(payload)))
		} else {
			frame = append(frame, 0x80|126, byte(len(payload)>>8), byte(len(payload)))
		}
		frame = append(frame, mask[:]...)
		masked := make([]byte, len(payload))
		for i, b := range payload {
			masked[i] = b ^ mask[i&3]
		}
		frame = append(frame, masked...)
		if _, err := conn.Write(frame); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}

	readServerWS := func() []byte {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var hdr [2]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			t.Fatalf("read ws hdr: %v", err)
		}
		plen := int(hdr[1] & 0x7F)
		if plen == 126 {
			var ext [2]byte
			_, _ = io.ReadFull(br, ext[:])
			plen = int(binary.BigEndian.Uint16(ext[:]))
		}
		out := make([]byte, plen)
		if _, err := io.ReadFull(br, out); err != nil {
			t.Fatalf("read ws payload: %v", err)
		}
		return out
	}

	// Send MQTT CONNECT over WebSocket
	connectRaw, _ := EncodePacket(&ConnectPacket{ClientID: "browser-ws-1", CleanStart: true, ProtocolVersion: Proto311}, Proto311)
	writeMaskedWS(connectRaw)
	ackBytes := readServerWS()
	pkt, err := ReadPacket(bufio.NewReader(bytes.NewReader(ackBytes)), Proto311)
	if err != nil {
		t.Fatalf("decode ws connack: %v", err)
	}
	if ack, ok := pkt.(*ConnAckPacket); !ok || ack.ReasonCode != V3ConnAccepted {
		t.Fatalf("expected WS CONNACK accepted, got %+v", pkt)
	}

	// Subscribe and publish over WebSocket
	subRaw, _ := EncodePacket(&SubscribePacket{PacketID: 1, Subscriptions: []SubOption{{Filter: "ws/test", QoS: 0}}}, Proto311)
	writeMaskedWS(subRaw)
	_ = readServerWS() // SUBACK

	pubRaw, _ := EncodePacket(&PublishPacket{Topic: "ws/test", Payload: []byte("hello-ws"), QoS: 0}, Proto311)
	writeMaskedWS(pubRaw)
	msgBytes := readServerWS()
	msgPkt, err := ReadPacket(bufio.NewReader(bytes.NewReader(msgBytes)), Proto311)
	if err != nil {
		t.Fatalf("decode ws publish: %v", err)
	}
	pub := msgPkt.(*PublishPacket)
	if pub.Topic != "ws/test" || string(pub.Payload) != "hello-ws" {
		t.Fatalf("unexpected ws publish: %+v", pub)
	}
}

func TestInspectorActions(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)
	ctx := context.Background()

	// Seed demo
	seedRes, err := svc.Inspect(ctx, "seed_demo", nil)
	if err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	if seedRes.(map[string]any)["published"].(int) < 5 {
		t.Fatalf("expected seeded messages, got %+v", seedRes)
	}

	// Messages with wildcard filter
	msgRes, err := svc.Inspect(ctx, "messages", map[string]any{
		"since_seq":    0,
		"topic_filter": "factory/+/temp",
		"limit":        50,
	})
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	msgs := msgRes.(map[string]any)["messages"].([]StreamMessage)
	if len(msgs) == 0 {
		t.Fatalf("expected factory/+/temp messages")
	}
	for _, m := range msgs {
		if !strings.HasPrefix(m.Topic, "factory/") {
			t.Fatalf("unexpected topic in filtered stream: %s", m.Topic)
		}
	}

	// Publish via console inspector and check retained + delete_retained
	if _, err := svc.Inspect(ctx, "publish", map[string]any{
		"topic":   "console/test",
		"payload": `{"ok":true}`,
		"qos":     1,
		"retain":  true,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	retRes, err := svc.Inspect(ctx, "retained", map[string]any{"filter": "console/#"})
	if err != nil {
		t.Fatalf("retained: %v", err)
	}
	if retRes.(map[string]any)["total"].(int) != 1 {
		t.Fatalf("expected 1 retained matching console/#, got %+v", retRes)
	}
	delRes, err := svc.Inspect(ctx, "delete_retained", map[string]any{"topic": "console/test"})
	if err != nil || !delRes.(map[string]any)["deleted"].(bool) {
		t.Fatalf("delete_retained failed: %+v %v", delRes, err)
	}

	// Clients & disconnect_client
	c := dialMQTT(t, addr, Proto311)
	defer c.close()
	c.connect(&ConnectPacket{ClientID: "kick-me", CleanStart: true})
	c.subscribe(1, SubOption{Filter: "a/b/#", QoS: 1})

	clientsRes, err := svc.Inspect(ctx, "clients", nil)
	if err != nil {
		t.Fatalf("clients: %v", err)
	}
	if clientsRes.(map[string]any)["connected"].(int) != 1 {
		t.Fatalf("expected 1 connected client, got %+v", clientsRes)
	}
	kickRes, err := svc.Inspect(ctx, "disconnect_client", map[string]any{"client_id": "kick-me"})
	if err != nil || !kickRes.(map[string]any)["disconnected"].(bool) {
		t.Fatalf("disconnect_client failed: %+v %v", kickRes, err)
	}

	// Topics & overview
	if _, err := svc.Inspect(ctx, "topics", nil); err != nil {
		t.Fatalf("topics: %v", err)
	}
	if _, err := svc.Inspect(ctx, "overview", nil); err != nil {
		t.Fatalf("overview: %v", err)
	}
}

func TestTCPSharedSubscriptionsAndSysTopics(t *testing.T) {
	_, addr := startTestBroker(t, "", map[string]any{"sys_interval_sec": 60})

	// Shared subscription workers over real TCP
	w1 := dialMQTT(t, addr, Proto5)
	defer w1.close()
	w1.connect(&ConnectPacket{ClientID: "worker-1", CleanStart: true})
	w1.subscribe(1, SubOption{Filter: "$share/pool/tasks/+", QoS: 0})

	w2 := dialMQTT(t, addr, Proto5)
	defer w2.close()
	w2.connect(&ConnectPacket{ClientID: "worker-2", CleanStart: true})
	w2.subscribe(1, SubOption{Filter: "$share/pool/tasks/+", QoS: 0})

	pub := dialMQTT(t, addr, Proto5)
	defer pub.close()
	pub.connect(&ConnectPacket{ClientID: "task-pub", CleanStart: true})
	for i := 0; i < 6; i++ {
		pub.send(&PublishPacket{Topic: "tasks/render", Payload: []byte(fmt.Sprintf("job-%d", i)), QoS: 0})
	}

	got1, got2 := 0, 0
	for i := 0; i < 3; i++ {
		if _, ok := w1.mustRead(2 * time.Second).(*PublishPacket); ok {
			got1++
		}
		if _, ok := w2.mustRead(2 * time.Second).(*PublishPacket); ok {
			got2++
		}
	}
	if got1 != 3 || got2 != 3 {
		t.Fatalf("expected 3 messages each, got w1=%d w2=%d", got1, got2)
	}

	// Subscribe to $SYS/broker/version and verify initial $SYS retained value arrives
	sysSub := dialMQTT(t, addr, Proto311)
	defer sysSub.close()
	sysSub.connect(&ConnectPacket{ClientID: "sys-mon", CleanStart: true})
	sysSub.subscribe(1, SubOption{Filter: "$SYS/broker/version", QoS: 0})
	sysMsg := sysSub.mustRead(2 * time.Second).(*PublishPacket)
	if sysMsg.Topic != "$SYS/broker/version" || !strings.Contains(string(sysMsg.Payload), "midbox-mqtt") {
		t.Fatalf("unexpected $SYS/broker/version message: %+v", sysMsg)
	}
}

func TestStalledClientDoesNotDeadlockStopOrPublish(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)

	// Stalled MQTT v5 client that subscribes and NEVER reads from its socket.
	stalled := dialMQTT(t, addr, Proto5)
	defer stalled.close()
	stalled.connect(&ConnectPacket{ClientID: "stalled-v5", CleanStart: true})
	stalled.subscribe(1, SubOption{Filter: "flood/#", QoS: 1})

	// Healthy subscriber sharing the same topic.
	healthy := dialMQTT(t, addr, Proto5)
	defer healthy.close()
	healthy.connect(&ConnectPacket{ClientID: "healthy-v5", CleanStart: true})
	healthy.subscribe(1, SubOption{Filter: "flood/ping", QoS: 0})

	// Flood large payloads directly into the broker to saturate OS send buffer + outCh (4096).
	payload := bytes.Repeat([]byte("X"), 4096)
	donePub := make(chan struct{})
	go func() {
		defer close(donePub)
		for i := 0; i < 6000; i++ {
			svc.broker.Publish("flood-pub", &PublishPacket{
				Topic:   "flood/data",
				Payload: payload,
				QoS:     0,
			}, false)
		}
		// Also test QoS 1 against full outCh so stalled client is evicted cleanly.
		svc.broker.Publish("flood-pub", &PublishPacket{
			Topic:   "flood/data",
			Payload: payload,
			QoS:     1,
		}, false)
	}()

	select {
	case <-donePub:
	case <-time.After(3 * time.Second):
		t.Fatal("Publish deadlocked on stalled client")
	}

	// Healthy client must still receive publishes promptly.
	svc.broker.Publish("flood-pub", &PublishPacket{
		Topic:   "flood/ping",
		Payload: []byte("alive"),
		QoS:     0,
	}, false)
	got := healthy.mustRead(2 * time.Second).(*PublishPacket)
	if string(got.Payload) != "alive" {
		t.Fatalf("expected healthy payload 'alive', got %q", got.Payload)
	}

	// Stop() MUST complete promptly without hanging on stalled client's outCh.
	stopDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stopDone <- svc.Stop(ctx)
	}()
	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("Stop() deadlocked on stalled client")
	}
}

func TestV5CleanStartFalseDefaultSessionExpiryZero(t *testing.T) {
	_, addr := startTestBroker(t, "", nil)

	// 1. MQTT 5.0 with CleanStart=false and omitted SessionExpiryInterval MUST default to 0 (expire on disconnect).
	c1 := dialMQTT(t, addr, Proto5)
	ack1 := c1.connect(&ConnectPacket{ClientID: "v5-default-exp", CleanStart: false})
	if ack1.SessionPresent {
		t.Fatalf("expected SessionPresent=false on first connect")
	}
	c1.subscribe(1, SubOption{Filter: "v5/exp", QoS: 1})
	c1.send(&DisconnectPacket{})
	c1.close()

	time.Sleep(40 * time.Millisecond)

	c2 := dialMQTT(t, addr, Proto5)
	defer c2.close()
	ack2 := c2.connect(&ConnectPacket{ClientID: "v5-default-exp", CleanStart: false})
	if ack2.SessionPresent {
		t.Fatalf("MQTT 5.0 CleanStart=false with omitted SessionExpiryInterval must expire on disconnect (SessionPresent=false)")
	}

	// 2. MQTT 5.0 with explicit SessionExpiryInterval > 0 MUST preserve session.
	expSec := uint32(60)
	p1 := dialMQTT(t, addr, Proto5)
	p1.connect(&ConnectPacket{
		ClientID:   "v5-explicit-exp",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &expSec},
	})
	p1.subscribe(1, SubOption{Filter: "v5/persisted", QoS: 1})
	p1.send(&DisconnectPacket{})
	p1.close()

	time.Sleep(40 * time.Millisecond)

	p2 := dialMQTT(t, addr, Proto5)
	defer p2.close()
	ackP2 := p2.connect(&ConnectPacket{
		ClientID:   "v5-explicit-exp",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &expSec},
	})
	if !ackP2.SessionPresent {
		t.Fatalf("expected SessionPresent=true when SessionExpiryInterval > 0")
	}
}

func TestLWTSelfSubscribedClientDetachesFirst(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)

	watcher := dialMQTT(t, addr, Proto311)
	defer watcher.close()
	watcher.connect(&ConnectPacket{ClientID: "lwt-watcher", CleanStart: true})
	watcher.subscribe(1, SubOption{Filter: "self/status", QoS: 1})

	// CleanSession=false client subscribed to its OWN Will topic.
	self := dialMQTT(t, addr, Proto311)
	self.connect(&ConnectPacket{
		ClientID:    "self-sub",
		CleanStart:  false,
		WillFlag:    true,
		WillQoS:     1,
		WillTopic:   "self/status",
		WillPayload: []byte("gone"),
	})
	self.subscribe(1, SubOption{Filter: "self/status", QoS: 1})
	// Ungraceful close triggers LWT after detach.
	self.close()

	msg := watcher.mustRead(2 * time.Second).(*PublishPacket)
	if msg.Topic != "self/status" || string(msg.Payload) != "gone" {
		t.Fatalf("expected LWT 'gone', got %+v", msg)
	}
	watcher.send(&AckPacket{Kind: PacketPubAck, PacketID: msg.PacketID})

	// Verify dying connection did NOT pollute InflightOut (ActiveClient was detached before LWT publish).
	svc.broker.sessionsMu.RLock()
	sess := svc.broker.sessions["self-sub"]
	svc.broker.sessionsMu.RUnlock()
	if sess == nil {
		t.Fatalf("expected persistent session for self-sub")
	}
	sess.mu.Lock()
	inflightLen := len(sess.InflightOut)
	active := sess.ActiveClient
	sess.mu.Unlock()
	if active != nil {
		t.Fatalf("expected ActiveClient nil after detach")
	}
	if inflightLen != 0 {
		t.Fatalf("expected InflightOut empty (no send to dying conn), got %d", inflightLen)
	}
}

func TestPacketIDZeroAndV5SubscribeValidation(t *testing.T) {
	cases := []struct {
		name  string
		proto byte
		raw   []byte
	}{
		{
			name:  "QoS1 PUBLISH PacketID=0",
			proto: Proto311,
			raw:   []byte{0x32, 0x05, 0x00, 0x01, 'a', 0x00, 0x00},
		},
		{
			name:  "PUBACK PacketID=0",
			proto: Proto311,
			raw:   []byte{0x40, 0x02, 0x00, 0x00},
		},
		{
			name:  "PUBREC PacketID=0",
			proto: Proto5,
			raw:   []byte{0x50, 0x02, 0x00, 0x00},
		},
		{
			name:  "PUBREL PacketID=0",
			proto: Proto5,
			raw:   []byte{0x62, 0x02, 0x00, 0x00},
		},
		{
			name:  "PUBCOMP PacketID=0",
			proto: Proto5,
			raw:   []byte{0x70, 0x02, 0x00, 0x00},
		},
		{
			name:  "SUBSCRIBE PacketID=0",
			proto: Proto311,
			raw:   []byte{0x82, 0x06, 0x00, 0x00, 0x00, 0x01, 'a', 0x00},
		},
		{
			name:  "UNSUBSCRIBE PacketID=0",
			proto: Proto311,
			raw:   []byte{0xA2, 0x05, 0x00, 0x00, 0x00, 0x01, 'a'},
		},
		{
			name:  "v5 SUBSCRIBE RetainHandling=3",
			proto: Proto5,
			// pid=1, propsLen=0, filter="a", opts=0x30 (RetainHandling=3)
			raw: []byte{0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 'a', 0x30},
		},
		{
			name:  "v5 SUBSCRIBE NoLocal on $share",
			proto: Proto5,
			// pid=1, propsLen=0, filter="$share/g/a" (len 10), opts=0x04 (NoLocal=1)
			raw: append([]byte{0x82, 16, 0x00, 0x01, 0x00, 0x00, 10}, append([]byte("$share/g/a"), 0x04)...),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if pkt, err := ReadPacket(bufio.NewReader(bytes.NewReader(tc.raw)), tc.proto); err == nil {
				t.Fatalf("expected ErrMalformedPacket for %s, got %+v", tc.name, pkt)
			}
		})
	}
}

func TestV5PubRecErrorCodeTerminatesQoS2(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)

	sub := dialMQTT(t, addr, Proto5)
	defer sub.close()
	sub.connect(&ConnectPacket{ClientID: "v5-pubrec-err", CleanStart: true})
	sub.subscribe(1, SubOption{Filter: "qos2/reject", QoS: 2})

	svc.broker.Publish("console", &PublishPacket{
		Topic:   "qos2/reject",
		Payload: []byte("payload"),
		QoS:     2,
	}, false)

	deliv := sub.mustRead(2 * time.Second).(*PublishPacket)
	if deliv.QoS != 2 || deliv.PacketID == 0 {
		t.Fatalf("expected QoS 2 publish with non-zero pid, got %+v", deliv)
	}

	// Subscriber rejects via PUBREC with reason code 0x80 (UnspecifiedError).
	sub.send(&AckPacket{Kind: PacketPubRec, PacketID: deliv.PacketID, ReasonCode: ReasonUnspecifiedError})

	// Broker MUST NOT send PUBREL.
	if pkt, err := sub.read(150 * time.Millisecond); err == nil {
		t.Fatalf("broker must not send PUBREL after PUBREC error code >= 0x80, got %+v", pkt)
	}

	// Verify InflightOut entry was deleted.
	svc.broker.sessionsMu.RLock()
	sess := svc.broker.sessions["v5-pubrec-err"]
	svc.broker.sessionsMu.RUnlock()
	sess.mu.Lock()
	_, stillInflight := sess.InflightOut[deliv.PacketID]
	sess.mu.Unlock()
	if stillInflight {
		t.Fatalf("expected InflightOut[%d] to be cleared on PUBREC error code", deliv.PacketID)
	}
}

func TestInspectBinaryPublishAndConcurrentInspectStopRace(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)
	ctx := context.Background()

	sub := dialMQTT(t, addr, Proto311)
	defer sub.close()
	sub.connect(&ConnectPacket{ClientID: "bin-sub", CleanStart: true})
	sub.subscribe(1, SubOption{Filter: "bin/raw", QoS: 0})

	rawBytes := []byte{0x00, 0xFF, 0xFE, 0x7F, 0x01, 0x02}
	b64 := base64.StdEncoding.EncodeToString(rawBytes)
	if _, err := svc.Inspect(ctx, "publish", map[string]any{
		"topic":       "bin/raw",
		"payload_b64": b64,
		"qos":         0,
		"retain":      true,
	}); err != nil {
		t.Fatalf("binary inspect publish: %v", err)
	}

	got := sub.mustRead(2 * time.Second).(*PublishPacket)
	if !bytes.Equal(got.Payload, rawBytes) {
		t.Fatalf("binary payload mismatch: got %x want %x", got.Payload, rawBytes)
	}

	// Concurrent Inspect + Metrics while stopping must be race-free under -race.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 30; i++ {
			_, _ = svc.Inspect(ctx, "overview", nil)
			_, _ = svc.Inspect(ctx, "topics", nil)
			_ = svc.Metrics()
		}
	}()
	time.Sleep(2 * time.Millisecond)
	_ = svc.Stop(ctx)
	<-done
}

// ---- 4. Benchmarks ----

func BenchmarkTopicRouterMatch(b *testing.B) {
	r := NewTopicRouter()
	for i := 0; i < 200; i++ {
		_ = r.Subscribe(fmt.Sprintf("exact-%d", i), SubOption{Filter: fmt.Sprintf("factory/line-%d/temp", i), QoS: 0})
	}
	_ = r.Subscribe("wild-plus", SubOption{Filter: "factory/+/temp", QoS: 1})
	_ = r.Subscribe("wild-hash", SubOption{Filter: "factory/#", QoS: 0})
	_ = r.Subscribe("share-1", SubOption{Filter: "$share/ingest/factory/+/temp", QoS: 1})
	_ = r.Subscribe("share-2", SubOption{Filter: "$share/ingest/factory/+/temp", QoS: 1})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := r.Match("factory/line-42/temp", nil)
		if len(res) == 0 {
			b.Fatal("expected match")
		}
	}
}

func BenchmarkBrokerFanOut(b *testing.B) {
	for _, subCount := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("subs=%d", subCount), func(b *testing.B) {
			svc, addr := startTestBroker(b, b.TempDir(), map[string]any{
				"persist_retained": false,
				"max_message_ring": 1000,
			})
			clients := make([]*testClient, subCount)
			doneChs := make([]chan struct{}, subCount)
			for i := 0; i < subCount; i++ {
				c := dialMQTT(b, addr, Proto311)
				c.connect(&ConnectPacket{ClientID: fmt.Sprintf("bench-sub-%d", i), CleanStart: true})
				c.subscribe(1, SubOption{Filter: "bench/fanout/+", QoS: 0})
				clients[i] = c
				done := make(chan struct{})
				doneChs[i] = done
				// Drain incoming packets concurrently so TCP buffers stay clear.
				go func(cl *testClient, d chan struct{}) {
					defer close(d)
					buf := make([]byte, 32*1024)
					for {
						if _, err := cl.conn.Read(buf); err != nil {
							return
						}
					}
				}(c, done)
			}

			pkt := &PublishPacket{
				Topic:   "bench/fanout/sensor1",
				Payload: []byte(`{"temp":64.2,"ok":true}`),
				QoS:     0,
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				svc.broker.Publish("bench-pub", pkt, false)
			}
			b.StopTimer()

			for _, c := range clients {
				c.close()
			}
			for _, d := range doneChs {
				<-d
			}
		})
	}
}
