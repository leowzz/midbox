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
	"os"
	"path/filepath"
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

	// Dev mode enforces no auth: arbitrary credentials accepted on v3.1.1
	c3 := dialMQTT(t, addr, Proto311)
	ack3 := c3.connect(&ConnectPacket{ClientID: "any3", CleanStart: true, Username: "any-user", Password: "any-password"})
	c3.close()
	if ack3.ReasonCode != V3ConnAccepted {
		t.Fatalf("expected v3 accepted (0), got %d", ack3.ReasonCode)
	}

	// Arbitrary credentials + MQTT 5.0 AUTH packet accepted on v5.0
	c5 := dialMQTT(t, addr, Proto5)
	ack5 := c5.connect(&ConnectPacket{ClientID: "any5", CleanStart: true, Username: "other-user", Password: "other-password"})
	if ack5.ReasonCode != ReasonSuccess {
		t.Fatalf("expected v5 accepted (0), got 0x%02x", ack5.ReasonCode)
	}
	c5.send(&AuthPacket{ReasonCode: 0x19}) // Re-authenticate
	authResp, ok := c5.mustRead(2 * time.Second).(*AuthPacket)
	if !ok || authResp.ReasonCode != ReasonSuccess {
		t.Fatalf("expected v5 AUTH success response, got %#v", authResp)
	}
	c5.close()

	// Anonymous + KeepAlive=1s timeout test
	watcher := dialMQTT(t, addr, Proto311)
	defer watcher.close()
	watcher.connect(&ConnectPacket{ClientID: "ka-watch", CleanStart: true})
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
		t.Fatalf("connect failed: %d", ack.ReasonCode)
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

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func TestPersistentSessionsSurviveBrokerRestart(t *testing.T) {
	dataDir := t.TempDir()
	svc1, addr1 := startTestBroker(t, dataDir, map[string]any{"persist_sessions": true})

	// 1. Clean session client (must NOT be persisted across restart).
	cleanCli := dialMQTT(t, addr1, Proto311)
	cleanCli.connect(&ConnectPacket{ClientID: "clean-ephemeral", CleanStart: true})
	cleanCli.subscribe(1, SubOption{Filter: "ephemeral/#", QoS: 1})
	cleanCli.send(&DisconnectPacket{})
	cleanCli.close()

	// 2. MQTT v3.1.1 persistent client with unacknowledged inflight QoS 1 + offline queued QoS 1.
	v3 := dialMQTT(t, addr1, Proto311)
	if ack := v3.connect(&ConnectPacket{ClientID: "persist-v3", CleanStart: false}); ack.SessionPresent {
		t.Fatalf("expected SessionPresent=false on first v3 connect")
	}
	v3.subscribe(1, SubOption{Filter: "v3/orders/+", QoS: 1})

	// 3. MQTT v5.0 persistent client with full v5 SubOption (SubID, NoLocal, RetainAsPublished, RetainHandling).
	exp300 := uint32(300)
	subID := uint32(77)
	v5 := dialMQTT(t, addr1, Proto5)
	if ack := v5.connect(&ConnectPacket{
		ClientID:   "persist-v5",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &exp300},
	}); ack.SessionPresent {
		t.Fatalf("expected SessionPresent=false on first v5 connect")
	}
	v5.send(&SubscribePacket{
		PacketID: 1,
		Props:    &Properties{SubscriptionIdentifier: &subID},
		Subscriptions: []SubOption{{
			Filter:            "v5/events/+",
			QoS:               2,
			NoLocal:           true,
			RetainAsPublished: true,
			RetainHandling:    1,
		}},
	})
	_ = v5.mustRead(2 * time.Second).(*SubAckPacket)

	// Send one QoS 1 message to v3 while online and let v3 disconnect WITHOUT sending PUBACK (inflight out!).
	pub := dialMQTT(t, addr1, Proto5)
	pub.connect(&ConnectPacket{ClientID: "restart-pub", CleanStart: true})
	pub.send(&PublishPacket{Topic: "v3/orders/inflight", Payload: []byte("unacked-1"), QoS: 1, PacketID: 1})
	_ = pub.mustRead(2 * time.Second) // PUBACK
	inflightMsg := v3.mustRead(2 * time.Second).(*PublishPacket)
	if string(inflightMsg.Payload) != "unacked-1" || inflightMsg.Dup {
		t.Fatalf("unexpected initial inflight msg: %+v", inflightMsg)
	}
	// Disconnect v3 and v5 gracefully (v3 still has unacked-1 in InflightOut).
	v3.send(&DisconnectPacket{})
	v3.close()
	v5.send(&DisconnectPacket{})
	v5.close()

	waitUntil(t, 2*time.Second, "v3 and v5 offline", func() bool {
		return !svc1.broker.isClientOnline("persist-v3") && !svc1.broker.isClientOnline("persist-v5")
	})

	// Publish offline messages while both persistent clients are away (including MQTT 5.0 properties & expiry).
	msgExp := uint32(180)
	pub.send(&PublishPacket{Topic: "v3/orders/offline", Payload: []byte("queued-before-restart"), QoS: 1, PacketID: 2})
	_ = pub.mustRead(2 * time.Second)
	pub.send(&PublishPacket{
		Topic:    "v5/events/order",
		Payload:  []byte(`{"id":42}`),
		QoS:      2,
		Retain:   true,
		PacketID: 3,
		Props: &Properties{
			ContentType:           "application/json",
			ResponseTopic:         "v5/resp",
			CorrelationData:       []byte("corr-42"),
			MessageExpiryInterval: &msgExp,
			UserProperties:        []UserProperty{{Key: "trace", Value: "abc"}},
		},
	})
	_ = pub.mustRead(2 * time.Second) // PUBREC
	pub.send(&AckPacket{Kind: PacketPubRel, PacketID: 3})
	_ = pub.mustRead(2 * time.Second) // PUBCOMP
	pub.send(&DisconnectPacket{})
	pub.close()

	// Stop broker 1 -> flushes sessions.json cleanly.
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}
	sessionsFile := filepath.Join(dataDir, "sessions.json")
	if _, err := os.Stat(sessionsFile); err != nil {
		t.Fatalf("expected sessions.json to exist after stop: %v", err)
	}

	// Start broker 2 on the same DataDir.
	svc2, addr2 := startTestBroker(t, dataDir, map[string]any{"persist_sessions": true})

	// Subscriptions must ALREADY be registered in TopicRouter BEFORE clients reconnect!
	if got := svc2.broker.router.SubscriberCount("v3/orders/live"); got != 1 {
		t.Fatalf("expected restored v3 subscription in router before reconnect, got %d", got)
	}
	if got := svc2.broker.router.SubscriberCount("v5/events/live"); got != 1 {
		t.Fatalf("expected restored v5 subscription in router before reconnect, got %d", got)
	}
	if got := svc2.broker.router.SubscriberCount("ephemeral/x"); got != 0 {
		t.Fatalf("clean session must not survive restart, got %d subscribers", got)
	}

	// Publish a message AFTER restart and BEFORE clients reconnect -> must be queued immediately!
	pub2 := dialMQTT(t, addr2, Proto5)
	defer pub2.close()
	pub2.connect(&ConnectPacket{ClientID: "restart-pub-2", CleanStart: true})
	pub2.send(&PublishPacket{Topic: "v3/orders/after", Payload: []byte("queued-after-restart"), QoS: 1, PacketID: 1})
	_ = pub2.mustRead(2 * time.Second)
	pub2.send(&PublishPacket{Topic: "v5/events/after", Payload: []byte("post-restart-v5"), QoS: 1, PacketID: 2})
	_ = pub2.mustRead(2 * time.Second)

	// Reconnect v3 persistent client -> receives SessionPresent=true + inflight (DUP=true) + both offline msgs.
	v3Re := dialMQTT(t, addr2, Proto311)
	defer v3Re.close()
	if ack := v3Re.connect(&ConnectPacket{ClientID: "persist-v3", CleanStart: false}); !ack.SessionPresent {
		t.Fatalf("expected v3 SessionPresent=true after broker restart")
	}
	m1 := v3Re.mustRead(2 * time.Second).(*PublishPacket)
	if m1.Topic != "v3/orders/inflight" || string(m1.Payload) != "unacked-1" || !m1.Dup || m1.PacketID != inflightMsg.PacketID {
		t.Fatalf("expected redelivered inflight msg with DUP=true and same pid=%d, got %+v", inflightMsg.PacketID, m1)
	}
	v3Re.send(&AckPacket{Kind: PacketPubAck, PacketID: m1.PacketID})

	m2 := v3Re.mustRead(2 * time.Second).(*PublishPacket)
	if m2.Topic != "v3/orders/offline" || string(m2.Payload) != "queued-before-restart" {
		t.Fatalf("expected pre-restart queued msg, got %+v", m2)
	}
	v3Re.send(&AckPacket{Kind: PacketPubAck, PacketID: m2.PacketID})

	m3 := v3Re.mustRead(2 * time.Second).(*PublishPacket)
	if m3.Topic != "v3/orders/after" || string(m3.Payload) != "queued-after-restart" {
		t.Fatalf("expected post-restart pre-reconnect queued msg, got %+v", m3)
	}
	v3Re.send(&AckPacket{Kind: PacketPubAck, PacketID: m3.PacketID})

	// Reconnect v5 persistent client -> verify SessionPresent=true, v5 properties, RetainAsPublished, and restored SubID.
	v5Re := dialMQTT(t, addr2, Proto5)
	defer v5Re.close()
	if ack := v5Re.connect(&ConnectPacket{
		ClientID:   "persist-v5",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &exp300},
	}); !ack.SessionPresent {
		t.Fatalf("expected v5 SessionPresent=true after broker restart")
	}
	v5m1 := v5Re.mustRead(2 * time.Second).(*PublishPacket)
	if v5m1.Topic != "v5/events/order" || string(v5m1.Payload) != `{"id":42}` || v5m1.QoS != 2 || !v5m1.Retain {
		t.Fatalf("unexpected v5 pre-restart queued msg: %+v", v5m1)
	}
	if v5m1.Props == nil || v5m1.Props.ContentType != "application/json" || v5m1.Props.ResponseTopic != "v5/resp" ||
		string(v5m1.Props.CorrelationData) != "corr-42" || v5m1.Props.SubscriptionIdentifier == nil || *v5m1.Props.SubscriptionIdentifier != 77 ||
		v5m1.Props.MessageExpiryInterval == nil || *v5m1.Props.MessageExpiryInterval == 0 ||
		len(v5m1.Props.UserProperties) != 1 || v5m1.Props.UserProperties[0].Value != "abc" {
		t.Fatalf("v5 properties lost across restart: %+v", v5m1.Props)
	}

	v5m2 := v5Re.mustRead(2 * time.Second).(*PublishPacket)
	if v5m2.Topic != "v5/events/after" || string(v5m2.Payload) != "post-restart-v5" ||
		v5m2.Props == nil || v5m2.Props.SubscriptionIdentifier == nil || *v5m2.Props.SubscriptionIdentifier != 77 {
		t.Fatalf("unexpected v5 post-restart queued msg (SubID should survive restart): %+v", v5m2)
	}

	v5Re.send(&AckPacket{Kind: PacketPubRec, PacketID: v5m1.PacketID})
	rel := v5Re.mustRead(2 * time.Second).(*AckPacket)
	if rel.Kind != PacketPubRel || rel.PacketID != v5m1.PacketID {
		t.Fatalf("expected PUBREL %d, got %+v", v5m1.PacketID, rel)
	}
	v5Re.send(&AckPacket{Kind: PacketPubComp, PacketID: v5m1.PacketID})
	v5Re.send(&AckPacket{Kind: PacketPubAck, PacketID: v5m2.PacketID})

	// Verify restored NoLocal option prevents self-echo on persist-v5.
	v5Re.send(&PublishPacket{Topic: "v5/events/self", Payload: []byte("ignore-me"), QoS: 0})
	if pkt, err := v5Re.read(120 * time.Millisecond); err == nil {
		t.Fatalf("NoLocal should survive restart and suppress self-echo, got %+v", pkt)
	}
}

func TestPersistSessionsDisabledOption(t *testing.T) {
	dataDir := t.TempDir()
	svc1, addr1 := startTestBroker(t, dataDir, map[string]any{"persist_sessions": false})

	c1 := dialMQTT(t, addr1, Proto311)
	c1.connect(&ConnectPacket{ClientID: "no-persist", CleanStart: false})
	c1.subscribe(1, SubOption{Filter: "np/#", QoS: 1})
	c1.send(&DisconnectPacket{})
	c1.close()

	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop svc1: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "sessions.json")); !os.IsNotExist(err) {
		t.Fatalf("sessions.json must not be created when persist_sessions=false, stat err=%v", err)
	}

	_, addr2 := startTestBroker(t, dataDir, map[string]any{"persist_sessions": false})
	c2 := dialMQTT(t, addr2, Proto311)
	defer c2.close()
	if ack := c2.connect(&ConnectPacket{ClientID: "no-persist", CleanStart: false}); ack.SessionPresent {
		t.Fatalf("expected SessionPresent=false when persist_sessions=false")
	}
}

func TestV5WillDelayIntervalFireCancelAndZeroExpiry(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)

	watcher := dialMQTT(t, addr, Proto5)
	defer watcher.close()
	watcher.connect(&ConnectPacket{ClientID: "will-delay-watcher", CleanStart: true})
	watcher.subscribe(1, SubOption{Filter: "wdelay/#", QoS: 1})

	// 1. Delayed Will fires after WillDelayInterval=1s (not immediately).
	t.Run("fires_after_delay", func(t *testing.T) {
		sessExp := uint32(60)
		willDelay := uint32(1)
		c := dialMQTT(t, addr, Proto5)
		c.connect(&ConnectPacket{
			ClientID:    "wdelay-fire",
			CleanStart:  false,
			Props:       &Properties{SessionExpiryInterval: &sessExp},
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "wdelay/fire",
			WillPayload: []byte("delayed-bye"),
			WillProps:   &Properties{WillDelayInterval: &willDelay, ContentType: "text/plain"},
		})
		start := time.Now()
		c.close() // abrupt disconnect

		// Must NOT fire immediately.
		if pkt, err := watcher.read(350 * time.Millisecond); err == nil {
			t.Fatalf("delayed Will fired too early (%v): %+v", time.Since(start), pkt)
		}
		// Must fire around 1s.
		lwt := watcher.mustRead(2 * time.Second).(*PublishPacket)
		elapsed := time.Since(start)
		if lwt.Topic != "wdelay/fire" || string(lwt.Payload) != "delayed-bye" {
			t.Fatalf("unexpected delayed LWT: %+v", lwt)
		}
		if elapsed < 800*time.Millisecond {
			t.Fatalf("delayed LWT fired too early: %v", elapsed)
		}
		if lwt.Props == nil || lwt.Props.ContentType != "text/plain" || lwt.Props.WillDelayInterval != nil {
			t.Fatalf("WillDelayInterval must be stripped and ContentType preserved, got %+v", lwt.Props)
		}
		watcher.send(&AckPacket{Kind: PacketPubAck, PacketID: lwt.PacketID})
	})

	// 2. Delay is capped at min(WillDelayInterval, SessionExpiryInterval).
	t.Run("capped_by_session_expiry", func(t *testing.T) {
		sessExp := uint32(1)
		willDelay := uint32(10)
		c := dialMQTT(t, addr, Proto5)
		c.connect(&ConnectPacket{
			ClientID:    "wdelay-capped",
			CleanStart:  false,
			Props:       &Properties{SessionExpiryInterval: &sessExp},
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "wdelay/capped",
			WillPayload: []byte("capped-bye"),
			WillProps:   &Properties{WillDelayInterval: &willDelay},
		})
		start := time.Now()
		c.close()

		lwt := watcher.mustRead(2500 * time.Millisecond).(*PublishPacket)
		elapsed := time.Since(start)
		if lwt.Topic != "wdelay/capped" || string(lwt.Payload) != "capped-bye" {
			t.Fatalf("unexpected capped LWT: %+v", lwt)
		}
		if elapsed > 2300*time.Millisecond {
			t.Fatalf("LWT was not capped by SessionExpiryInterval=1s, elapsed=%v", elapsed)
		}
		watcher.send(&AckPacket{Kind: PacketPubAck, PacketID: lwt.PacketID})
	})

	// 3. SessionExpiryInterval == 0 publishes Will immediately per MQTT 5.0 §3.1.3.2.2.
	t.Run("zero_session_expiry_publishes_immediately", func(t *testing.T) {
		willDelay := uint32(10)
		c := dialMQTT(t, addr, Proto5)
		c.connect(&ConnectPacket{
			ClientID:    "wdelay-zero-exp",
			CleanStart:  true,
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "wdelay/immediate",
			WillPayload: []byte("now"),
			WillProps:   &Properties{WillDelayInterval: &willDelay},
		})
		start := time.Now()
		c.close()

		lwt := watcher.mustRead(500 * time.Millisecond).(*PublishPacket)
		if lwt.Topic != "wdelay/immediate" || string(lwt.Payload) != "now" || time.Since(start) > 400*time.Millisecond {
			t.Fatalf("expected immediate LWT when SessionExpiryInterval=0, got %+v in %v", lwt, time.Since(start))
		}
		watcher.send(&AckPacket{Kind: PacketPubAck, PacketID: lwt.PacketID})
	})

	// 4. Reconnecting before WillDelayInterval expires cancels the pending Will timer without publishing.
	t.Run("cancelled_on_reconnect", func(t *testing.T) {
		sessExp := uint32(60)
		willDelay := uint32(1)
		c1 := dialMQTT(t, addr, Proto5)
		c1.connect(&ConnectPacket{
			ClientID:    "wdelay-cancel",
			CleanStart:  false,
			Props:       &Properties{SessionExpiryInterval: &sessExp},
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "wdelay/cancel",
			WillPayload: []byte("must-not-fire"),
			WillProps:   &Properties{WillDelayInterval: &willDelay},
		})
		c1.close()

		waitUntil(t, 1*time.Second, "pending will scheduled", func() bool {
			svc.broker.willMu.Lock()
			_, ok := svc.broker.pendingWills["wdelay-cancel"]
			svc.broker.willMu.Unlock()
			return ok
		})

		// Reconnect before the 1s timer fires.
		c2 := dialMQTT(t, addr, Proto5)
		defer c2.close()
		if ack := c2.connect(&ConnectPacket{
			ClientID:   "wdelay-cancel",
			CleanStart: false,
			Props:      &Properties{SessionExpiryInterval: &sessExp},
		}); !ack.SessionPresent {
			t.Fatalf("expected SessionPresent=true on reconnect")
		}

		// Wait past the original 1s WillDelayInterval and confirm LWT never fired.
		if pkt, err := watcher.read(1250 * time.Millisecond); err == nil {
			t.Fatalf("canceled delayed Will must not publish, got %+v", pkt)
		}
		c2.send(&DisconnectPacket{})
	})

	// 5. Pending Will timers are cleaned up on CloseAll() / Stop().
	t.Run("cleanup_on_stop", func(t *testing.T) {
		svcStop, addrStop := startTestBroker(t, "", nil)
		sessExp := uint32(120)
		willDelay := uint32(60)
		c := dialMQTT(t, addrStop, Proto5)
		c.connect(&ConnectPacket{
			ClientID:    "wdelay-stop",
			CleanStart:  false,
			Props:       &Properties{SessionExpiryInterval: &sessExp},
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "wdelay/stop",
			WillPayload: []byte("never"),
			WillProps:   &Properties{WillDelayInterval: &willDelay},
		})
		c.close()

		waitUntil(t, 1*time.Second, "pending will scheduled for stop test", func() bool {
			svcStop.broker.willMu.Lock()
			_, ok := svcStop.broker.pendingWills["wdelay-stop"]
			svcStop.broker.willMu.Unlock()
			return ok
		})

		if err := svcStop.Stop(context.Background()); err != nil {
			t.Fatalf("stop broker: %v", err)
		}
		svcStop.broker.willMu.Lock()
		remaining := len(svcStop.broker.pendingWills)
		svcStop.broker.willMu.Unlock()
		if remaining != 0 {
			t.Fatalf("expected all pending Will timers cleared on Stop, got %d", remaining)
		}
	})
}

func TestV5SessionExpiryIntervalReaper(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)
	svc.broker.SetReapInterval(50 * time.Millisecond)

	// v5 client with 1s SessionExpiryInterval.
	exp1 := uint32(1)
	c5 := dialMQTT(t, addr, Proto5)
	c5.connect(&ConnectPacket{
		ClientID:   "reap-v5",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &exp1},
	})
	c5.subscribe(1, SubOption{Filter: "reap/v5", QoS: 1})
	c5.send(&DisconnectPacket{})
	c5.close()

	// v3.1.1 persistent client (infinite expiry) must NOT be reaped.
	c3 := dialMQTT(t, addr, Proto311)
	c3.connect(&ConnectPacket{ClientID: "keep-v3", CleanStart: false})
	c3.subscribe(1, SubOption{Filter: "reap/v3", QoS: 1})
	c3.send(&DisconnectPacket{})
	c3.close()

	waitUntil(t, 1*time.Second, "reap-v5 offline", func() bool {
		return !svc.broker.isClientOnline("reap-v5") && !svc.broker.isClientOnline("keep-v3")
	})

	if got := svc.broker.router.SubscriberCount("reap/v5"); got != 1 {
		t.Fatalf("expected reap-v5 subscription active before expiry, got %d", got)
	}

	// Wait for background reaper to expire reap-v5 after 1s.
	waitUntil(t, 2500*time.Millisecond, "reap-v5 expired and removed by background reaper", func() bool {
		svc.broker.sessionsMu.RLock()
		_, exists := svc.broker.sessions["reap-v5"]
		svc.broker.sessionsMu.RUnlock()
		return !exists && svc.broker.router.SubscriberCount("reap/v5") == 0
	})

	// keep-v3 must still be present.
	if got := svc.broker.router.SubscriberCount("reap/v3"); got != 1 {
		t.Fatalf("infinite v3 persistent session must not be reaped, got %d", got)
	}

	// Reconnecting reap-v5 after expiry must report SessionPresent=false.
	c5Re := dialMQTT(t, addr, Proto5)
	defer c5Re.close()
	if ack := c5Re.connect(&ConnectPacket{
		ClientID:   "reap-v5",
		CleanStart: false,
		Props:      &Properties{SessionExpiryInterval: &exp1},
	}); ack.SessionPresent {
		t.Fatalf("expected SessionPresent=false after session expiry")
	}
}

func TestInConnectionQoS1AndQoS2Retry(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)
	svc.broker.SetRetryInterval(80 * time.Millisecond)

	sub := dialMQTT(t, addr, Proto5)
	defer sub.close()
	sub.connect(&ConnectPacket{ClientID: "retry-sub", CleanStart: true})
	sub.subscribe(1, SubOption{Filter: "retry/#", QoS: 2})

	pub := dialMQTT(t, addr, Proto5)
	defer pub.close()
	pub.connect(&ConnectPacket{ClientID: "retry-pub", CleanStart: true})

	// 1. QoS 1 retry with DUP=true until PUBACK arrives.
	pub.send(&PublishPacket{Topic: "retry/qos1", Payload: []byte("r1"), QoS: 1, PacketID: 1})
	_ = pub.mustRead(2 * time.Second) // PUBACK

	first1 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if first1.QoS != 1 || first1.Dup || string(first1.Payload) != "r1" {
		t.Fatalf("unexpected initial QoS 1 publish: %+v", first1)
	}
	// Do NOT ack -> expect retry with DUP=true and same PacketID.
	dup1 := sub.mustRead(500 * time.Millisecond).(*PublishPacket)
	if !dup1.Dup || dup1.PacketID != first1.PacketID || string(dup1.Payload) != "r1" {
		t.Fatalf("expected QoS 1 retry with DUP=true and pid=%d, got %+v", first1.PacketID, dup1)
	}
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: first1.PacketID})
	// Drain any in-flight retry that crossed on the wire before PUBACK was processed, then verify silence.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		pkt, err := sub.read(160 * time.Millisecond)
		if err != nil {
			break
		}
		if p, ok := pkt.(*PublishPacket); !ok || p.PacketID != first1.PacketID {
			t.Fatalf("unexpected packet after QoS 1 PUBACK: %+v", pkt)
		}
	}
	if pkt, err := sub.read(180 * time.Millisecond); err == nil {
		t.Fatalf("retries continued after PUBACK: %+v", pkt)
	}

	// 2. QoS 2 retry: PUBLISH(DUP=true) before PUBREC, then PUBREL before PUBCOMP.
	pub.send(&PublishPacket{Topic: "retry/qos2", Payload: []byte("r2"), QoS: 2, PacketID: 2})
	_ = pub.mustRead(2 * time.Second) // PUBREC
	pub.send(&AckPacket{Kind: PacketPubRel, PacketID: 2})
	_ = pub.mustRead(2 * time.Second) // PUBCOMP

	first2 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if first2.QoS != 2 || first2.Dup || string(first2.Payload) != "r2" {
		t.Fatalf("unexpected initial QoS 2 publish: %+v", first2)
	}
	dup2 := sub.mustRead(500 * time.Millisecond).(*PublishPacket)
	if !dup2.Dup || dup2.PacketID != first2.PacketID {
		t.Fatalf("expected QoS 2 PUBLISH retry with DUP=true pid=%d, got %+v", first2.PacketID, dup2)
	}

	// Send PUBREC -> receive PUBREL, withhold PUBCOMP -> expect retried PUBREL.
	sub.send(&AckPacket{Kind: PacketPubRec, PacketID: first2.PacketID})
	var rel1 *AckPacket
	for {
		pkt := sub.mustRead(500 * time.Millisecond)
		if ack, ok := pkt.(*AckPacket); ok && ack.Kind == PacketPubRel {
			rel1 = ack
			break
		}
	}
	if rel1.PacketID != first2.PacketID {
		t.Fatalf("expected PUBREL pid=%d, got %+v", first2.PacketID, rel1)
	}
	relDup := sub.mustRead(500 * time.Millisecond).(*AckPacket)
	if relDup.Kind != PacketPubRel || relDup.PacketID != first2.PacketID {
		t.Fatalf("expected retried PUBREL pid=%d, got %+v", first2.PacketID, relDup)
	}
	sub.send(&AckPacket{Kind: PacketPubComp, PacketID: first2.PacketID})

	waitUntil(t, 1*time.Second, "retry-sub InflightOut cleared", func() bool {
		svc.broker.sessionsMu.RLock()
		sess := svc.broker.sessions["retry-sub"]
		svc.broker.sessionsMu.RUnlock()
		sess.mu.Lock()
		n := len(sess.InflightOut)
		sess.mu.Unlock()
		return n == 0
	})
}

func TestV5ReceiveMaximumFlowControl(t *testing.T) {
	svc, addr := startTestBroker(t, "", nil)

	// 1. ReceiveMaximum == 0 is a Protocol Error per MQTT 5.0 §3.1.2.11.3.
	zeroRM := uint16(0)
	bad := dialMQTT(t, addr, Proto5)
	ackBad := bad.connect(&ConnectPacket{
		ClientID:   "rm-zero",
		CleanStart: true,
		Props:      &Properties{ReceiveMaximum: &zeroRM},
	})
	bad.close()
	if ackBad.ReasonCode != ReasonProtocolError {
		t.Fatalf("expected ReasonProtocolError (0x82) for ReceiveMaximum=0, got 0x%02x", ackBad.ReasonCode)
	}

	// 2. ReceiveMaximum = 2 caps concurrent in-flight QoS 1/2 deliveries and drains FIFO on PUBACK/PUBCOMP.
	rm2 := uint16(2)
	sub := dialMQTT(t, addr, Proto5)
	defer sub.close()
	ack := sub.connect(&ConnectPacket{
		ClientID:   "rm-sub",
		CleanStart: true,
		Props:      &Properties{ReceiveMaximum: &rm2},
	})
	if ack.ReasonCode != ReasonSuccess {
		t.Fatalf("connect failed: 0x%02x", ack.ReasonCode)
	}
	sub.subscribe(1, SubOption{Filter: "flow/#", QoS: 2})

	pub := dialMQTT(t, addr, Proto5)
	defer pub.close()
	pub.connect(&ConnectPacket{ClientID: "rm-pub", CleanStart: true})

	// Publish 4 QoS 1 messages + 1 QoS 2 message = 5 total.
	for i := 0; i < 4; i++ {
		pub.send(&PublishPacket{
			Topic:    "flow/item",
			Payload:  []byte(fmt.Sprintf("m-%d", i)),
			QoS:      1,
			PacketID: uint16(i + 1),
		})
		_ = pub.mustRead(2 * time.Second) // PUBACK
	}
	pub.send(&PublishPacket{Topic: "flow/item", Payload: []byte("m-4"), QoS: 2, PacketID: 5})
	_ = pub.mustRead(2 * time.Second) // PUBREC
	pub.send(&AckPacket{Kind: PacketPubRel, PacketID: 5})
	_ = pub.mustRead(2 * time.Second) // PUBCOMP

	// Only first 2 messages must arrive immediately.
	m0 := sub.mustRead(2 * time.Second).(*PublishPacket)
	m1 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if string(m0.Payload) != "m-0" || string(m1.Payload) != "m-1" {
		t.Fatalf("expected m-0 and m-1 first, got %q and %q", m0.Payload, m1.Payload)
	}
	// 3rd message MUST be held back while 2 are inflight.
	if pkt, err := sub.read(150 * time.Millisecond); err == nil {
		t.Fatalf("ReceiveMaximum=2 violated; received 3rd packet while 2 unacked: %+v", pkt)
	}

	// QoS 0 messages MUST bypass ReceiveMaximum and deliver immediately even while window is full.
	pub.send(&PublishPacket{Topic: "flow/qos0", Payload: []byte("bypass"), QoS: 0})
	q0 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if q0.QoS != 0 || string(q0.Payload) != "bypass" {
		t.Fatalf("expected QoS 0 bypass message, got %+v", q0)
	}

	// Verify broker session has 2 inflight and 3 queued.
	svc.broker.sessionsMu.RLock()
	sess := svc.broker.sessions["rm-sub"]
	svc.broker.sessionsMu.RUnlock()
	sess.mu.Lock()
	inflightLen, queuedLen := len(sess.InflightOut), len(sess.OfflineQueue)
	sess.mu.Unlock()
	if inflightLen != 2 || queuedLen != 3 {
		t.Fatalf("expected inflight=2 queued=3, got inflight=%d queued=%d", inflightLen, queuedLen)
	}

	// Ack m-0 -> m-2 drains immediately.
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: m0.PacketID})
	m2 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if string(m2.Payload) != "m-2" {
		t.Fatalf("expected m-2 after acking m-0, got %q", m2.Payload)
	}
	if pkt, err := sub.read(100 * time.Millisecond); err == nil {
		t.Fatalf("ReceiveMaximum=2 violated after 1 ack: %+v", pkt)
	}

	// Ack m-1 -> m-3 drains immediately.
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: m1.PacketID})
	m3 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if string(m3.Payload) != "m-3" {
		t.Fatalf("expected m-3 after acking m-1, got %q", m3.Payload)
	}

	// Ack m-2 -> QoS 2 m-4 drains immediately.
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: m2.PacketID})
	m4 := sub.mustRead(2 * time.Second).(*PublishPacket)
	if string(m4.Payload) != "m-4" || m4.QoS != 2 {
		t.Fatalf("expected QoS 2 m-4 after acking m-2, got %+v", m4)
	}

	// Complete remaining acks (m-3 PUBACK, m-4 PUBREC/PUBREL/PUBCOMP).
	sub.send(&AckPacket{Kind: PacketPubAck, PacketID: m3.PacketID})
	sub.send(&AckPacket{Kind: PacketPubRec, PacketID: m4.PacketID})
	rel := sub.mustRead(2 * time.Second).(*AckPacket)
	if rel.Kind != PacketPubRel || rel.PacketID != m4.PacketID {
		t.Fatalf("expected PUBREL for m-4, got %+v", rel)
	}
	sub.send(&AckPacket{Kind: PacketPubComp, PacketID: m4.PacketID})

	waitUntil(t, 1*time.Second, "rm-sub inflight and queue drained", func() bool {
		sess.mu.Lock()
		done := len(sess.InflightOut) == 0 && len(sess.OfflineQueue) == 0
		sess.mu.Unlock()
		return done
	})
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

func TestMQTT5ConnAckOmitsMaximumQoSWhenQoS2Supported(t *testing.T) {
	_, addr := startTestBroker(t, t.TempDir(), nil)
	c := dialMQTT(t, addr, Proto5)
	defer c.close()

	ack := c.connect(&ConnectPacket{ClientID: "v5-max-qos-check", CleanStart: true})
	if ack.ReasonCode != ReasonSuccess {
		t.Fatalf("expected CONNACK success, got 0x%02x", ack.ReasonCode)
	}
	if ack.Props != nil && ack.Props.MaximumQoS != nil {
		t.Fatalf("MQTT 5.0 §3.2.2.3.4 forbids sending MaximumQoS=2 (only 0 or 1 allowed); got %d", *ack.Props.MaximumQoS)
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
