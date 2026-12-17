package smoke

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/mqtt"
)

// --- Real TCP MQTT Wire Client ---

type mqttClient struct {
	t     *testing.T
	conn  net.Conn
	br    *bufio.Reader
	proto byte
}

func dialMQTT(t *testing.T, addr string, proto byte) *mqttClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial mqtt %s: %v", addr, err)
	}
	return &mqttClient{t: t, conn: conn, br: bufio.NewReader(conn), proto: proto}
}

func (c *mqttClient) close() { _ = c.conn.Close() }

func (c *mqttClient) send(pkt mqtt.Packet) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := mqtt.WritePacket(c.conn, pkt, c.proto); err != nil {
		c.t.Fatalf("mqtt write %T: %v", pkt, err)
	}
}

func (c *mqttClient) read(timeout time.Duration) mqtt.Packet {
	c.t.Helper()
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	pkt, err := mqtt.ReadPacket(c.br, c.proto)
	if err != nil {
		c.t.Fatalf("mqtt read: %v", err)
	}
	return pkt
}

func (c *mqttClient) readOptional(timeout time.Duration) (mqtt.Packet, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return mqtt.ReadPacket(c.br, c.proto)
}

func (c *mqttClient) connect(pkt *mqtt.ConnectPacket) *mqtt.ConnAckPacket {
	c.t.Helper()
	if pkt.ProtocolName == "" {
		pkt.ProtocolName = "MQTT"
	}
	if pkt.ProtocolVersion == 0 {
		pkt.ProtocolVersion = c.proto
	}
	c.send(pkt)
	resp := c.read(3 * time.Second)
	ack, ok := resp.(*mqtt.ConnAckPacket)
	if !ok {
		c.t.Fatalf("expected CONNACK, got %T", resp)
	}
	return ack
}

func (c *mqttClient) subscribe(pid uint16, subs ...mqtt.SubOption) *mqtt.SubAckPacket {
	c.t.Helper()
	c.send(&mqtt.SubscribePacket{PacketID: pid, Subscriptions: subs})
	resp := c.read(3 * time.Second)
	ack, ok := resp.(*mqtt.SubAckPacket)
	if !ok {
		c.t.Fatalf("expected SUBACK, got %T", resp)
	}
	return ack
}

func TestSmokeMQTT(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "mqtt", map[string]any{
		"username":         "",
		"password":         "",
		"max_message_ring": 500,
		"persist_retained": true,
		"sys_interval_sec": 0,
	})

	t.Run("protocol/v311_v5_wildcards_shared", func(t *testing.T) {
		sub3 := dialMQTT(t, addr, mqtt.Proto311)
		defer sub3.close()
		if ack := sub3.connect(&mqtt.ConnectPacket{ClientID: "smoke-sub3", CleanStart: true, KeepAlive: 30}); ack.ReasonCode != mqtt.V3ConnAccepted {
			t.Fatalf("v3.1.1 CONNACK failed: %d", ack.ReasonCode)
		}
		sub3.subscribe(1, mqtt.SubOption{Filter: "plant/+/temp", QoS: 0})

		sub5 := dialMQTT(t, addr, mqtt.Proto5)
		defer sub5.close()
		if ack := sub5.connect(&mqtt.ConnectPacket{ClientID: "smoke-sub5", CleanStart: true, KeepAlive: 30}); ack.ReasonCode != mqtt.ReasonSuccess {
			t.Fatalf("v5.0 CONNACK failed: %d", ack.ReasonCode)
		}
		sub5.subscribe(1, mqtt.SubOption{Filter: "plant/#", QoS: 0})

		pub := dialMQTT(t, addr, mqtt.Proto5)
		defer pub.close()
		pub.connect(&mqtt.ConnectPacket{ClientID: "smoke-pub", CleanStart: true, KeepAlive: 30})
		pub.send(&mqtt.PublishPacket{Topic: "plant/line-1/temp", Payload: []byte("72.5"), QoS: 0})

		m3 := sub3.read(2 * time.Second).(*mqtt.PublishPacket)
		m5 := sub5.read(2 * time.Second).(*mqtt.PublishPacket)
		if string(m3.Payload) != "72.5" || string(m5.Payload) != "72.5" {
			t.Fatalf("wildcard delivery mismatch: v3=%q v5=%q", m3.Payload, m5.Payload)
		}

		// $share/ shared subscription round-robin across 2 workers
		w1 := dialMQTT(t, addr, mqtt.Proto5)
		defer w1.close()
		w1.connect(&mqtt.ConnectPacket{ClientID: "smoke-w1", CleanStart: true})
		w1.subscribe(1, mqtt.SubOption{Filter: "$share/pool/jobs/+", QoS: 0})

		w2 := dialMQTT(t, addr, mqtt.Proto5)
		defer w2.close()
		w2.connect(&mqtt.ConnectPacket{ClientID: "smoke-w2", CleanStart: true})
		w2.subscribe(1, mqtt.SubOption{Filter: "$share/pool/jobs/+", QoS: 0})

		for i := 0; i < 4; i++ {
			pub.send(&mqtt.PublishPacket{Topic: "jobs/build", Payload: []byte(fmt.Sprintf("j-%d", i)), QoS: 0})
		}
		for i := 0; i < 2; i++ {
			_ = w1.read(2 * time.Second).(*mqtt.PublishPacket)
			_ = w2.read(2 * time.Second).(*mqtt.PublishPacket)
		}
	})

	t.Run("protocol/qos_0_1_2", func(t *testing.T) {
		sub := dialMQTT(t, addr, mqtt.Proto5)
		defer sub.close()
		sub.connect(&mqtt.ConnectPacket{ClientID: "smoke-qos-sub", CleanStart: true})
		sub.subscribe(1, mqtt.SubOption{Filter: "qos/#", QoS: 2})

		pub := dialMQTT(t, addr, mqtt.Proto5)
		defer pub.close()
		pub.connect(&mqtt.ConnectPacket{ClientID: "smoke-qos-pub", CleanStart: true})

		// QoS 0
		pub.send(&mqtt.PublishPacket{Topic: "qos/0", Payload: []byte("m0"), QoS: 0})
		p0 := sub.read(2 * time.Second).(*mqtt.PublishPacket)
		if p0.QoS != 0 || string(p0.Payload) != "m0" {
			t.Fatalf("QoS 0 mismatch: %+v", p0)
		}

		// QoS 1
		pub.send(&mqtt.PublishPacket{Topic: "qos/1", Payload: []byte("m1"), QoS: 1, PacketID: 11})
		pa := pub.read(2 * time.Second).(*mqtt.AckPacket)
		if pa.Kind != mqtt.PacketPubAck || pa.PacketID != 11 {
			t.Fatalf("expected PUBACK 11, got %+v", pa)
		}
		p1 := sub.read(2 * time.Second).(*mqtt.PublishPacket)
		if p1.QoS != 1 || string(p1.Payload) != "m1" {
			t.Fatalf("QoS 1 delivery mismatch: %+v", p1)
		}
		sub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: p1.PacketID})

		// QoS 2 full 4-step handshake (PUBLISH -> PUBREC -> PUBREL -> PUBCOMP)
		pub.send(&mqtt.PublishPacket{Topic: "qos/2", Payload: []byte("m2"), QoS: 2, PacketID: 22})
		rec := pub.read(2 * time.Second).(*mqtt.AckPacket)
		if rec.Kind != mqtt.PacketPubRec || rec.PacketID != 22 {
			t.Fatalf("expected PUBREC 22, got %+v", rec)
		}
		pub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubRel, PacketID: 22})
		comp := pub.read(2 * time.Second).(*mqtt.AckPacket)
		if comp.Kind != mqtt.PacketPubComp || comp.PacketID != 22 {
			t.Fatalf("expected PUBCOMP 22, got %+v", comp)
		}

		p2 := sub.read(2 * time.Second).(*mqtt.PublishPacket)
		if p2.QoS != 2 || string(p2.Payload) != "m2" {
			t.Fatalf("QoS 2 delivery mismatch: %+v", p2)
		}
		sub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubRec, PacketID: p2.PacketID})
		sRel := sub.read(2 * time.Second).(*mqtt.AckPacket)
		if sRel.Kind != mqtt.PacketPubRel || sRel.PacketID != p2.PacketID {
			t.Fatalf("expected subscriber PUBREL %d, got %+v", p2.PacketID, sRel)
		}
		sub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubComp, PacketID: p2.PacketID})
	})

	t.Run("protocol/retained_lwt_persistent_session", func(t *testing.T) {
		// Retained message
		pub := dialMQTT(t, addr, mqtt.Proto311)
		defer pub.close()
		pub.connect(&mqtt.ConnectPacket{ClientID: "smoke-ret-pub", CleanStart: true})
		pub.send(&mqtt.PublishPacket{Topic: "device/gw-1/state", Payload: []byte("online"), QoS: 1, Retain: true, PacketID: 1})
		_ = pub.read(2 * time.Second) // PUBACK

		rSub := dialMQTT(t, addr, mqtt.Proto311)
		defer rSub.close()
		rSub.connect(&mqtt.ConnectPacket{ClientID: "smoke-ret-sub", CleanStart: true})
		rSub.subscribe(1, mqtt.SubOption{Filter: "device/+/state", QoS: 1})
		retMsg := rSub.read(2 * time.Second).(*mqtt.PublishPacket)
		if retMsg.Topic != "device/gw-1/state" || string(retMsg.Payload) != "online" || !retMsg.Retain {
			t.Fatalf("retained delivery mismatch: %+v", retMsg)
		}
		rSub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: retMsg.PacketID})

		// LWT on abrupt TCP close
		watcher := dialMQTT(t, addr, mqtt.Proto311)
		defer watcher.close()
		watcher.connect(&mqtt.ConnectPacket{ClientID: "smoke-lwt-watch", CleanStart: true})
		watcher.subscribe(1, mqtt.SubOption{Filter: "lwt/#", QoS: 1})

		doomed := dialMQTT(t, addr, mqtt.Proto311)
		defer doomed.close()
		doomed.connect(&mqtt.ConnectPacket{
			ClientID:    "smoke-lwt-node",
			CleanStart:  true,
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "lwt/node-1",
			WillPayload: []byte("offline-abrupt"),
		})
		doomed.close() // abrupt TCP close without DISCONNECT

		lwt := watcher.read(2 * time.Second).(*mqtt.PublishPacket)
		if lwt.Topic != "lwt/node-1" || string(lwt.Payload) != "offline-abrupt" {
			t.Fatalf("LWT mismatch: %+v", lwt)
		}
		watcher.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: lwt.PacketID})

		// Persistent session offline queueing
		ps1 := dialMQTT(t, addr, mqtt.Proto311)
		defer ps1.close()
		if ack := ps1.connect(&mqtt.ConnectPacket{ClientID: "smoke-persist-cli", CleanStart: false}); ack.SessionPresent {
			t.Fatalf("first connect must have SessionPresent=false")
		}
		ps1.subscribe(1, mqtt.SubOption{Filter: "offline/+", QoS: 1})
		ps1.send(&mqtt.DisconnectPacket{})
		ps1.close()

		// Poll broker client state until persistent session transitions to offline.
		offlineDeadline := time.Now().Add(2 * time.Second)
		offline := false
		for time.Now().Before(offlineDeadline) {
			res := env.inspect(t, "mqtt", "clients", nil)
			for _, item := range res["clients"].([]any) {
				m := item.(map[string]any)
				if m["client_id"] == "smoke-persist-cli" && m["connected"] == false {
					offline = true
					break
				}
			}
			if offline {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !offline {
			t.Fatalf("smoke-persist-cli did not transition to offline before deadline")
		}

		pub.send(&mqtt.PublishPacket{Topic: "offline/evt", Payload: []byte("queued-while-away"), QoS: 1, PacketID: 2})
		_ = pub.read(2 * time.Second) // PUBACK

		ps2 := dialMQTT(t, addr, mqtt.Proto311)
		defer ps2.close()
		if ack := ps2.connect(&mqtt.ConnectPacket{ClientID: "smoke-persist-cli", CleanStart: false}); !ack.SessionPresent {
			t.Fatalf("reconnect must have SessionPresent=true")
		}
		qMsg := ps2.read(2 * time.Second).(*mqtt.PublishPacket)
		if qMsg.Topic != "offline/evt" || string(qMsg.Payload) != "queued-while-away" {
			t.Fatalf("offline queued message mismatch: %+v", qMsg)
		}
		ps2.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: qMsg.PacketID})
	})

	t.Run("protocol/websocket_upgrade_and_pubsub", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
		if err != nil {
			t.Fatalf("dial ws %s: %v", addr, err)
		}
		defer conn.Close()

		wsKey := "dGhlIHNhbXBsZSBub25jZQ=="
		upgrade := "GET /mqtt HTTP/1.1\r\n" +
			"Host: " + addr + "\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Key: " + wsKey + "\r\n" +
			"Sec-WebSocket-Version: 13\r\n" +
			"Sec-WebSocket-Protocol: mqtt\r\n\r\n"
		if _, err := io.WriteString(conn, upgrade); err != nil {
			t.Fatalf("write ws upgrade: %v", err)
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("read ws response: %v", err)
		}
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("expected 101 Switching Protocols, got %d", resp.StatusCode)
		}
		h := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		if got := resp.Header.Get("Sec-WebSocket-Accept"); got != base64.StdEncoding.EncodeToString(h[:]) {
			t.Fatalf("Sec-WebSocket-Accept mismatch: %q", got)
		}

		writeWS := func(payload []byte) {
			mask := [4]byte{0x11, 0x22, 0x33, 0x44}
			var frame []byte
			frame = append(frame, 0x82) // FIN + Binary
			if len(payload) < 126 {
				frame = append(frame, 0x80|byte(len(payload)))
			} else {
				frame = append(frame, 0x80|126, byte(len(payload)>>8), byte(len(payload)))
			}
			frame = append(frame, mask[:]...)
			for i, b := range payload {
				frame = append(frame, b^mask[i&3])
			}
			if _, err := conn.Write(frame); err != nil {
				t.Fatalf("write ws frame: %v", err)
			}
		}
		readWS := func() []byte {
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			var hdr [2]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				t.Fatalf("read ws hdr: %v", err)
			}
			plen := int(hdr[1] & 0x7F)
			if plen == 126 {
				var ext [2]byte
				if _, err := io.ReadFull(br, ext[:]); err != nil {
					t.Fatalf("read ws ext len: %v", err)
				}
				plen = int(binary.BigEndian.Uint16(ext[:]))
			}
			out := make([]byte, plen)
			if _, err := io.ReadFull(br, out); err != nil {
				t.Fatalf("read ws payload: %v", err)
			}
			return out
		}

		connRaw, err := mqtt.EncodePacket(&mqtt.ConnectPacket{ClientID: "smoke-ws", CleanStart: true, ProtocolVersion: mqtt.Proto311}, mqtt.Proto311)
		if err != nil {
			t.Fatalf("encode ws CONNECT: %v", err)
		}
		writeWS(connRaw)
		ackPkt, err := mqtt.ReadPacket(bufio.NewReader(bytes.NewReader(readWS())), mqtt.Proto311)
		if err != nil || ackPkt.(*mqtt.ConnAckPacket).ReasonCode != mqtt.V3ConnAccepted {
			t.Fatalf("ws CONNACK failed: %+v err=%v", ackPkt, err)
		}

		subRaw, err := mqtt.EncodePacket(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.SubOption{{Filter: "ws/smoke", QoS: 0}}}, mqtt.Proto311)
		if err != nil {
			t.Fatalf("encode ws SUBSCRIBE: %v", err)
		}
		writeWS(subRaw)
		_ = readWS() // SUBACK

		pubRaw, err := mqtt.EncodePacket(&mqtt.PublishPacket{Topic: "ws/smoke", Payload: []byte("ws-ok"), QoS: 0}, mqtt.Proto311)
		if err != nil {
			t.Fatalf("encode ws PUBLISH: %v", err)
		}
		writeWS(pubRaw)
		gotPkt, err := mqtt.ReadPacket(bufio.NewReader(bytes.NewReader(readWS())), mqtt.Proto311)
		if err != nil || string(gotPkt.(*mqtt.PublishPacket).Payload) != "ws-ok" {
			t.Fatalf("ws publish delivery failed: %+v err=%v", gotPkt, err)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "mqtt", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["published"].(float64)) < 5 {
			t.Fatalf("mqtt seed_demo unexpected: %+v", seed)
		}

		pub := env.inspect(t, "mqtt", "publish", map[string]any{
			"topic":   "smoke/insp/status",
			"payload": `{"ok":true}`,
			"qos":     1,
			"retain":  true,
		})
		if pub["status"] != "published" {
			t.Fatalf("mqtt inspector publish unexpected: %+v", pub)
		}

		msgs := env.inspect(t, "mqtt", "messages", map[string]any{
			"since_seq":    0,
			"topic_filter": "smoke/insp/#",
			"limit":        20,
		})
		if len(msgs["messages"].([]any)) < 1 {
			t.Fatalf("mqtt inspector messages unexpected: %+v", msgs)
		}

		ret := env.inspect(t, "mqtt", "retained", map[string]any{"filter": "smoke/insp/#"})
		if int(ret["total"].(float64)) != 1 {
			t.Fatalf("mqtt inspector retained unexpected: %+v", ret)
		}

		live := dialMQTT(t, addr, mqtt.Proto311)
		defer live.close()
		live.connect(&mqtt.ConnectPacket{ClientID: "smoke-insp-cli", CleanStart: true})
		clients := env.inspect(t, "mqtt", "clients", nil)
		if int(clients["connected"].(float64)) < 1 {
			t.Fatalf("mqtt inspector clients unexpected: %+v", clients)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		addr = env.restartService(t, "mqtt")

		sub := dialMQTT(t, addr, mqtt.Proto311)
		defer sub.close()
		sub.connect(&mqtt.ConnectPacket{ClientID: "smoke-after-restart", CleanStart: true})
		sub.subscribe(1, mqtt.SubOption{Filter: "device/gw-1/state", QoS: 1})

		msg := sub.read(2 * time.Second).(*mqtt.PublishPacket)
		if msg.Topic != "device/gw-1/state" || string(msg.Payload) != "online" || !msg.Retain {
			t.Fatalf("retained message lost across restart: %+v", msg)
		}
		sub.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: msg.PacketID})
	})

	t.Run("persistence/sessions_will_delay_and_flow_control", func(t *testing.T) {
		// 1. Create a v5 persistent session, subscribe, disconnect, queue an offline message, then restart MQTT.
		exp300 := uint32(300)
		ps1 := dialMQTT(t, addr, mqtt.Proto5)
		if ack := ps1.connect(&mqtt.ConnectPacket{
			ClientID:   "smoke-v5-persist",
			CleanStart: false,
			Props:      &mqtt.Properties{SessionExpiryInterval: &exp300},
		}); ack.SessionPresent {
			t.Fatalf("expected SessionPresent=false on initial v5 connect")
		}
		ps1.subscribe(1, mqtt.SubOption{Filter: "smoke/persist/+", QoS: 1})
		ps1.send(&mqtt.DisconnectPacket{})
		ps1.close()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			res := env.inspect(t, "mqtt", "clients", nil)
			offline := false
			for _, item := range res["clients"].([]any) {
				m := item.(map[string]any)
				if m["client_id"] == "smoke-v5-persist" && m["connected"] == false {
					offline = true
					break
				}
			}
			if offline {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		pub := dialMQTT(t, addr, mqtt.Proto5)
		pub.connect(&mqtt.ConnectPacket{ClientID: "smoke-persist-pub1", CleanStart: true})
		pub.send(&mqtt.PublishPacket{Topic: "smoke/persist/before", Payload: []byte("pre-restart"), QoS: 1, PacketID: 1})
		_ = pub.read(2 * time.Second) // PUBACK
		pub.send(&mqtt.DisconnectPacket{})
		pub.close()

		// Restart service -> sessions.json must restore subscription & offline queue.
		addr = env.restartService(t, "mqtt")

		// Publish BEFORE client reconnects -> restored router subscription must queue it immediately.
		pub2 := dialMQTT(t, addr, mqtt.Proto5)
		defer pub2.close()
		pub2.connect(&mqtt.ConnectPacket{ClientID: "smoke-persist-pub2", CleanStart: true})
		pub2.send(&mqtt.PublishPacket{Topic: "smoke/persist/after", Payload: []byte("post-restart"), QoS: 1, PacketID: 1})
		_ = pub2.read(2 * time.Second) // PUBACK

		// Reconnect with ReceiveMaximum=1 -> verify SessionPresent=true and gated 1-by-1 delivery!
		rm1 := uint16(1)
		ps2 := dialMQTT(t, addr, mqtt.Proto5)
		defer ps2.close()
		if ack := ps2.connect(&mqtt.ConnectPacket{
			ClientID:   "smoke-v5-persist",
			CleanStart: false,
			Props: &mqtt.Properties{
				SessionExpiryInterval: &exp300,
				ReceiveMaximum:        &rm1,
			},
		}); !ack.SessionPresent {
			t.Fatalf("expected SessionPresent=true after restart")
		}
		first := ps2.read(2 * time.Second).(*mqtt.PublishPacket)
		if first.Topic != "smoke/persist/before" || string(first.Payload) != "pre-restart" {
			t.Fatalf("unexpected first restored message: %+v", first)
		}
		if pkt, err := ps2.readOptional(150 * time.Millisecond); err == nil {
			t.Fatalf("ReceiveMaximum=1 violated during session replay: %+v", pkt)
		}
		ps2.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: first.PacketID})

		second := ps2.read(2 * time.Second).(*mqtt.PublishPacket)
		if second.Topic != "smoke/persist/after" || string(second.Payload) != "post-restart" {
			t.Fatalf("unexpected second restored message: %+v", second)
		}
		ps2.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: second.PacketID})

		// 2. MQTT 5.0 WillDelayInterval: fires after delay on abrupt disconnect.
		watcher := dialMQTT(t, addr, mqtt.Proto5)
		defer watcher.close()
		watcher.connect(&mqtt.ConnectPacket{ClientID: "smoke-wd-watch", CleanStart: true})
		watcher.subscribe(1, mqtt.SubOption{Filter: "smoke/wdelay/#", QoS: 1})

		willDelay := uint32(1)
		wd := dialMQTT(t, addr, mqtt.Proto5)
		wd.connect(&mqtt.ConnectPacket{
			ClientID:    "smoke-wd-cli",
			CleanStart:  false,
			Props:       &mqtt.Properties{SessionExpiryInterval: &exp300},
			WillFlag:    true,
			WillQoS:     1,
			WillTopic:   "smoke/wdelay/gone",
			WillPayload: []byte("delayed-lwt"),
			WillProps:   &mqtt.Properties{WillDelayInterval: &willDelay},
		})
		wd.close()

		if pkt, err := watcher.readOptional(300 * time.Millisecond); err == nil {
			t.Fatalf("WillDelayInterval=1s fired too early: %+v", pkt)
		}
		lwt := watcher.read(2 * time.Second).(*mqtt.PublishPacket)
		if lwt.Topic != "smoke/wdelay/gone" || string(lwt.Payload) != "delayed-lwt" {
			t.Fatalf("unexpected delayed LWT: %+v", lwt)
		}
		watcher.send(&mqtt.AckPacket{Kind: mqtt.PacketPubAck, PacketID: lwt.PacketID})
	})
}
