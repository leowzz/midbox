package rabbitmq

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// --- Minimal Pure-Stdlib AMQP 0-9-1 Test Client ---

type testAMQPClient struct {
	t        *testing.T
	conn     net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	frameMax uint32
}

func dialAMQPRaw(addr string) (*testAMQPClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, err
	}
	return &testAMQPClient{
		conn:     conn,
		r:        bufio.NewReaderSize(conn, 64*1024),
		w:        bufio.NewWriterSize(conn, 64*1024),
		frameMax: DefaultFrameMax,
	}, nil
}

func (c *testAMQPClient) close() { _ = c.conn.Close() }

func (c *testAMQPClient) writeFrame(fType byte, ch uint16, payload []byte) error {
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.w.Write(EncodeFrame(fType, ch, payload)); err != nil {
		return err
	}
	return c.w.Flush()
}

func (c *testAMQPClient) readFrame(timeout time.Duration) (Frame, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return ReadFrame(c.r, HardMaxFrameBytes)
}

func (c *testAMQPClient) readMethod(timeout time.Duration) (uint16, uint16, uint16, *Reader, error) {
	for {
		f, err := c.readFrame(timeout)
		if err != nil {
			return 0, 0, 0, nil, err
		}
		if f.Type == FrameHeartbeat {
			continue
		}
		if f.Type != FrameMethod {
			return f.Channel, 0, 0, nil, fmt.Errorf("expected method frame, got type %d", f.Type)
		}
		rd := NewReader(f.Payload)
		cls, err := rd.U16()
		if err != nil {
			return f.Channel, 0, 0, nil, err
		}
		meth, err := rd.U16()
		if err != nil {
			return f.Channel, cls, 0, nil, err
		}
		return f.Channel, cls, meth, rd, nil
	}
}

func (c *testAMQPClient) readContent(timeout time.Duration) (BasicProperties, []byte, error) {
	hdrFrame, err := c.readFrame(timeout)
	if err != nil {
		return BasicProperties{}, nil, err
	}
	if hdrFrame.Type != FrameHeader {
		return BasicProperties{}, nil, fmt.Errorf("expected header frame, got type %d", hdrFrame.Type)
	}
	_, bodySize, props, err := DecodeHeaderPayload(hdrFrame.Payload)
	if err != nil {
		return BasicProperties{}, nil, err
	}
	body := make([]byte, 0, bodySize)
	for uint64(len(body)) < bodySize {
		bf, err := c.readFrame(timeout)
		if err != nil {
			return BasicProperties{}, nil, err
		}
		if bf.Type != FrameBody {
			return BasicProperties{}, nil, fmt.Errorf("expected body frame, got type %d", bf.Type)
		}
		body = append(body, bf.Payload...)
	}
	return props, body, nil
}

func (c *testAMQPClient) handshake(mech, user, pass, vhost string, frameMax uint32, heartbeat uint16) (uint16, error) {
	if _, err := c.w.Write(ProtocolHeader[:]); err != nil {
		return 0, err
	}
	if err := c.w.Flush(); err != nil {
		return 0, err
	}

	// Expect Connection.Start
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != ClassConnection || meth != MethodConnectionStart {
		return 0, fmt.Errorf("expected Connection.Start, got (%d,%d) err=%v", cls, meth, err)
	}

	// Send Connection.Start-Ok
	var authResp []byte
	if strings.EqualFold(mech, "AMQPLAIN") {
		var aw Writer
		aw.ShortStr("LOGIN")
		_ = aw.FieldValue(user)
		aw.ShortStr("PASSWORD")
		_ = aw.FieldValue(pass)
		authResp = aw.Bytes()
	} else {
		mech = "PLAIN"
		authResp = append(append([]byte{0}, []byte(user)...), 0)
		authResp = append(authResp, []byte(pass)...)
	}
	var startOk Writer
	startOk.MethodHeader(ClassConnection, MethodConnectionStartOk)
	_ = startOk.Table(FieldTable{"product": "midbox-test-client"})
	startOk.ShortStr(mech)
	startOk.LongBytes(authResp)
	startOk.ShortStr("en_US")
	if err := c.writeFrame(FrameMethod, 0, startOk.Bytes()); err != nil {
		return 0, err
	}

	// Expect Connection.Tune or Connection.Close (on auth failure)
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		return 0, err
	}
	if cls == ClassConnection && meth == MethodConnectionClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		var closeOk Writer
		closeOk.MethodHeader(ClassConnection, MethodConnectionCloseOk)
		_ = c.writeFrame(FrameMethod, 0, closeOk.Bytes())
		return code, fmt.Errorf("connection closed: %d %s", code, txt)
	}
	if cls != ClassConnection || meth != MethodConnectionTune {
		return 0, fmt.Errorf("expected Connection.Tune, got (%d,%d)", cls, meth)
	}
	srvChanMax, _ := rd.U16()
	srvFrameMax, _ := rd.U32()
	if frameMax == 0 || frameMax > srvFrameMax {
		frameMax = srvFrameMax
	}
	c.frameMax = frameMax

	var tuneOk Writer
	tuneOk.MethodHeader(ClassConnection, MethodConnectionTuneOk)
	tuneOk.U16(srvChanMax)
	tuneOk.U32(frameMax)
	tuneOk.U16(heartbeat)
	if err := c.writeFrame(FrameMethod, 0, tuneOk.Bytes()); err != nil {
		return 0, err
	}

	// Send Connection.Open
	var openW Writer
	openW.MethodHeader(ClassConnection, MethodConnectionOpen)
	openW.ShortStr(vhost)
	openW.ShortStr("")
	openW.Bool(false)
	if err := c.writeFrame(FrameMethod, 0, openW.Bytes()); err != nil {
		return 0, err
	}

	_, cls, meth, rd, err = c.readMethod(3 * time.Second)
	if err != nil {
		return 0, err
	}
	if cls == ClassConnection && meth == MethodConnectionClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		return code, fmt.Errorf("open rejected: %d %s", code, txt)
	}
	if cls != ClassConnection || meth != MethodConnectionOpenOk {
		return 0, fmt.Errorf("expected Connection.Open-Ok, got (%d,%d)", cls, meth)
	}
	return ReplySuccess, nil
}

func (c *testAMQPClient) openChannel(ch uint16) error {
	var w Writer
	w.MethodHeader(ClassChannel, MethodChannelOpen)
	w.ShortStr("")
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	gotCh, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || gotCh != ch || cls != ClassChannel || meth != MethodChannelOpenOk {
		return fmt.Errorf("channel.open(%d) failed: got (%d,%d,%d) err=%v", ch, gotCh, cls, meth, err)
	}
	return nil
}

func (c *testAMQPClient) declareExchange(ch uint16, name, typ string, passive, durable, autoDelete bool) error {
	var w Writer
	w.MethodHeader(ClassExchange, MethodExchangeDeclare)
	w.U16(0)
	w.ShortStr(name)
	w.ShortStr(typ)
	w.Bits(passive, durable, autoDelete, false, false)
	_ = w.Table(nil)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		return err
	}
	if cls == ClassChannel && meth == MethodChannelClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		var okW Writer
		okW.MethodHeader(ClassChannel, MethodChannelCloseOk)
		_ = c.writeFrame(FrameMethod, ch, okW.Bytes())
		return &AMQPError{Code: code, Text: txt}
	}
	if cls != ClassExchange || meth != MethodExchangeDeclareOk {
		return fmt.Errorf("unexpected method (%d,%d)", cls, meth)
	}
	return nil
}

func (c *testAMQPClient) declareQueue(ch uint16, name string, passive, durable, exclusive, autoDelete bool, args FieldTable) (string, uint32, uint32, error) {
	var w Writer
	w.MethodHeader(ClassQueue, MethodQueueDeclare)
	w.U16(0)
	w.ShortStr(name)
	w.Bits(passive, durable, exclusive, autoDelete, false)
	_ = w.Table(args)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return "", 0, 0, err
	}
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		return "", 0, 0, err
	}
	if cls == ClassChannel && meth == MethodChannelClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		var okW Writer
		okW.MethodHeader(ClassChannel, MethodChannelCloseOk)
		_ = c.writeFrame(FrameMethod, ch, okW.Bytes())
		return "", 0, 0, &AMQPError{Code: code, Text: txt}
	}
	if cls != ClassQueue || meth != MethodQueueDeclareOk {
		return "", 0, 0, fmt.Errorf("unexpected method (%d,%d)", cls, meth)
	}
	qName, _ := rd.ShortStr()
	msgCnt, _ := rd.U32()
	consCnt, _ := rd.U32()
	return qName, msgCnt, consCnt, nil
}

func (c *testAMQPClient) bindQueue(ch uint16, queue, exchange, rk string, args FieldTable) error {
	var w Writer
	w.MethodHeader(ClassQueue, MethodQueueBind)
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(exchange)
	w.ShortStr(rk)
	w.Bool(false)
	_ = w.Table(args)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != ClassQueue || meth != MethodQueueBindOk {
		return fmt.Errorf("queue.bind failed: (%d,%d) err=%v", cls, meth, err)
	}
	return nil
}

func (c *testAMQPClient) publish(ch uint16, exchange, rk string, mandatory bool, props BasicProperties, body []byte) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicPublish)
	w.U16(0)
	w.ShortStr(exchange)
	w.ShortStr(rk)
	w.Bits(mandatory, false)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	hdr, err := EncodeHeaderPayload(uint64(len(body)), props)
	if err != nil {
		return err
	}
	if err := c.writeFrame(FrameHeader, ch, hdr); err != nil {
		return err
	}
	maxChunk := int(c.frameMax) - 8
	if maxChunk <= 0 {
		maxChunk = 4088
	}
	for off := 0; off < len(body); off += maxChunk {
		end := off + maxChunk
		if end > len(body) {
			end = len(body)
		}
		if err := c.writeFrame(FrameBody, ch, body[off:end]); err != nil {
			return err
		}
	}
	return nil
}

func (c *testAMQPClient) confirmSelect(ch uint16) error {
	var w Writer
	w.MethodHeader(ClassConfirm, MethodConfirmSelect)
	w.Bool(false)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != ClassConfirm || meth != MethodConfirmSelectOk {
		return fmt.Errorf("confirm.select failed: (%d,%d) err=%v", cls, meth, err)
	}
	return nil
}

func (c *testAMQPClient) basicQos(ch uint16, prefetch uint16, global bool) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicQos)
	w.U32(0)
	w.U16(prefetch)
	w.Bool(global)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return err
	}
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != ClassBasic || meth != MethodBasicQosOk {
		return fmt.Errorf("basic.qos failed: (%d,%d) err=%v", cls, meth, err)
	}
	return nil
}

func (c *testAMQPClient) basicConsume(ch uint16, queue, tag string, noAck bool) (string, error) {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicConsume)
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(tag)
	w.Bits(false, noAck, false, false)
	_ = w.Table(nil)
	if err := c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return "", err
	}
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil || cls != ClassBasic || meth != MethodBasicConsumeOk {
		return "", fmt.Errorf("basic.consume failed: (%d,%d) err=%v", cls, meth, err)
	}
	gotTag, _ := rd.ShortStr()
	return gotTag, nil
}

func (c *testAMQPClient) basicAck(ch uint16, dtag uint64, multiple bool) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicAck)
	w.U64(dtag)
	w.Bool(multiple)
	return c.writeFrame(FrameMethod, ch, w.Bytes())
}

func (c *testAMQPClient) basicNack(ch uint16, dtag uint64, multiple, requeue bool) error {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicNack)
	w.U64(dtag)
	w.Bits(multiple, requeue)
	return c.writeFrame(FrameMethod, ch, w.Bytes())
}

func (c *testAMQPClient) basicGet(ch uint16, queue string, noAck bool) (ok bool, dtag uint64, redelivered bool, body []byte, props BasicProperties, err error) {
	var w Writer
	w.MethodHeader(ClassBasic, MethodBasicGet)
	w.U16(0)
	w.ShortStr(queue)
	w.Bool(noAck)
	if err = c.writeFrame(FrameMethod, ch, w.Bytes()); err != nil {
		return
	}
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		return
	}
	if cls == ClassBasic && meth == MethodBasicGetEmpty {
		return false, 0, false, nil, BasicProperties{}, nil
	}
	if cls != ClassBasic || meth != MethodBasicGetOk {
		err = fmt.Errorf("unexpected basic.get reply (%d,%d)", cls, meth)
		return
	}
	dtag, _ = rd.U64()
	redelivered, _ = rd.Bool()
	_, _ = rd.ShortStr() // exchange
	_, _ = rd.ShortStr() // rk
	_, _ = rd.U32()      // msg count
	props, body, err = c.readContent(3 * time.Second)
	return true, dtag, redelivered, body, props, err
}

func startTestService(t *testing.T, dataDir string, opts map[string]any) *Service {
	t.Helper()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	}); err != nil {
		t.Fatalf("start rabbitmq service: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc
}

// --- Unit Tests ---

func TestCodecFieldTableAndProperties(t *testing.T) {
	ts := time.Unix(1700000000, 0).UTC()
	tbl := FieldTable{
		"str":   "hello-amqp",
		"i8":    int8(-12),
		"u8":    uint8(250),
		"i16":   int16(-3200),
		"u16":   uint16(64000),
		"i32":   int32(-123456),
		"u32":   uint32(3000000000),
		"i64":   int64(9876543210123),
		"f32":   float32(3.5),
		"f64":   float64(2.718281828),
		"dec":   Decimal{Scale: 2, Value: 1999},
		"bool":  true,
		"bytes": []byte{0xDE, 0xAD, 0xBE, 0xEF},
		"time":  ts,
		"void":  nil,
		"arr":   []any{"a", int32(42), true},
		"nested": FieldTable{
			"k": "v",
		},
	}

	props := BasicProperties{
		ContentType:     "application/json",
		ContentEncoding: "utf-8",
		Headers:         tbl,
		DeliveryMode:    2,
		Priority:        5,
		CorrelationID:   "corr-1",
		ReplyTo:         "reply.q",
		Expiration:      "60000",
		MessageID:       "msg-42",
		Timestamp:       1700000000,
		Type:            "order.created",
		UserID:          "guest",
		AppID:           "midbox-test",
		ClusterID:       "c1",
	}

	raw, err := EncodeHeaderPayload(1024, props)
	if err != nil {
		t.Fatalf("EncodeHeaderPayload: %v", err)
	}
	frameBytes := EncodeFrame(FrameHeader, 7, raw)
	gotFrame, err := ReadFrame(bytes.NewReader(frameBytes), DefaultFrameMax)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if gotFrame.Type != FrameHeader || gotFrame.Channel != 7 {
		t.Fatalf("frame header mismatch: %+v", gotFrame)
	}

	cls, bodySize, dec, err := DecodeHeaderPayload(gotFrame.Payload)
	if err != nil {
		t.Fatalf("DecodeHeaderPayload: %v", err)
	}
	if cls != ClassBasic || bodySize != 1024 {
		t.Fatalf("cls=%d bodySize=%d", cls, bodySize)
	}
	if dec.ContentType != props.ContentType || dec.DeliveryMode != 2 || dec.MessageID != "msg-42" || dec.ClusterID != "c1" {
		t.Fatalf("decoded props mismatch: %+v", dec)
	}
	if dec.Headers["str"] != "hello-amqp" || dec.Headers["bool"] != true || dec.Headers["void"] != nil {
		t.Fatalf("decoded headers mismatch: %+v", dec.Headers)
	}
	if !bytes.Equal(dec.Headers["bytes"].([]byte), []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
		t.Fatalf("byte array mismatch: %v", dec.Headers["bytes"])
	}
	if dec.Headers["dec"] != (Decimal{Scale: 2, Value: 1999}) {
		t.Fatalf("decimal mismatch: %v", dec.Headers["dec"])
	}
	if !dec.Headers["time"].(time.Time).Equal(ts) {
		t.Fatalf("time mismatch: %v", dec.Headers["time"])
	}
}

func TestTopicAndHeadersRouting(t *testing.T) {
	topicCases := []struct {
		pattern string
		key     string
		want    bool
	}{
		{"#", "a.b.c", true},
		{"#", "", true},
		{"order.#", "order", true},
		{"order.#", "order.created", true},
		{"order.#", "order.created.us", true},
		{"order.*", "order.created", true},
		{"order.*", "order.created.us", false},
		{"order.*", "order", false},
		{"*.orange.*", "quick.orange.rabbit", true},
		{"*.orange.*", "lazy.orange.elephant", true},
		{"*.*.rabbit", "lazy.orange.rabbit", true},
		{"lazy.#", "lazy.pink.rabbit", true},
		{"a.#.b", "a.b", true},
		{"a.#.b", "a.x.y.z.b", true},
		{"a.#.b", "a.x.y.z.c", false},
		{"#.error", "error", true},
		{"#.error", "svc.db.error", true},
		{"exact.key", "exact.key", true},
		{"exact.key", "exact.other", false},
	}
	for _, tc := range topicCases {
		if got := MatchTopicPattern(tc.pattern, tc.key); got != tc.want {
			t.Errorf("MatchTopicPattern(%q, %q) = %v, want %v", tc.pattern, tc.key, got, tc.want)
		}
	}

	// Headers all vs any
	allArgs := FieldTable{"x-match": "all", "env": "prod", "tier": int32(1)}
	if !MatchHeaders(allArgs, FieldTable{"env": "prod", "tier": int64(1), "extra": "ok"}) {
		t.Fatal("headers x-match=all should match")
	}
	if MatchHeaders(allArgs, FieldTable{"env": "prod"}) {
		t.Fatal("headers x-match=all should not match partial")
	}

	anyArgs := FieldTable{"x-match": "any", "env": "prod", "region": "eu"}
	if !MatchHeaders(anyArgs, FieldTable{"region": "eu"}) {
		t.Fatal("headers x-match=any should match when one matches")
	}
	if MatchHeaders(anyArgs, FieldTable{"env": "dev", "region": "us"}) {
		t.Fatal("headers x-match=any should not match when none match")
	}
}

func TestAMQPProtocolLifecycle(t *testing.T) {
	svc := startTestService(t, t.TempDir(), map[string]any{
		"username": "guest",
		"password": "secret",
		"vhost":    "/",
		"fsync":    "always",
	})
	addr := svc.Addr()

	// 1. Invalid protocol header -> server replies with AMQP 0-9-1 header and closes.
	t.Run("invalid_protocol_header", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, _ = conn.Write([]byte{'A', 'M', 'Q', 'P', 0, 1, 0, 0})
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var resp [8]byte
		if _, err := io.ReadFull(conn, resp[:]); err != nil {
			t.Fatalf("read version response: %v", err)
		}
		if resp != ProtocolHeader {
			t.Fatalf("got %x want %x", resp, ProtocolHeader)
		}
	})

	// 2. Permissive dev mode accepts arbitrary PLAIN/AMQPLAIN/EXTERNAL credentials and arbitrary vhosts.
	t.Run("auth_and_vhost", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		code, err := cli.handshake("PLAIN", "prod-user", "any-secret", "/prod-vhost", 0, 0)
		cli.close()
		if err != nil || code != ReplySuccess {
			t.Fatalf("expected permissive PLAIN handshake to succeed, got code=%d err=%v", code, err)
		}

		cliExt, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		codeExt, err := cliExt.handshake("EXTERNAL", "", "", "/custom", 0, 0)
		cliExt.close()
		if err != nil || codeExt != ReplySuccess {
			t.Fatalf("expected permissive EXTERNAL handshake to succeed, got code=%d err=%v", codeExt, err)
		}

		cli2, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli2.close()
		if code, err := cli2.handshake("AMQPLAIN", "any", "secret", "/", 4096, 0); err != nil || code != ReplySuccess {
			t.Fatalf("AMQPLAIN handshake failed: code=%d err=%v", code, err)
		}

		// Multi-frame large body (> 4096 bytes)
		if err := cli2.openChannel(1); err != nil {
			t.Fatal(err)
		}
		qName, _, _, err := cli2.declareQueue(1, "", false, false, true, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(qName, "amq.gen-") {
			t.Fatalf("expected auto-generated amq.gen-* name, got %q", qName)
		}
		bigPayload := bytes.Repeat([]byte("AMQP-CHUNK-"), 1200) // ~13 KB across 4 body frames
		if err := cli2.publish(1, "", qName, false, BasicProperties{ContentType: "application/octet-stream"}, bigPayload); err != nil {
			t.Fatal(err)
		}
		ok, _, _, gotBody, gotProps, err := cli2.basicGet(1, qName, true)
		if err != nil || !ok {
			t.Fatalf("basicGet large body failed: ok=%v err=%v", ok, err)
		}
		if !bytes.Equal(gotBody, bigPayload) || gotProps.ContentType != "application/octet-stream" {
			t.Fatalf("large body mismatch: len=%d want=%d ct=%q", len(gotBody), len(bigPayload), gotProps.ContentType)
		}
	})

	// 3. QoS prefetch, round-robin, Nack requeue, DLX, Confirm.Select, mandatory Return, TTL, disconnect requeue
	t.Run("qos_dlx_confirm_return_ttl_disconnect", func(t *testing.T) {
		pub, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer pub.close()
		if _, err := pub.handshake("PLAIN", "guest", "secret", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := pub.openChannel(1); err != nil {
			t.Fatal(err)
		}
		if err := pub.confirmSelect(1); err != nil {
			t.Fatal(err)
		}

		// Declare DLX + DLQ + main exchange + main queue with DLX
		if err := pub.declareExchange(1, "dlx.test", ExchangeDirect, false, true, false); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := pub.declareQueue(1, "q.dlq", false, true, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if err := pub.bindQueue(1, "q.dlq", "dlx.test", "dead", nil); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := pub.declareQueue(1, "q.work", false, true, false, false, FieldTable{
			"x-dead-letter-exchange":    "dlx.test",
			"x-dead-letter-routing-key": "dead",
		}); err != nil {
			t.Fatal(err)
		}

		// Mandatory publish to unroutable routing key -> Basic.Return(312) then Basic.Ack(1)
		if err := pub.publish(1, "amq.direct", "nobody.bound", true, BasicProperties{}, []byte("lost")); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err := pub.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicReturn {
			t.Fatalf("expected Basic.Return, got (%d,%d) err=%v", cls, meth, err)
		}
		replyCode, _ := rd.U16()
		if replyCode != ReplyNoRoute {
			t.Fatalf("expected 312 NO_ROUTE, got %d", replyCode)
		}
		_, retBody, err := pub.readContent(2 * time.Second)
		if err != nil || string(retBody) != "lost" {
			t.Fatalf("Basic.Return body mismatch: %q err=%v", retBody, err)
		}
		// Followed by publisher confirm Basic.Ack(seq=1)
		_, cls, meth, rd, err = pub.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicAck {
			t.Fatalf("expected confirm Basic.Ack, got (%d,%d) err=%v", cls, meth, err)
		}
		seq1, _ := rd.U64()
		if seq1 != 1 {
			t.Fatalf("confirm seq=%d want 1", seq1)
		}

		// Publish 2 messages to q.work and check confirms seq 2 & 3
		for i := 1; i <= 2; i++ {
			if err := pub.publish(1, "", "q.work", false, BasicProperties{DeliveryMode: 2}, []byte(fmt.Sprintf("job-%d", i))); err != nil {
				t.Fatal(err)
			}
			_, cls, meth, rd, err := pub.readMethod(2 * time.Second)
			if err != nil || cls != ClassBasic || meth != MethodBasicAck {
				t.Fatalf("expected confirm ack for job-%d: (%d,%d) err=%v", i, cls, meth, err)
			}
			seq, _ := rd.U64()
			if seq != uint64(i+1) {
				t.Fatalf("confirm seq=%d want %d", seq, i+1)
			}
		}

		// Consumer with prefetch=1 receives job-1 only until ack/nack
		cons, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cons.handshake("PLAIN", "guest", "secret", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := cons.openChannel(1); err != nil {
			t.Fatal(err)
		}
		if err := cons.basicQos(1, 1, false); err != nil {
			t.Fatal(err)
		}
		if _, err := cons.basicConsume(1, "q.work", "worker-1", false); err != nil {
			t.Fatal(err)
		}

		// Receive job-1
		_, cls, meth, rd, err = cons.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
			t.Fatalf("expected Basic.Deliver, got (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		dtag1, _ := rd.U64()
		redel1, _ := rd.Bool()
		_, body1, err := cons.readContent(2 * time.Second)
		if err != nil || string(body1) != "job-1" || redel1 {
			t.Fatalf("job-1 mismatch: body=%q redel=%v err=%v", body1, redel1, err)
		}

		// Because prefetch=1, job-2 must NOT arrive yet.
		if _, err := cons.readFrame(120 * time.Millisecond); err == nil {
			t.Fatal("expected prefetch=1 to block second delivery before ack")
		}

		// Nack job-1 with requeue=true -> job-1 redelivered with redelivered=true
		if err := cons.basicNack(1, dtag1, false, true); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err = cons.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
			t.Fatalf("expected redelivered job-1, got (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		dtag2, _ := rd.U64()
		redel2, _ := rd.Bool()
		_, body2, err := cons.readContent(2 * time.Second)
		if err != nil || string(body2) != "job-1" || !redel2 {
			t.Fatalf("expected job-1 redelivered=true, got body=%q redel=%v", body2, redel2)
		}

		// Nack job-1 with requeue=false -> goes to DLQ, and job-2 is now delivered!
		if err := cons.basicNack(1, dtag2, false, false); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err = cons.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
			t.Fatalf("expected job-2 delivery, got (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		_, _ = rd.U64()
		_, body3, err := cons.readContent(2 * time.Second)
		if err != nil || string(body3) != "job-2" {
			t.Fatalf("expected job-2, got %q err=%v", body3, err)
		}

		// Verify job-1 landed in q.dlq with x-death header
		ok, _, _, dlqBody, dlqProps, err := pub.basicGet(1, "q.dlq", true)
		if err != nil || !ok || string(dlqBody) != "job-1" {
			t.Fatalf("DLQ check failed: ok=%v body=%q err=%v", ok, dlqBody, err)
		}
		if dlqProps.Headers["x-first-death-reason"] != "rejected" {
			t.Fatalf("expected x-first-death-reason=rejected, got %+v", dlqProps.Headers)
		}

		// Disconnect cons WITHOUT acking job-2 -> job-2 must be requeued!
		cons.close()
		deadline := time.Now().Add(2 * time.Second)
		var requeued bool
		for time.Now().Before(deadline) {
			ok, _, redel, b, _, err := pub.basicGet(1, "q.work", true)
			if err != nil {
				t.Fatal(err)
			}
			if ok && string(b) == "job-2" && redel {
				requeued = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !requeued {
			t.Fatal("expected unacked job-2 to be requeued on consumer disconnect")
		}

		// Per-message TTL expiration routes to DLQ
		if err := pub.publish(1, "", "q.work", false, BasicProperties{Expiration: "40"}, []byte("ttl-msg")); err != nil {
			t.Fatal(err)
		}
		_, _, _, _, _ = pub.readMethod(2 * time.Second) // confirm ack
		time.Sleep(80 * time.Millisecond)
		ok, _, _, _, _, err = pub.basicGet(1, "q.work", true)
		if err != nil || ok {
			t.Fatalf("expected ttl-msg to expire from q.work, ok=%v err=%v", ok, err)
		}
		ok, _, _, expBody, expProps, err := pub.basicGet(1, "q.dlq", true)
		if err != nil || !ok || string(expBody) != "ttl-msg" {
			t.Fatalf("expected expired ttl-msg in q.dlq, ok=%v body=%q err=%v", ok, expBody, err)
		}
		if expProps.Headers["x-first-death-reason"] != "expired" {
			t.Fatalf("expected x-first-death-reason=expired, got %+v", expProps.Headers)
		}
	})
}

func TestPersistenceAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "rabbit-data")

	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), core.StartOptions{
		Project: "p",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{"username": "guest", "password": "guest", "fsync": "always"},
	}); err != nil {
		t.Fatal(err)
	}

	cli, err := dialAMQPRaw(svc1.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := cli.openChannel(1); err != nil {
		t.Fatal(err)
	}
	if err := cli.declareExchange(1, "persist.topic", ExchangeTopic, false, true, false); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cli.declareQueue(1, "persist.q", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := cli.bindQueue(1, "persist.q", "persist.topic", "events.#", nil); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if err := cli.publish(1, "persist.topic", "events.created", false, BasicProperties{
			ContentType:  "application/json",
			DeliveryMode: 2,
			Headers:      FieldTable{"seq": int32(i)},
		}, []byte(fmt.Sprintf(`{"n":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	// Consume #1 with auto-ack so only #2 and #3 should survive restart.
	ok, _, _, b1, _, err := cli.basicGet(1, "persist.q", true)
	if err != nil || !ok || string(b1) != `{"n":1}` {
		t.Fatalf("get #1 failed: ok=%v body=%q err=%v", ok, b1, err)
	}
	cli.close()

	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Restart on the same DataDir
	svc2 := startTestService(t, dir, map[string]any{"username": "guest", "password": "guest", "fsync": "everysec"})
	cli2, err := dialAMQPRaw(svc2.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli2.close()
	if _, err := cli2.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := cli2.openChannel(1); err != nil {
		t.Fatal(err)
	}
	// Verify passive exchange & queue still exist with 2 messages
	if err := cli2.declareExchange(1, "persist.topic", ExchangeTopic, true, true, false); err != nil {
		t.Fatalf("durable exchange lost after restart: %v", err)
	}
	_, cnt, _, err := cli2.declareQueue(1, "persist.q", true, true, false, false, nil)
	if err != nil || cnt != 2 {
		t.Fatalf("durable queue after restart: cnt=%d err=%v", cnt, err)
	}
	ok, _, _, b2, _, err := cli2.basicGet(1, "persist.q", true)
	if err != nil || !ok || string(b2) != `{"n":2}` {
		t.Fatalf("expected #2 after restart, got ok=%v body=%q err=%v", ok, b2, err)
	}
	ok, _, _, b3, _, err := cli2.basicGet(1, "persist.q", true)
	if err != nil || !ok || string(b3) != `{"n":3}` {
		t.Fatalf("expected #3 after restart, got ok=%v body=%q err=%v", ok, b3, err)
	}
}

func TestAMQPEdgeCases(t *testing.T) {
	svc := startTestService(t, t.TempDir(), map[string]any{
		"username": "guest",
		"password": "guest",
		"fsync":    "no",
	})
	addr := svc.Addr()

	// 1. Round-robin across 2 consumers + Ack(multiple=true) + Recover
	t.Run("round_robin_multiple_ack_recover", func(t *testing.T) {
		c1, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c1.close()
		if _, err := c1.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := c1.openChannel(1); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := c1.declareQueue(1, "rr.q", false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}

		c2, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c2.close()
		if _, err := c2.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := c2.openChannel(1); err != nil {
			t.Fatal(err)
		}

		if _, err := c1.basicConsume(1, "rr.q", "c1", false); err != nil {
			t.Fatal(err)
		}
		if _, err := c2.basicConsume(1, "rr.q", "c2", false); err != nil {
			t.Fatal(err)
		}

		pub, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer pub.close()
		if _, err := pub.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := pub.openChannel(1); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 4; i++ {
			if err := pub.publish(1, "", "rr.q", false, BasicProperties{}, []byte(fmt.Sprintf("m%d", i))); err != nil {
				t.Fatal(err)
			}
		}

		// c1 gets m1, m3; c2 gets m2, m4
		var c1Tags, c2Tags []uint64
		for i := 0; i < 2; i++ {
			_, cls, meth, rd, err := c1.readMethod(2 * time.Second)
			if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
				t.Fatalf("c1 deliver %d: (%d,%d) %v", i, cls, meth, err)
			}
			_, _ = rd.ShortStr()
			tag, _ := rd.U64()
			c1Tags = append(c1Tags, tag)
			if _, _, err := c1.readContent(2 * time.Second); err != nil {
				t.Fatal(err)
			}

			_, cls, meth, rd, err = c2.readMethod(2 * time.Second)
			if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
				t.Fatalf("c2 deliver %d: (%d,%d) %v", i, cls, meth, err)
			}
			_, _ = rd.ShortStr()
			tag2, _ := rd.U64()
			c2Tags = append(c2Tags, tag2)
			if _, _, err := c2.readContent(2 * time.Second); err != nil {
				t.Fatal(err)
			}
		}
		// Ack multiple on c1 (acks both tags at once)
		if err := c1.basicAck(1, c1Tags[1], true); err != nil {
			t.Fatal(err)
		}
		// Recover on c2 -> requeues c2's 2 unacked messages
		var recW Writer
		recW.MethodHeader(ClassBasic, MethodBasicRecover)
		recW.Bool(true)
		if err := c2.writeFrame(FrameMethod, 1, recW.Bytes()); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, _, err := c2.readMethod(2 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicRecoverOk {
			t.Fatalf("expected Basic.Recover-Ok, got (%d,%d) err=%v", cls, meth, err)
		}
		// Clean up remaining deliveries by cancelling and purging
		_ = c1.basicAck(1, c2Tags[1], false) // intentionally ignored on c1
	})

	// 2. Channel errors (404 NOT_FOUND & 406 PRECONDITION_FAILED) + reopen channel + headers exchange
	t.Run("channel_errors_and_headers_exchange", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.close()
		if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := cli.openChannel(1); err != nil {
			t.Fatal(err)
		}

		// Passive declare non-existent queue -> 404 NOT_FOUND
		_, _, _, err = cli.declareQueue(1, "no.such.queue", true, false, false, false, nil)
		var amqpErr *AMQPError
		if err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("expected 404 NOT_FOUND, got %v", err)
		}
		_ = amqpErr

		// Reopen channel 1 after Channel.Close-Ok
		if err := cli.openChannel(1); err != nil {
			t.Fatalf("reopen channel 1 after channel error: %v", err)
		}

		// Declare durable exchange then redeclare non-durable -> 406 PRECONDITION_FAILED
		if err := cli.declareExchange(1, "hdr.ex", ExchangeHeaders, false, true, false); err != nil {
			t.Fatal(err)
		}
		if err := cli.declareExchange(1, "hdr.ex", ExchangeHeaders, false, false, false); err == nil || !strings.Contains(err.Error(), "406") {
			t.Fatalf("expected 406 PRECONDITION_FAILED, got %v", err)
		}

		// Reopen channel 1 and test headers exchange routing (all & any)
		if err := cli.openChannel(1); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := cli.declareQueue(1, "hdr.all", false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := cli.declareQueue(1, "hdr.any", false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if err := cli.bindQueue(1, "hdr.all", "hdr.ex", "", FieldTable{"x-match": "all", "a": "1", "b": "2"}); err != nil {
			t.Fatal(err)
		}
		if err := cli.bindQueue(1, "hdr.any", "hdr.ex", "", FieldTable{"x-match": "any", "a": "1", "b": "2"}); err != nil {
			t.Fatal(err)
		}
		if err := cli.publish(1, "hdr.ex", "", false, BasicProperties{Headers: FieldTable{"a": "1"}}, []byte("only-a")); err != nil {
			t.Fatal(err)
		}
		okAll, _, _, _, _, err := cli.basicGet(1, "hdr.all", true)
		if err != nil || okAll {
			t.Fatalf("hdr.all should not match partial headers: ok=%v err=%v", okAll, err)
		}
		okAny, _, _, bodyAny, _, err := cli.basicGet(1, "hdr.any", true)
		if err != nil || !okAny || string(bodyAny) != "only-a" {
			t.Fatalf("hdr.any should match: ok=%v body=%q err=%v", okAny, bodyAny, err)
		}
	})

	// 3. Server heartbeat emission when negotiated with heartbeat=1s
	t.Run("heartbeat_frame", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.close()
		if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 1); err != nil {
			t.Fatal(err)
		}
		f, err := cli.readFrame(2500 * time.Millisecond)
		if err != nil || f.Type != FrameHeartbeat {
			t.Fatalf("expected FrameHeartbeat from server, got type=%d err=%v", f.Type, err)
		}
	})
}

func TestMalformedAndNestedFrames(t *testing.T) {
	// 1. Deeply nested AMQP field arrays (> maxFieldNestingDepth) rejected without stack overflow.
	var payload []byte
	for i := 0; i < maxFieldNestingDepth+5; i++ {
		var w Writer
		w.U8('A')
		w.LongBytes(payload)
		payload = w.Bytes()
	}
	var root Writer
	root.ShortStr("deep")
	root.b = append(root.b, payload...)
	var tableBuf Writer
	tableBuf.LongBytes(root.Bytes())
	if _, err := NewReader(tableBuf.Bytes()).Table(); err == nil {
		t.Fatal("expected deeply nested field table to fail decoding")
	}

	svc := startTestService(t, t.TempDir(), map[string]any{"username": "guest", "password": "guest", "fsync": "no"})
	addr := svc.Addr()

	// 2. Method interleaved while Basic.Publish awaits Header -> 505 UNEXPECTED_FRAME
	t.Run("interleaved_method_during_publish", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.close()
		if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := cli.openChannel(1); err != nil {
			t.Fatal(err)
		}
		var pubW Writer
		pubW.MethodHeader(ClassBasic, MethodBasicPublish)
		pubW.U16(0)
		pubW.ShortStr("")
		pubW.ShortStr("q")
		pubW.Bits(false, false)
		if err := cli.writeFrame(FrameMethod, 1, pubW.Bytes()); err != nil {
			t.Fatal(err)
		}
		// Send Queue.Declare instead of FrameHeader
		var qW Writer
		qW.MethodHeader(ClassQueue, MethodQueueDeclare)
		qW.U16(0)
		qW.ShortStr("q")
		qW.Bits(false, false, false, false, false)
		_ = qW.Table(nil)
		if err := cli.writeFrame(FrameMethod, 1, qW.Bytes()); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err := cli.readMethod(2 * time.Second)
		if err != nil || cls != ClassConnection || meth != MethodConnectionClose {
			t.Fatalf("expected Connection.Close, got (%d,%d) err=%v", cls, meth, err)
		}
		code, _ := rd.U16()
		if code != ReplyUnexpectedFrame {
			t.Fatalf("expected 505 UNEXPECTED_FRAME, got %d", code)
		}
	})

	// 3. Header frame on unopened channel -> 504 CHANNEL_ERROR; wrong classID -> 505 UNEXPECTED_FRAME
	t.Run("header_unopened_channel_and_bad_class", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.close()
		if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		hdr, _ := EncodeHeaderPayload(0, BasicProperties{})
		if err := cli.writeFrame(FrameHeader, 9, hdr); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err := cli.readMethod(2 * time.Second)
		if err != nil || cls != ClassConnection || meth != MethodConnectionClose {
			t.Fatalf("expected Connection.Close, got (%d,%d) err=%v", cls, meth, err)
		}
		if code, _ := rd.U16(); code != ReplyChannelError {
			t.Fatalf("expected 504 CHANNEL_ERROR, got %d", code)
		}

		// Bad classID in header frame
		cli2, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli2.close()
		if _, err := cli2.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := cli2.openChannel(1); err != nil {
			t.Fatal(err)
		}
		var pubW Writer
		pubW.MethodHeader(ClassBasic, MethodBasicPublish)
		pubW.U16(0)
		pubW.ShortStr("")
		pubW.ShortStr("q")
		pubW.Bits(false, false)
		_ = cli2.writeFrame(FrameMethod, 1, pubW.Bytes())
		var badHdr Writer
		badHdr.U16(ClassQueue) // invalid header class (must be ClassBasic=60)
		badHdr.U16(0)
		badHdr.U64(0)
		badHdr.U16(0)
		_ = cli2.writeFrame(FrameHeader, 1, badHdr.Bytes())
		_, cls, meth, rd, err = cli2.readMethod(2 * time.Second)
		if err != nil || cls != ClassConnection || meth != MethodConnectionClose {
			t.Fatalf("expected Connection.Close, got (%d,%d) err=%v", cls, meth, err)
		}
		if code, _ := rd.U16(); code != ReplyUnexpectedFrame {
			t.Fatalf("expected 505 UNEXPECTED_FRAME, got %d", code)
		}
	})

	// 4. Unknown non-zero deliveryTag with multiple=true -> 406 PRECONDITION_FAILED
	t.Run("unknown_nonzero_multiple_ack", func(t *testing.T) {
		cli, err := dialAMQPRaw(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer cli.close()
		if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := cli.openChannel(1); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := cli.declareQueue(1, "ack.test", false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if err := cli.publish(1, "", "ack.test", false, BasicProperties{}, []byte("one")); err != nil {
			t.Fatal(err)
		}
		ok, dtag, _, _, _, err := cli.basicGet(1, "ack.test", false)
		if err != nil || !ok || dtag != 1 {
			t.Fatalf("basicGet failed: ok=%v dtag=%d err=%v", ok, dtag, err)
		}
		// Ack non-existent tag 99 with multiple=true must return 406 PRECONDITION_FAILED
		if err := cli.basicAck(1, 99, true); err != nil {
			t.Fatal(err)
		}
		_, cls, meth, rd, err := cli.readMethod(2 * time.Second)
		if err != nil || cls != ClassChannel || meth != MethodChannelClose {
			t.Fatalf("expected Channel.Close(406), got (%d,%d) err=%v", cls, meth, err)
		}
		if code, _ := rd.U16(); code != ReplyPreconditionFailed {
			t.Fatalf("expected 406 PRECONDITION_FAILED, got %d", code)
		}
	})
}

func TestConcurrentPublishOrderingAndConsumeOk(t *testing.T) {
	svc := startTestService(t, t.TempDir(), map[string]any{"username": "guest", "password": "guest", "fsync": "no"})
	addr := svc.Addr()

	setup, err := dialAMQPRaw(addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := setup.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := setup.openChannel(1); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := setup.declareQueue(1, "order.q", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	// Pre-populate 10 messages so activation immediately triggers deliveries.
	for i := 0; i < 10; i++ {
		if err := setup.publish(1, "", "order.q", false, BasicProperties{}, []byte("pre")); err != nil {
			t.Fatal(err)
		}
	}
	setup.close()

	const numPubs = 4
	const perPub = 40
	totalMsgs := 10 + numPubs*perPub

	// Launch concurrent publishers racing with Basic.Consume
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, numPubs)
	for p := 0; p < numPubs; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cli, err := dialAMQPRaw(addr)
			if err != nil {
				errCh <- err
				return
			}
			defer cli.close()
			if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
				errCh <- err
				return
			}
			if err := cli.openChannel(1); err != nil {
				errCh <- err
				return
			}
			<-startCh
			for i := 0; i < perPub; i++ {
				if err := cli.publish(1, "", "order.q", false, BasicProperties{}, []byte(fmt.Sprintf("p%d-%d", id, i))); err != nil {
					errCh <- err
					return
				}
			}
		}(p)
	}

	cons, err := dialAMQPRaw(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer cons.close()
	if _, err := cons.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := cons.openChannel(1); err != nil {
		t.Fatal(err)
	}

	close(startCh)
	// Basic.Consume must ALWAYS receive Consume-Ok before any Basic.Deliver!
	tag, err := cons.basicConsume(1, "order.q", "ordered-c", false)
	if err != nil || tag != "ordered-c" {
		t.Fatalf("basicConsume failed (or Deliver preceded Consume-Ok): tag=%q err=%v", tag, err)
	}

	// Verify strictly monotonic delivery tags 1..totalMsgs
	for wantTag := uint64(1); wantTag <= uint64(totalMsgs); wantTag++ {
		_, cls, meth, rd, err := cons.readMethod(5 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
			t.Fatalf("deliver #%d failed: (%d,%d) err=%v", wantTag, cls, meth, err)
		}
		_, _ = rd.ShortStr()
		gotTag, _ := rd.U64()
		if gotTag != wantTag {
			t.Fatalf("out-of-order deliveryTag on wire: got %d want %d", gotTag, wantTag)
		}
		if _, _, err := cons.readContent(5 * time.Second); err != nil {
			t.Fatalf("readContent #%d: %v", wantTag, err)
		}
	}
	if err := cons.basicAck(1, uint64(totalMsgs), true); err != nil {
		t.Fatal(err)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("publisher error: %v", err)
	}
}

func TestMultiHopDLXPreservesFirstDeath(t *testing.T) {
	svc := startTestService(t, t.TempDir(), map[string]any{"username": "guest", "password": "guest", "fsync": "no"})
	cli, err := dialAMQPRaw(svc.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.close()
	if _, err := cli.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := cli.openChannel(1); err != nil {
		t.Fatal(err)
	}

	if err := cli.declareExchange(1, "ex.hop.a", ExchangeDirect, false, false, false); err != nil {
		t.Fatal(err)
	}
	if err := cli.declareExchange(1, "dlx.hop.1", ExchangeDirect, false, false, false); err != nil {
		t.Fatal(err)
	}
	if err := cli.declareExchange(1, "dlx.hop.2", ExchangeDirect, false, false, false); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cli.declareQueue(1, "dlx.hop.c", false, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cli.declareQueue(1, "dlx.hop.b", false, false, false, false, FieldTable{
		"x-dead-letter-exchange":    "dlx.hop.2",
		"x-dead-letter-routing-key": "rk.c",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := cli.declareQueue(1, "dlx.hop.a", false, false, false, false, FieldTable{
		"x-dead-letter-exchange":    "dlx.hop.1",
		"x-dead-letter-routing-key": "rk.b",
	}); err != nil {
		t.Fatal(err)
	}
	if err := cli.bindQueue(1, "dlx.hop.a", "ex.hop.a", "rk.a", nil); err != nil {
		t.Fatal(err)
	}
	if err := cli.bindQueue(1, "dlx.hop.b", "dlx.hop.1", "rk.b", nil); err != nil {
		t.Fatal(err)
	}
	if err := cli.bindQueue(1, "dlx.hop.c", "dlx.hop.2", "rk.c", nil); err != nil {
		t.Fatal(err)
	}

	if err := cli.publish(1, "ex.hop.a", "rk.a", false, BasicProperties{}, []byte("hop-msg")); err != nil {
		t.Fatal(err)
	}

	// Reject from hop A -> lands in hop B
	ok, tagA, _, _, _, err := cli.basicGet(1, "dlx.hop.a", false)
	if err != nil || !ok {
		t.Fatalf("get hop.a failed: ok=%v err=%v", ok, err)
	}
	if err := cli.basicNack(1, tagA, false, false); err != nil {
		t.Fatal(err)
	}

	// Reject from hop B -> lands in hop C
	ok, tagB, _, _, _, err := cli.basicGet(1, "dlx.hop.b", false)
	if err != nil || !ok {
		t.Fatalf("get hop.b failed: ok=%v err=%v", ok, err)
	}
	if err := cli.basicNack(1, tagB, false, false); err != nil {
		t.Fatal(err)
	}

	// Verify hop C preserves original x-first-death-* from hop A and has 2 x-death entries
	ok, _, _, bodyC, propsC, err := cli.basicGet(1, "dlx.hop.c", true)
	if err != nil || !ok || string(bodyC) != "hop-msg" {
		t.Fatalf("get hop.c failed: ok=%v body=%q err=%v", ok, bodyC, err)
	}
	if propsC.Headers["x-first-death-queue"] != "dlx.hop.a" ||
		propsC.Headers["x-first-death-exchange"] != "ex.hop.a" ||
		propsC.Headers["x-first-death-reason"] != "rejected" {
		t.Fatalf("x-first-death-* overwritten on second hop: %+v", propsC.Headers)
	}
	deaths, _ := propsC.Headers["x-death"].([]any)
	if len(deaths) != 2 {
		t.Fatalf("expected 2 x-death entries, got %d (%+v)", len(deaths), deaths)
	}
}

func TestWALReplayLargeDurableMessage(t *testing.T) {
	dir := t.TempDir()
	st, err := newStore(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.LoadMessages(); err != nil {
		t.Fatal(err)
	}
	// 13 MiB raw body -> ~17.3 MiB base64 JSONL line (> old 16 MiB bufio.Scanner cap)
	largeBody := bytes.Repeat([]byte("L"), 13*1024*1024)
	if _, err := st.AppendEnqueue("big.q", PersistedMessage{
		ID:         1,
		Exchange:   "",
		RoutingKey: "big.q",
		Body:       largeBody,
		EnqueuedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendEnqueue("big.q", PersistedMessage{
		ID:         2,
		Exchange:   "",
		RoutingKey: "big.q",
		Body:       []byte("after-large"),
		EnqueuedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := newStore(dir, "everysec")
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	qs, maxID, err := st2.LoadMessages()
	if err != nil {
		t.Fatalf("LoadMessages large WAL failed: %v", err)
	}
	if maxID != 2 || len(qs["big.q"]) != 2 {
		t.Fatalf("expected 2 recovered messages (maxID=2), got maxID=%d len=%d", maxID, len(qs["big.q"]))
	}
	if len(qs["big.q"][0].Body) != len(largeBody) || string(qs["big.q"][1].Body) != "after-large" {
		t.Fatalf("recovered large message mismatch: len0=%d body1=%q", len(qs["big.q"][0].Body), qs["big.q"][1].Body)
	}
}

func BenchmarkAMQPPublishConsume(b *testing.B) {
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
		Options: map[string]any{"username": "guest", "password": "guest", "fsync": "no"},
	}); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	pub, err := dialAMQPRaw(svc.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer pub.close()
	if _, err := pub.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		b.Fatal(err)
	}
	if err := pub.openChannel(1); err != nil {
		b.Fatal(err)
	}
	if _, _, _, err := pub.declareQueue(1, "bench.q", false, false, false, false, nil); err != nil {
		b.Fatal(err)
	}

	cons, err := dialAMQPRaw(svc.Addr())
	if err != nil {
		b.Fatal(err)
	}
	defer cons.close()
	if _, err := cons.handshake("PLAIN", "guest", "guest", "/", 0, 0); err != nil {
		b.Fatal(err)
	}
	if err := cons.openChannel(1); err != nil {
		b.Fatal(err)
	}
	if _, err := cons.basicConsume(1, "bench.q", "bench-c", true); err != nil {
		b.Fatal(err)
	}

	payload := []byte(`{"benchmark":"midbox-rabbitmq","ok":true}`)
	props := BasicProperties{ContentType: "application/json", DeliveryMode: 1}
	var dummy [8]byte
	binary.BigEndian.PutUint64(dummy[:], 1)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pub.publish(1, "", "bench.q", false, props, payload); err != nil {
			b.Fatal(err)
		}
		_, cls, meth, _, err := cons.readMethod(3 * time.Second)
		if err != nil || cls != ClassBasic || meth != MethodBasicDeliver {
			b.Fatalf("deliver err: (%d,%d) %v", cls, meth, err)
		}
		if _, _, err := cons.readContent(3 * time.Second); err != nil {
			b.Fatal(err)
		}
	}
}
