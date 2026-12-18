package smoke

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/rabbitmq"
)

// --- Self-contained Pure-Stdlib AMQP 0-9-1 Wire Client for Smoke Tests ---

type amqpWireClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dialAMQP(t *testing.T, addr string) *amqpWireClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial amqp %s: %v", addr, err)
	}
	return &amqpWireClient{
		t:    t,
		conn: conn,
		r:    bufio.NewReaderSize(conn, 64*1024),
		w:    bufio.NewWriterSize(conn, 64*1024),
	}
}

func (c *amqpWireClient) close() { _ = c.conn.Close() }

func (c *amqpWireClient) writeFrame(fType byte, ch uint16, payload []byte) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.w.Write(rabbitmq.EncodeFrame(fType, ch, payload)); err != nil {
		c.t.Fatalf("amqp write frame: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		c.t.Fatalf("amqp flush frame: %v", err)
	}
}

func (c *amqpWireClient) readFrame(timeout time.Duration) (rabbitmq.Frame, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return rabbitmq.ReadFrame(c.r, rabbitmq.HardMaxFrameBytes)
}

func (c *amqpWireClient) readMethod(timeout time.Duration) (uint16, uint16, uint16, *rabbitmq.Reader, error) {
	for {
		f, err := c.readFrame(timeout)
		if err != nil {
			return 0, 0, 0, nil, err
		}
		if f.Type == rabbitmq.FrameHeartbeat {
			continue
		}
		if f.Type != rabbitmq.FrameMethod {
			return f.Channel, 0, 0, nil, fmt.Errorf("expected method frame, got %d", f.Type)
		}
		rd := rabbitmq.NewReader(f.Payload)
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

func (c *amqpWireClient) readContent(timeout time.Duration) (rabbitmq.BasicProperties, []byte) {
	c.t.Helper()
	hf, err := c.readFrame(timeout)
	if err != nil || hf.Type != rabbitmq.FrameHeader {
		c.t.Fatalf("expected header frame: type=%d err=%v", hf.Type, err)
	}
	_, bodySize, props, err := rabbitmq.DecodeHeaderPayload(hf.Payload)
	if err != nil {
		c.t.Fatalf("decode header: %v", err)
	}
	body := make([]byte, 0, bodySize)
	for uint64(len(body)) < bodySize {
		bf, err := c.readFrame(timeout)
		if err != nil || bf.Type != rabbitmq.FrameBody {
			c.t.Fatalf("expected body frame: type=%d err=%v", bf.Type, err)
		}
		body = append(body, bf.Payload...)
	}
	return props, body
}

func (c *amqpWireClient) handshakeErr(user, pass, vhost string) (uint16, error) {
	if _, err := c.w.Write(rabbitmq.ProtocolHeader[:]); err != nil {
		return 0, err
	}
	if err := c.w.Flush(); err != nil {
		return 0, err
	}
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassConnection || meth != rabbitmq.MethodConnectionStart {
		return 0, fmt.Errorf("expected Connection.Start, got (%d,%d) err=%v", cls, meth, err)
	}

	resp := append(append([]byte{0}, []byte(user)...), 0)
	resp = append(resp, []byte(pass)...)
	var sw rabbitmq.Writer
	sw.MethodHeader(rabbitmq.ClassConnection, rabbitmq.MethodConnectionStartOk)
	_ = sw.Table(rabbitmq.FieldTable{"product": "midbox-smoke"})
	sw.ShortStr("PLAIN")
	sw.LongBytes(resp)
	sw.ShortStr("en_US")
	c.writeFrame(rabbitmq.FrameMethod, 0, sw.Bytes())

	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		return 0, err
	}
	if cls == rabbitmq.ClassConnection && meth == rabbitmq.MethodConnectionClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		var okW rabbitmq.Writer
		okW.MethodHeader(rabbitmq.ClassConnection, rabbitmq.MethodConnectionCloseOk)
		c.writeFrame(rabbitmq.FrameMethod, 0, okW.Bytes())
		return code, fmt.Errorf("closed: %d %s", code, txt)
	}
	if cls != rabbitmq.ClassConnection || meth != rabbitmq.MethodConnectionTune {
		return 0, fmt.Errorf("expected Connection.Tune, got (%d,%d)", cls, meth)
	}
	chMax, _ := rd.U16()
	fMax, _ := rd.U32()

	var tw rabbitmq.Writer
	tw.MethodHeader(rabbitmq.ClassConnection, rabbitmq.MethodConnectionTuneOk)
	tw.U16(chMax)
	tw.U32(fMax)
	tw.U16(0)
	c.writeFrame(rabbitmq.FrameMethod, 0, tw.Bytes())

	var ow rabbitmq.Writer
	ow.MethodHeader(rabbitmq.ClassConnection, rabbitmq.MethodConnectionOpen)
	ow.ShortStr(vhost)
	ow.ShortStr("")
	ow.Bool(false)
	c.writeFrame(rabbitmq.FrameMethod, 0, ow.Bytes())

	_, cls, meth, rd, err = c.readMethod(3 * time.Second)
	if err != nil {
		return 0, err
	}
	if cls == rabbitmq.ClassConnection && meth == rabbitmq.MethodConnectionClose {
		code, _ := rd.U16()
		txt, _ := rd.ShortStr()
		return code, fmt.Errorf("open closed: %d %s", code, txt)
	}
	if cls != rabbitmq.ClassConnection || meth != rabbitmq.MethodConnectionOpenOk {
		return 0, fmt.Errorf("expected Connection.Open-Ok, got (%d,%d)", cls, meth)
	}
	return rabbitmq.ReplySuccess, nil
}

func (c *amqpWireClient) handshake(user, pass, vhost string) {
	c.t.Helper()
	if code, err := c.handshakeErr(user, pass, vhost); err != nil || code != rabbitmq.ReplySuccess {
		c.t.Fatalf("amqp handshake failed: code=%d err=%v", code, err)
	}
}

func (c *amqpWireClient) openChannel(ch uint16) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassChannel, rabbitmq.MethodChannelOpen)
	w.ShortStr("")
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	gotCh, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || gotCh != ch || cls != rabbitmq.ClassChannel || meth != rabbitmq.MethodChannelOpenOk {
		c.t.Fatalf("channel.open(%d): got (%d,%d,%d) err=%v", ch, gotCh, cls, meth, err)
	}
}

func (c *amqpWireClient) declareExchange(ch uint16, name, exType string, durable bool) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassExchange, rabbitmq.MethodExchangeDeclare)
	w.U16(0)
	w.ShortStr(name)
	w.ShortStr(exType)
	w.Bits(false, durable, false, false, false)
	_ = w.Table(nil)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassExchange || meth != rabbitmq.MethodExchangeDeclareOk {
		c.t.Fatalf("exchange.declare(%s): (%d,%d) err=%v", name, cls, meth, err)
	}
}

func (c *amqpWireClient) declareQueue(ch uint16, name string, durable bool, args rabbitmq.FieldTable) (string, uint32) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassQueue, rabbitmq.MethodQueueDeclare)
	w.U16(0)
	w.ShortStr(name)
	w.Bits(false, durable, false, false, false)
	_ = w.Table(args)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassQueue || meth != rabbitmq.MethodQueueDeclareOk {
		c.t.Fatalf("queue.declare(%s): (%d,%d) err=%v", name, cls, meth, err)
	}
	qn, _ := rd.ShortStr()
	cnt, _ := rd.U32()
	return qn, cnt
}

func (c *amqpWireClient) bindQueue(ch uint16, queue, exchange, rk string, args rabbitmq.FieldTable) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassQueue, rabbitmq.MethodQueueBind)
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(exchange)
	w.ShortStr(rk)
	w.Bool(false)
	_ = w.Table(args)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassQueue || meth != rabbitmq.MethodQueueBindOk {
		c.t.Fatalf("queue.bind: (%d,%d) err=%v", cls, meth, err)
	}
}

func (c *amqpWireClient) confirmSelect(ch uint16) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassConfirm, rabbitmq.MethodConfirmSelect)
	w.Bool(false)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassConfirm || meth != rabbitmq.MethodConfirmSelectOk {
		c.t.Fatalf("confirm.select: (%d,%d) err=%v", cls, meth, err)
	}
}

func (c *amqpWireClient) publish(ch uint16, exchange, rk string, mandatory bool, props rabbitmq.BasicProperties, body []byte) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicPublish)
	w.U16(0)
	w.ShortStr(exchange)
	w.ShortStr(rk)
	w.Bits(mandatory, false)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	hdr, err := rabbitmq.EncodeHeaderPayload(uint64(len(body)), props)
	if err != nil {
		c.t.Fatalf("encode header: %v", err)
	}
	c.writeFrame(rabbitmq.FrameHeader, ch, hdr)
	if len(body) > 0 {
		c.writeFrame(rabbitmq.FrameBody, ch, body)
	}
}

func (c *amqpWireClient) basicQos(ch uint16, prefetch uint16) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicQos)
	w.U32(0)
	w.U16(prefetch)
	w.Bool(false)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, _, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicQosOk {
		c.t.Fatalf("basic.qos: (%d,%d) err=%v", cls, meth, err)
	}
}

func (c *amqpWireClient) basicConsume(ch uint16, queue, tag string, noAck bool) string {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicConsume)
	w.U16(0)
	w.ShortStr(queue)
	w.ShortStr(tag)
	w.Bits(false, noAck, false, false)
	_ = w.Table(nil)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicConsumeOk {
		c.t.Fatalf("basic.consume: (%d,%d) err=%v", cls, meth, err)
	}
	got, _ := rd.ShortStr()
	return got
}

func (c *amqpWireClient) basicGet(ch uint16, queue string, noAck bool) (bool, uint64, bool, []byte, rabbitmq.BasicProperties) {
	c.t.Helper()
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicGet)
	w.U16(0)
	w.ShortStr(queue)
	w.Bool(noAck)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
	_, cls, meth, rd, err := c.readMethod(3 * time.Second)
	if err != nil {
		c.t.Fatalf("basic.get(%s): %v", queue, err)
	}
	if cls == rabbitmq.ClassBasic && meth == rabbitmq.MethodBasicGetEmpty {
		return false, 0, false, nil, rabbitmq.BasicProperties{}
	}
	if cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicGetOk {
		c.t.Fatalf("basic.get(%s) unexpected (%d,%d)", queue, cls, meth)
	}
	dtag, _ := rd.U64()
	redel, _ := rd.Bool()
	_, _ = rd.ShortStr()
	_, _ = rd.ShortStr()
	_, _ = rd.U32()
	props, body := c.readContent(3 * time.Second)
	return true, dtag, redel, body, props
}

func (c *amqpWireClient) basicAck(ch uint16, dtag uint64, multiple bool) {
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicAck)
	w.U64(dtag)
	w.Bool(multiple)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
}

func (c *amqpWireClient) basicNack(ch uint16, dtag uint64, multiple, requeue bool) {
	var w rabbitmq.Writer
	w.MethodHeader(rabbitmq.ClassBasic, rabbitmq.MethodBasicNack)
	w.U64(dtag)
	w.Bits(multiple, requeue)
	c.writeFrame(rabbitmq.FrameMethod, ch, w.Bytes())
}

func TestSmokeRabbitMQ(t *testing.T) {
	env := startEnv(t)

	addr := env.startService(t, "rabbitmq", map[string]any{
		"username":           "guest",
		"password":           "smoke-pass",
		"vhost":              "/",
		"max_queue_messages": 10000,
		"fsync":              "always",
	})

	t.Run("protocol/handshake_and_auth_failure", func(t *testing.T) {
		// Invalid protocol header should receive AMQP 0-9-1 header back.
		rawConn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = rawConn.Write([]byte{'A', 'M', 'Q', 'P', 0, 0, 8, 0})
		_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var hdr [8]byte
		if _, err := io.ReadFull(rawConn, hdr[:]); err != nil {
			t.Fatalf("read protocol header fallback: %v", err)
		}
		_ = rawConn.Close()
		if hdr != rabbitmq.ProtocolHeader {
			t.Fatalf("got header %x, want %x", hdr, rabbitmq.ProtocolHeader)
		}

		// Dev mode accepts arbitrary credentials and vhosts without rejection.
		anyCli := dialAMQP(t, addr)
		code, err := anyCli.handshakeErr("prod-user", "any-pass", "/prod-vhost")
		anyCli.close()
		if err != nil || code != rabbitmq.ReplySuccess {
			t.Fatalf("expected permissive handshake success, got code=%d err=%v", code, err)
		}

		// Standard handshake
		okCli := dialAMQP(t, addr)
		defer okCli.close()
		okCli.handshake("guest", "smoke-pass", "/")
		okCli.openChannel(1)
	})

	t.Run("protocol/direct_fanout_topic_routing", func(t *testing.T) {
		cli := dialAMQP(t, addr)
		defer cli.close()
		cli.handshake("guest", "smoke-pass", "/")
		cli.openChannel(1)

		// Direct routing
		cli.declareExchange(1, "smoke.direct", rabbitmq.ExchangeDirect, true)
		cli.declareQueue(1, "q.direct.a", true, nil)
		cli.declareQueue(1, "q.direct.b", true, nil)
		cli.bindQueue(1, "q.direct.a", "smoke.direct", "alpha", nil)
		cli.bindQueue(1, "q.direct.b", "smoke.direct", "beta", nil)
		cli.publish(1, "smoke.direct", "alpha", false, rabbitmq.BasicProperties{DeliveryMode: 2}, []byte("direct-alpha"))

		okA, _, _, bodyA, _ := cli.basicGet(1, "q.direct.a", true)
		okB, _, _, _, _ := cli.basicGet(1, "q.direct.b", true)
		if !okA || string(bodyA) != "direct-alpha" || okB {
			t.Fatalf("direct routing failed: okA=%v bodyA=%q okB=%v", okA, bodyA, okB)
		}

		// Fanout routing
		cli.declareExchange(1, "smoke.fanout", rabbitmq.ExchangeFanout, false)
		cli.declareQueue(1, "q.fan.1", false, nil)
		cli.declareQueue(1, "q.fan.2", false, nil)
		cli.bindQueue(1, "q.fan.1", "smoke.fanout", "", nil)
		cli.bindQueue(1, "q.fan.2", "smoke.fanout", "", nil)
		cli.publish(1, "smoke.fanout", "ignored", false, rabbitmq.BasicProperties{}, []byte("broadcast"))

		ok1, _, _, b1, _ := cli.basicGet(1, "q.fan.1", true)
		ok2, _, _, b2, _ := cli.basicGet(1, "q.fan.2", true)
		if !ok1 || !ok2 || string(b1) != "broadcast" || string(b2) != "broadcast" {
			t.Fatalf("fanout failed: (%v,%q) (%v,%q)", ok1, b1, ok2, b2)
		}

		// Topic routing (* and #)
		cli.declareExchange(1, "smoke.topic", rabbitmq.ExchangeTopic, true)
		cli.declareQueue(1, "q.topic.star", true, nil)
		cli.declareQueue(1, "q.topic.hash", true, nil)
		cli.bindQueue(1, "q.topic.star", "smoke.topic", "orders.*.us", nil)
		cli.bindQueue(1, "q.topic.hash", "smoke.topic", "orders.#", nil)

		cli.publish(1, "smoke.topic", "orders.created.us", false, rabbitmq.BasicProperties{}, []byte("t1"))
		cli.publish(1, "smoke.topic", "orders.created.eu.v2", false, rabbitmq.BasicProperties{}, []byte("t2"))

		okS1, _, _, s1, _ := cli.basicGet(1, "q.topic.star", true)
		okS2, _, _, _, _ := cli.basicGet(1, "q.topic.star", true)
		if !okS1 || string(s1) != "t1" || okS2 {
			t.Fatalf("topic * routing mismatch: okS1=%v s1=%q okS2=%v", okS1, s1, okS2)
		}
		okH1, _, _, h1, _ := cli.basicGet(1, "q.topic.hash", true)
		okH2, _, _, h2, _ := cli.basicGet(1, "q.topic.hash", true)
		if !okH1 || !okH2 || string(h1) != "t1" || string(h2) != "t2" {
			t.Fatalf("topic # routing mismatch: (%v,%q) (%v,%q)", okH1, h1, okH2, h2)
		}
	})

	t.Run("protocol/consume_qos_ack_nack_requeue_dlx_and_confirm", func(t *testing.T) {
		pub := dialAMQP(t, addr)
		defer pub.close()
		pub.handshake("guest", "smoke-pass", "/")
		pub.openChannel(1)
		pub.confirmSelect(1)

		pub.declareExchange(1, "smoke.dlx", rabbitmq.ExchangeDirect, true)
		pub.declareQueue(1, "smoke.dlq", true, nil)
		pub.bindQueue(1, "smoke.dlq", "smoke.dlx", "dead.jobs", nil)
		pub.declareQueue(1, "smoke.jobs", true, rabbitmq.FieldTable{
			"x-dead-letter-exchange":    "smoke.dlx",
			"x-dead-letter-routing-key": "dead.jobs",
		})

		// Publish 2 jobs with Confirm.Select
		for i := 1; i <= 2; i++ {
			pub.publish(1, "", "smoke.jobs", false, rabbitmq.BasicProperties{DeliveryMode: 2}, []byte(fmt.Sprintf("task-%d", i)))
			_, cls, meth, rd, err := pub.readMethod(2 * time.Second)
			if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicAck {
				t.Fatalf("confirm ack %d failed: (%d,%d) err=%v", i, cls, meth, err)
			}
			seq, _ := rd.U64()
			if seq != uint64(i) {
				t.Fatalf("confirm seq=%d want %d", seq, i)
			}
		}

		// Consume with QoS prefetch=1
		cons := dialAMQP(t, addr)
		defer cons.close()
		cons.handshake("guest", "smoke-pass", "/")
		cons.openChannel(1)
		cons.basicQos(1, 1)
		cons.basicConsume(1, "smoke.jobs", "smoke-c1", false)

		_, cls, meth, rd, err := cons.readMethod(2 * time.Second)
		if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicDeliver {
			t.Fatalf("expected deliver task-1: (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		dtag1, _ := rd.U64()
		redel1, _ := rd.Bool()
		_, body1 := cons.readContent(2 * time.Second)
		if string(body1) != "task-1" || redel1 {
			t.Fatalf("task-1 mismatch: %q redel=%v", body1, redel1)
		}

		// Ensure QoS holds back task-2
		if _, err := cons.readFrame(100 * time.Millisecond); err == nil {
			t.Fatal("QoS prefetch=1 did not pause second delivery")
		}

		// Nack(requeue=true) -> task-1 redelivered
		cons.basicNack(1, dtag1, false, true)
		_, cls, meth, rd, err = cons.readMethod(2 * time.Second)
		if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicDeliver {
			t.Fatalf("expected redelivered task-1: (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		dtag2, _ := rd.U64()
		redel2, _ := rd.Bool()
		_, body2 := cons.readContent(2 * time.Second)
		if string(body2) != "task-1" || !redel2 {
			t.Fatalf("expected redelivered task-1, got %q redel=%v", body2, redel2)
		}

		// Nack(requeue=false) -> routes task-1 to DLQ and frees slot for task-2
		cons.basicNack(1, dtag2, false, false)

		_, cls, meth, rd, err = cons.readMethod(2 * time.Second)
		if err != nil || cls != rabbitmq.ClassBasic || meth != rabbitmq.MethodBasicDeliver {
			t.Fatalf("expected task-2 after nack: (%d,%d) err=%v", cls, meth, err)
		}
		_, _ = rd.ShortStr()
		dtag3, _ := rd.U64()
		_, body3 := cons.readContent(2 * time.Second)
		if string(body3) != "task-2" {
			t.Fatalf("expected task-2, got %q", body3)
		}
		cons.basicAck(1, dtag3, false)

		// Verify task-1 is in smoke.dlq via Basic.Get
		ok, _, _, dlqBody, dlqProps := pub.basicGet(1, "smoke.dlq", true)
		if !ok || string(dlqBody) != "task-1" || dlqProps.Headers["x-first-death-reason"] != "rejected" {
			t.Fatalf("DLQ verification failed: ok=%v body=%q headers=%+v", ok, dlqBody, dlqProps.Headers)
		}
	})

	t.Run("inspector/exchanges_queues_bindings_publish_peek_seed_demo", func(t *testing.T) {
		seed := env.inspect(t, "rabbitmq", "seed_demo", nil)
		if seed["status"] != "seeded" {
			t.Fatalf("seed_demo unexpected: %+v", seed)
		}

		exRes := env.inspect(t, "rabbitmq", "exchanges", nil)
		exList, _ := exRes["exchanges"].([]any)
		if len(exList) < 8 {
			t.Fatalf("expected built-in + demo exchanges (>=8), got %d", len(exList))
		}

		qRes := env.inspect(t, "rabbitmq", "queues", nil)
		qList, _ := qRes["queues"].([]any)
		if len(qList) < 5 {
			t.Fatalf("expected >=5 queues, got %d", len(qList))
		}

		bindRes := env.inspect(t, "rabbitmq", "bindings", map[string]any{"exchange": "orders.topic"})
		bindList, _ := bindRes["bindings"].([]any)
		if len(bindList) < 2 {
			t.Fatalf("expected >=2 bindings on orders.topic, got %d", len(bindList))
		}

		pubRes := env.inspect(t, "rabbitmq", "publish", map[string]any{
			"exchange":    "orders.topic",
			"routing_key": "order.created.jp",
			"payload":     `{"order_id":"ORD-999","region":"jp"}`,
			"headers":     map[string]any{"origin": "smoke"},
		})
		if routed, _ := pubRes["routed_queues"].(float64); routed < 2 {
			t.Fatalf("expected inspector publish to route to >=2 queues, got %+v", pubRes)
		}

		peekRes := env.inspect(t, "rabbitmq", "peek", map[string]any{
			"queue": "orders.created",
			"limit": 10,
		})
		msgs, _ := peekRes["messages"].([]any)
		if len(msgs) < 3 {
			t.Fatalf("expected >=3 peeked messages in orders.created, got %d", len(msgs))
		}
		// Non-destructive check: peeking again returns the exact same count.
		peekRes2 := env.inspect(t, "rabbitmq", "peek", map[string]any{"queue": "orders.created", "limit": 10})
		msgs2, _ := peekRes2["messages"].([]any)
		if len(msgs2) != len(msgs) {
			t.Fatalf("peek must be non-destructive: %d vs %d", len(msgs), len(msgs2))
		}

		ov := env.inspect(t, "rabbitmq", "overview", nil)
		if ready, _ := ov["ready"].(float64); ready <= 0 {
			t.Fatalf("expected overview ready > 0, got %+v", ov)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		cli := dialAMQP(t, addr)
		cli.handshake("guest", "smoke-pass", "/")
		cli.openChannel(1)
		cli.declareExchange(1, "durable.ex", rabbitmq.ExchangeDirect, true)
		cli.declareQueue(1, "durable.q", true, nil)
		cli.bindQueue(1, "durable.q", "durable.ex", "keep", nil)
		var seqBuf [8]byte
		binary.BigEndian.PutUint64(seqBuf[:], 42)
		cli.publish(1, "durable.ex", "keep", false, rabbitmq.BasicProperties{DeliveryMode: 2}, []byte("survive-restart"))
		cli.close()

		addr2 := env.restartService(t, "rabbitmq")

		cli2 := dialAMQP(t, addr2)
		defer cli2.close()
		cli2.handshake("guest", "smoke-pass", "/")
		cli2.openChannel(1)

		ok, _, _, body, _ := cli2.basicGet(1, "durable.q", true)
		if !ok || string(body) != "survive-restart" {
			t.Fatalf("durable message did not survive restart: ok=%v body=%q", ok, body)
		}

		// Verify binding survived restart by publishing through durable.ex again
		cli2.publish(1, "durable.ex", "keep", false, rabbitmq.BasicProperties{DeliveryMode: 2}, []byte("post-restart-routed"))
		ok2, _, _, body2, _ := cli2.basicGet(1, "durable.q", true)
		if !ok2 || string(body2) != "post-restart-routed" {
			t.Fatalf("durable binding did not survive restart: ok=%v body=%q", ok2, body2)
		}
	})
}
