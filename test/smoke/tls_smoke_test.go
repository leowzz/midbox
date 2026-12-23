package smoke

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/mongo"
	"github.com/leo/midbox/internal/services/mqtt"
	"github.com/leo/midbox/internal/services/rabbitmq"
	"github.com/leo/midbox/internal/services/redis"
)

// TestSmokeAutoTLSAllServices verifies that the Console and embedded Auto-TLS middlewares accept
// real TLS connections on their standard ports (strictly verified against MidBox's
// auto-generated Dev Root CA) alongside plaintext connections.
func TestSmokeAutoTLSAllServices(t *testing.T) {
	env := startEnv(t)

	// 1. Download Dev Root CA over HTTP and verify Console over HTTPS on the same port.
	resp, err := env.httpClient.Get(env.consoleURL + "/api/tls/ca.crt")
	if err != nil {
		t.Fatalf("GET /api/tls/ca.crt: %v", err)
	}
	caPEM, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(caPEM), "BEGIN CERTIFICATE") {
		t.Fatalf("unexpected /api/tls/ca.crt response: status=%d len=%d", resp.StatusCode, len(caPEM))
	}

	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		t.Fatalf("failed to parse Dev Root CA PEM")
	}

	tlsCfg := func(sni string) *tls.Config {
		return &tls.Config{
			RootCAs:    caPool,
			ServerName: sni,
			MinVersion: tls.VersionTLS12,
		}
	}
	httpsClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: tlsCfg("127.0.0.1"),
		},
	}

	t.Run("console/https_same_port", func(t *testing.T) {
		httpsConsole := strings.Replace(env.consoleURL, "http://", "https://", 1)
		r, err := httpsClient.Get(httpsConsole + "/api/health")
		if err != nil {
			t.Fatalf("HTTPS console /api/health failed: %v", err)
		}
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		if r.StatusCode != http.StatusOK || !strings.Contains(string(body), `"ok"`) {
			t.Fatalf("HTTPS console unexpected: status=%d body=%s", r.StatusCode, body)
		}
	})

	t.Run("redis/rediss", func(t *testing.T) {
		addr := env.startService(t, "redis", map[string]any{"aof": false})
		conn, err := tls.Dial("tcp", addr, tlsCfg("redis.dev.internal"))
		if err != nil {
			t.Fatalf("rediss dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		r := bufio.NewReader(conn)
		_, _ = conn.Write(redis.EncodeCommand([]string{"PING"}))
		line, err := r.ReadString('\n')
		if err != nil || strings.TrimSpace(line) != "+PONG" {
			t.Fatalf("rediss PING failed: line=%q err=%v", line, err)
		}
	})

	t.Run("s3/https", func(t *testing.T) {
		addr := env.startService(t, "s3", nil)
		base := "https://" + addr
		req, _ := http.NewRequest(http.MethodPut, base+"/tls-bucket", nil)
		r, err := httpsClient.Do(req)
		if err != nil {
			t.Fatalf("HTTPS S3 CreateBucket: %v", err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("HTTPS S3 CreateBucket status=%d", r.StatusCode)
		}
		putReq, _ := http.NewRequest(http.MethodPut, base+"/tls-bucket/hello.txt", strings.NewReader("over-tls"))
		r2, err := httpsClient.Do(putReq)
		if err != nil {
			t.Fatalf("HTTPS S3 PutObject: %v", err)
		}
		r2.Body.Close()
		r3, err := httpsClient.Get(base + "/tls-bucket/hello.txt")
		if err != nil {
			t.Fatalf("HTTPS S3 GetObject: %v", err)
		}
		body, _ := io.ReadAll(r3.Body)
		r3.Body.Close()
		if r3.StatusCode != http.StatusOK || string(body) != "over-tls" {
			t.Fatalf("HTTPS S3 GetObject unexpected: status=%d body=%q", r3.StatusCode, body)
		}
	})

	t.Run("es/https", func(t *testing.T) {
		addr := env.startService(t, "es", map[string]any{"fsync": "no"})
		r, err := httpsClient.Get("https://" + addr + "/_security/_authenticate")
		if err != nil {
			t.Fatalf("HTTPS ES GET: %v", err)
		}
		body, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK || !strings.Contains(string(body), `"superuser"`) {
			t.Fatalf("HTTPS ES unexpected: status=%d body=%s", r.StatusCode, body)
		}
	})

	t.Run("otlp/https", func(t *testing.T) {
		addr := env.startService(t, "otlp", map[string]any{"self_monitor": false, "persist": false})
		r, err := httpsClient.Get("https://" + addr + "/health")
		if err != nil {
			t.Fatalf("HTTPS OTLP /health: %v", err)
		}
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("HTTPS OTLP status=%d", r.StatusCode)
		}
	})

	t.Run("nacos/https", func(t *testing.T) {
		addr := env.startService(t, "nacos", map[string]any{"persist": false, "grpc_port": -1})
		r, err := httpsClient.Get("https://" + addr + "/nacos/v1/console/health/readiness")
		if err != nil {
			t.Fatalf("HTTPS Nacos readiness: %v", err)
		}
		body, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "OK" {
			t.Fatalf("HTTPS Nacos unexpected: status=%d body=%q", r.StatusCode, string(body))
		}
	})

	t.Run("kafka/ssl", func(t *testing.T) {
		addr := env.startService(t, "kafka", map[string]any{"fsync": "none"})
		conn, err := tls.Dial("tcp", addr, tlsCfg("kafka.dev.internal"))
		if err != nil {
			t.Fatalf("Kafka SSL dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

		// ApiVersions v0 request: api_key=18, api_version=0, correlation_id=1, client_id="tls"
		var frame []byte
		frame = binary.BigEndian.AppendUint16(frame, 18)
		frame = binary.BigEndian.AppendUint16(frame, 0)
		frame = binary.BigEndian.AppendUint32(frame, 1)
		frame = binary.BigEndian.AppendUint16(frame, 3)
		frame = append(frame, "tls"...)

		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(frame)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(frame); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			t.Fatalf("Kafka SSL read resp len: %v", err)
		}
		resp := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
		if _, err := io.ReadFull(conn, resp); err != nil {
			t.Fatalf("Kafka SSL read resp: %v", err)
		}
		if len(resp) < 6 || binary.BigEndian.Uint32(resp[0:4]) != 1 || binary.BigEndian.Uint16(resp[4:6]) != 0 {
			t.Fatalf("Kafka SSL ApiVersions unexpected: %x", resp)
		}
	})

	t.Run("mongo/tls", func(t *testing.T) {
		addr := env.startService(t, "mongo", map[string]any{"fsync": "no"})
		conn, err := tls.Dial("tcp", addr, tlsCfg("mongo.dev.internal"))
		if err != nil {
			t.Fatalf("Mongo TLS dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

		body, err := mongo.MarshalBSON(mongo.Doc{
			{Key: "ping", Value: int32(1)},
			{Key: "$db", Value: "admin"},
		})
		if err != nil {
			t.Fatal(err)
		}
		msgLen := 16 + 4 + 1 + len(body)
		buf := make([]byte, 0, msgLen)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(msgLen))
		buf = binary.LittleEndian.AppendUint32(buf, 1)    // requestID
		buf = binary.LittleEndian.AppendUint32(buf, 0)    // responseTo
		buf = binary.LittleEndian.AppendUint32(buf, 2013) // OP_MSG
		buf = binary.LittleEndian.AppendUint32(buf, 0)    // flagBits
		buf = append(buf, 0)                              // section kind 0
		buf = append(buf, body...)

		if _, err := conn.Write(buf); err != nil {
			t.Fatal(err)
		}
		var hdr [16]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatalf("Mongo TLS read hdr: %v", err)
		}
		respLen := int(binary.LittleEndian.Uint32(hdr[0:4]))
		payload := make([]byte, respLen-16)
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Fatalf("Mongo TLS read body: %v", err)
		}
		doc, err := mongo.UnmarshalBSON(payload[5:])
		if err != nil || doc.Int64("ok", 0) != 1 {
			t.Fatalf("Mongo TLS ping unexpected: doc=%+v err=%v", doc, err)
		}
	})

	t.Run("mqtt/mqtts_and_wss", func(t *testing.T) {
		addr := env.startService(t, "mqtt", map[string]any{"persist_retained": false, "persist_sessions": false})

		// mqtts://
		conn, err := tls.Dial("tcp", addr, tlsCfg("mqtt.dev.internal"))
		if err != nil {
			t.Fatalf("MQTTS dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if err := mqtt.WritePacket(conn, &mqtt.ConnectPacket{
			ProtocolName:    "MQTT",
			ProtocolVersion: mqtt.Proto311,
			ClientID:        "tls-client",
			CleanStart:      true,
		}, mqtt.Proto311); err != nil {
			t.Fatal(err)
		}
		pkt, err := mqtt.ReadPacket(bufio.NewReader(conn), mqtt.Proto311)
		if err != nil {
			t.Fatalf("MQTTS read CONNACK: %v", err)
		}
		ack, ok := pkt.(*mqtt.ConnAckPacket)
		if !ok || ack.ReasonCode != mqtt.V3ConnAccepted {
			t.Fatalf("MQTTS unexpected CONNACK: %#v", pkt)
		}

		// wss:// (HTTP Upgrade over TLS on the exact same port!)
		wsConn, err := tls.Dial("tcp", addr, tlsCfg("localhost"))
		if err != nil {
			t.Fatalf("WSS dial: %v", err)
		}
		defer wsConn.Close()
		_ = wsConn.SetDeadline(time.Now().Add(3 * time.Second))
		_, _ = io.WriteString(wsConn, "GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n")
		statusLine, err := bufio.NewReader(wsConn).ReadString('\n')
		if err != nil || !strings.Contains(statusLine, "101") {
			t.Fatalf("WSS upgrade failed: status=%q err=%v", statusLine, err)
		}
	})

	t.Run("rabbitmq/amqps", func(t *testing.T) {
		addr := env.startService(t, "rabbitmq", map[string]any{"fsync": "no"})
		conn, err := tls.Dial("tcp", addr, tlsCfg("amqp.dev.internal"))
		if err != nil {
			t.Fatalf("AMQPS dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := conn.Write(rabbitmq.ProtocolHeader[:]); err != nil {
			t.Fatal(err)
		}
		f, err := rabbitmq.ReadFrame(bufio.NewReader(conn), rabbitmq.DefaultFrameMax)
		if err != nil || f.Type != rabbitmq.FrameMethod {
			t.Fatalf("AMQPS expected Connection.Start frame, got %+v err=%v", f, err)
		}
	})

	t.Run("nats/tls_upgrade", func(t *testing.T) {
		addr := env.startService(t, "nats", map[string]any{"persist_history": false})
		raw, err := net.DialTimeout("tcp", addr, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
		br := bufio.NewReader(raw)
		infoLine, err := br.ReadString('\n')
		if err != nil || !strings.HasPrefix(infoLine, "INFO ") {
			t.Fatalf("NATS INFO failed: %q err=%v", infoLine, err)
		}
		var info map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(infoLine, "INFO "))), &info); err != nil {
			t.Fatal(err)
		}
		if info["tls_available"] != true {
			t.Fatalf("expected tls_available=true in NATS INFO, got %+v", info)
		}

		// Upgrade to TLS right after INFO (standard NATS TLS handshake)
		tlsConn := tls.Client(raw, tlsCfg("nats.dev.internal"))
		if err := tlsConn.Handshake(); err != nil {
			t.Fatalf("NATS TLS upgrade failed: %v", err)
		}
		tlsBR := bufio.NewReader(tlsConn)
		_, _ = io.WriteString(tlsConn, "CONNECT {\"verbose\":true,\"tls_required\":true}\r\n")
		okLine, err := tlsBR.ReadString('\n')
		if err != nil || strings.TrimSpace(okLine) != "+OK" {
			t.Fatalf("NATS TLS CONNECT failed: %q err=%v", okLine, err)
		}
		_, _ = io.WriteString(tlsConn, "PING\r\n")
		pongLine, err := tlsBR.ReadString('\n')
		if err != nil || strings.TrimSpace(pongLine) != "PONG" {
			t.Fatalf("NATS TLS PING failed: %q err=%v", pongLine, err)
		}
	})

	t.Run("smtp/implicit_smtps_and_starttls", func(t *testing.T) {
		addr := env.startService(t, "smtp", map[string]any{"persist": false, "starttls": true})

		// A. Implicit SMTPS (TLS directly on connect)
		smtpsConn, err := tls.Dial("tcp", addr, tlsCfg("smtp.dev.internal"))
		if err != nil {
			t.Fatalf("implicit SMTPS dial failed: %v", err)
		}
		_ = smtpsConn.SetDeadline(time.Now().Add(3 * time.Second))
		banner, err := bufio.NewReader(smtpsConn).ReadString('\n')
		smtpsConn.Close()
		if err != nil || !strings.HasPrefix(banner, "220 ") {
			t.Fatalf("implicit SMTPS banner failed: %q err=%v", banner, err)
		}

		// B. Explicit STARTTLS upgrade on the same port
		raw, err := net.DialTimeout("tcp", addr, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
		br := bufio.NewReader(raw)
		if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, "220 ") {
			t.Fatalf("SMTP banner: %q err=%v", line, err)
		}
		_, _ = io.WriteString(raw, "EHLO client.dev\r\n")
		sawStartTLS := false
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("EHLO read: %v", err)
			}
			if strings.Contains(line, "STARTTLS") {
				sawStartTLS = true
			}
			if strings.HasPrefix(line, "250 ") {
				break
			}
		}
		if !sawStartTLS {
			t.Fatalf("expected 250-STARTTLS in EHLO when starttls=true")
		}
		_, _ = io.WriteString(raw, "STARTTLS\r\n")
		ready, err := br.ReadString('\n')
		if err != nil || !strings.HasPrefix(ready, "220 ") {
			t.Fatalf("STARTTLS response: %q err=%v", ready, err)
		}

		tlsConn := tls.Client(raw, tlsCfg("smtp.dev.internal"))
		if err := tlsConn.Handshake(); err != nil {
			t.Fatalf("SMTP STARTTLS handshake: %v", err)
		}
		tlsBR := bufio.NewReader(tlsConn)
		_, _ = io.WriteString(tlsConn, "EHLO secure.dev\r\n")
		for {
			line, err := tlsBR.ReadString('\n')
			if err != nil {
				t.Fatalf("post-STARTTLS EHLO read: %v", err)
			}
			if strings.HasPrefix(line, "250 ") {
				break
			}
		}
		_, _ = io.WriteString(tlsConn, "MAIL FROM:<tls@midbox.local>\r\n")
		mailResp, err := tlsBR.ReadString('\n')
		if err != nil || !strings.HasPrefix(mailResp, "250 ") {
			t.Fatalf("post-STARTTLS MAIL FROM failed: %q err=%v", mailResp, err)
		}
	})
}
