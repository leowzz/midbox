package replay

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestStreamingSSEPassthroughFlushesIncrementally proves that the proxy streams
// SSE chunks to the client as soon as upstream flushes them, without waiting for EOF.
func TestStreamingSSEPassthroughFlushesIncrementally(t *testing.T) {
	releaseChunk2 := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"token\":\"first\"}\n\n"))
		fl.Flush()

		select {
		case <-releaseChunk2:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for client to receive first SSE chunk before second chunk")
			return
		}
		_, _ = w.Write([]byte("data: {\"token\":\"second\"}\n\ndata: [DONE]\n\n"))
		fl.Flush()
	}))
	defer upstream.Close()

	dir := t.TempDir()
	srv, err := NewServer(Config{
		UpstreamURL: upstream.URL,
		CassetteDir: dir,
		Mode:        ModeAuto,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	proxy := httptest.NewServer(srv)
	defer proxy.Close()

	payload := `{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	resp, err := http.Post(proxy.URL+"/v1/responses", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("POST stream: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	firstLineCh := make(chan string, 1)
	go func() {
		line, _ := reader.ReadString('\n')
		firstLineCh <- line
	}()

	select {
	case line := <-firstLineCh:
		if !strings.Contains(line, `"first"`) {
			t.Fatalf("unexpected first SSE line: %q", line)
		}
	case <-time.After(2 * time.Second):
		close(releaseChunk2)
		t.Fatalf("proxy buffered SSE instead of streaming incrementally")
	}

	// Now allow upstream to finish the stream.
	close(releaseChunk2)
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read remainder: %v", err)
	}
	if !strings.Contains(string(rest), `"second"`) || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("missing second chunk or DONE: %q", string(rest))
	}

	// Verify cassette persisted and replays cleanly offline after upstream closes.
	upstream.Close()
	if _, err := srv.SetMode(ModeReplay); err != nil {
		t.Fatalf("SetMode replay: %v", err)
	}
	resp2, err := http.Post(proxy.URL+"/v1/responses", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatalf("replay POST: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != 200 || resp2.Header.Get("X-Midbox-Proxy") != "hit" || !strings.Contains(string(body2), `"second"`) {
		t.Fatalf("unexpected offline SSE replay: status=%d hdr=%q body=%q", resp2.StatusCode, resp2.Header.Get("X-Midbox-Proxy"), string(body2))
	}
}

func dialRawWS(t *testing.T, rawURL string, authHeader string) (net.Conn, *bufio.Reader, string) {
	t.Helper()
	addr := strings.TrimPrefix(rawURL, "http://")
	idx := strings.IndexByte(addr, '/')
	host := addr
	path := "/"
	if idx >= 0 {
		host = addr[:idx]
		path = addr[idx:]
	}
	conn, err := net.DialTimeout("tcp", host, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", host, err)
	}
	req := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n"
	if authHeader != "" {
		req += "Authorization: " + authHeader + "\r\n"
	}
	req += "\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		_ = conn.Close()
		t.Fatalf("write ws handshake: %v", err)
	}
	br := bufio.NewReader(conn)
	var hdrLines strings.Builder
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read ws handshake: %v", err)
		}
		hdrLines.WriteString(line)
		if line == "\r\n" {
			break
		}
	}
	hdr := hdrLines.String()
	if !strings.Contains(hdr, "101 Switching Protocols") {
		_ = conn.Close()
		t.Fatalf("expected 101 handshake, got:\n%s", hdr)
	}
	return conn, br, hdr
}

func TestWebSocketRecordRedactAndOfflineReplay(t *testing.T) {
	var upstreamConns int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamConns++
		hj := w.(http.Hijacker)
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		accept := wsAcceptKey(r.Header.Get("Sec-WebSocket-Key"))
		_, _ = io.WriteString(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+accept+"\r\n\r\n")
		_ = rw.Flush()

		// Server greeting on connect.
		_ = writeWSFrame(conn, true, wsOpText, []byte(`{"type":"session.created"}`), false)

		// Wait for client message, then reply with text + binary audio chunk.
		op, data, err := readWSMessage(rw.Reader)
		if err != nil || op != wsOpText || string(data) != `{"type":"response.create"}` {
			return
		}
		_ = writeWSFrame(conn, true, wsOpText, []byte(`{"type":"response.text.delta","delta":"hello"}`), false)
		_ = writeWSFrame(conn, true, wsOpBinary, []byte{0x01, 0x02, 0x03, 0x04}, false)
		_ = writeWSFrame(conn, true, wsOpClose, []byte{0x03, 0xe8}, false)
	}))
	defer upstream.Close()

	dir := t.TempDir()
	srv, err := NewServer(Config{
		UpstreamURL: upstream.URL,
		CassetteDir: dir,
		Mode:        ModeAuto,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	proxy := httptest.NewServer(srv)
	defer proxy.Close()

	// 1. Live WebSocket recording with real Authorization header.
	wsURL := proxy.URL + "/v1/realtime?model=gpt-realtime"
	c1, br1, hdr1 := dialRawWS(t, wsURL, "Bearer sk-ws-live-secret-999")
	if !strings.Contains(hdr1, "X-Midbox-Proxy: recorded") {
		t.Fatalf("expected recorded header, got:\n%s", hdr1)
	}
	op, msg, err := readWSMessage(br1)
	if err != nil || op != wsOpText || string(msg) != `{"type":"session.created"}` {
		t.Fatalf("unexpected greeting: op=%d msg=%q err=%v", op, string(msg), err)
	}
	if err := writeWSFrame(c1, true, wsOpText, []byte(`{"type":"response.create"}`), true); err != nil {
		t.Fatalf("write client frame: %v", err)
	}
	op, msg, err = readWSMessage(br1)
	if err != nil || op != wsOpText || string(msg) != `{"type":"response.text.delta","delta":"hello"}` {
		t.Fatalf("unexpected text delta: op=%d msg=%q err=%v", op, string(msg), err)
	}
	op, bin, err := readWSMessage(br1)
	if err != nil || op != wsOpBinary || !bytes.Equal(bin, []byte{0x01, 0x02, 0x03, 0x04}) {
		t.Fatalf("unexpected binary frame: op=%d bin=%x err=%v", op, bin, err)
	}
	_ = c1.Close()

	// Wait briefly for server goroutine to flush cassette atomically.
	var key string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entries, _, _ := srv.ListCassettes("", "", 0, 10)
		if len(entries) == 1 {
			key = entries[0].Key
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if key == "" {
		t.Fatalf("expected recorded websocket cassette on disk")
	}
	raw, err := os.ReadFile(filepath.Join(dir, key+".json"))
	if err != nil {
		t.Fatalf("read ws cassette: %v", err)
	}
	if strings.Contains(string(raw), "sk-ws-live-secret-999") {
		t.Fatalf("secret leaked into websocket cassette!")
	}

	// 2. Close upstream completely, switch to offline replay, and replay turn-by-turn!
	upstream.Close()
	if _, err := srv.SetMode(ModeReplay); err != nil {
		t.Fatalf("SetMode replay: %v", err)
	}

	c2, br2, hdr2 := dialRawWS(t, wsURL, "Bearer sk-fake-offline-ws")
	defer c2.Close()
	if !strings.Contains(hdr2, "X-Midbox-Proxy: hit") {
		t.Fatalf("expected hit header on offline ws replay, got:\n%s", hdr2)
	}
	op, msg, err = readWSMessage(br2)
	if err != nil || op != wsOpText || string(msg) != `{"type":"session.created"}` {
		t.Fatalf("replay greeting mismatch: op=%d msg=%q err=%v", op, string(msg), err)
	}
	// Send Ping before client turn to verify transparent Pong during replay.
	_ = writeWSFrame(c2, true, wsOpPing, []byte("hb"), true)
	op, pong, err := readWSMessage(br2)
	if err != nil || op != wsOpPong || string(pong) != "hb" {
		t.Fatalf("expected pong during replay: op=%d data=%q err=%v", op, string(pong), err)
	}
	_ = writeWSFrame(c2, true, wsOpText, []byte(`{"type":"response.create"}`), true)
	op, msg, err = readWSMessage(br2)
	if err != nil || op != wsOpText || string(msg) != `{"type":"response.text.delta","delta":"hello"}` {
		t.Fatalf("replay text delta mismatch: op=%d msg=%q err=%v", op, string(msg), err)
	}
	op, bin, err = readWSMessage(br2)
	if err != nil || op != wsOpBinary || !bytes.Equal(bin, []byte{0x01, 0x02, 0x03, 0x04}) {
		t.Fatalf("replay binary frame mismatch: op=%d bin=%x err=%v", op, bin, err)
	}
	if upstreamConns != 1 {
		t.Fatalf("expected exactly 1 upstream ws connection, got %d", upstreamConns)
	}
}
