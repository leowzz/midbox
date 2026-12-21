package replay

import (
	"bufio"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/fsutil"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// WSMessage stores one recorded WebSocket data frame inside a cassette.
type WSMessage struct {
	Direction string `json:"dir"` // client | server
	Opcode    byte   `json:"opcode"`
	Text      string `json:"text,omitempty"`
	DataB64   string `json:"data_b64,omitempty"`
	OffsetMs  int64  `json:"offset_ms"`
}

func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	for _, v := range r.Header.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				return true
			}
		}
	}
	return false
}

func wsAcceptKey(secKey string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, strings.TrimSpace(secKey)+wsGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func (s *Server) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	s.totalOps.Add(1)
	s.lastEvent.Store(time.Now().UnixMilli())

	key := RequestKey("WS", r.URL.Path, r.URL.Query(), nil)
	mode, upstream, _, redact := s.snapshotConfig()
	cassettePath := filepath.Join(s.dir, key+".json")

	if mode != ModeRecord {
		if c, ok := loadCassette(cassettePath); ok && c.Protocol == "websocket" {
			s.hits.Add(1)
			s.replayWebSocket(w, r, c)
			return
		}
	}

	s.misses.Add(1)
	if mode == ModeReplay || upstream == nil {
		s.errors.Add(1)
		msg := "websocket cassette miss in replay mode"
		if mode != ModeReplay && upstream == nil {
			msg = "websocket cassette miss (no upstream_url configured)"
		}
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{
			"error": msg,
			"key":   key,
			"path":  r.URL.Path,
		})
		return
	}

	s.recordWebSocket(w, r, key, cassettePath, upstream, redact)
}

func (s *Server) replayWebSocket(w http.ResponseWriter, r *http.Request, c *Cassette) {
	secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if secKey == "" {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadRequest, map[string]any{"error": "missing Sec-WebSocket-Key"})
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusInternalServerError, map[string]any{"error": "websocket hijack unsupported"})
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		s.errors.Add(1)
		return
	}
	defer conn.Close()

	var resp strings.Builder
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	resp.WriteString("Sec-WebSocket-Accept: " + wsAcceptKey(secKey) + "\r\n")
	resp.WriteString("X-Midbox-Proxy: hit\r\n")
	resp.WriteString("X-Midbox-Cassette-Key: " + c.Key + "\r\n")
	if proto := firstHeaderVal(c.ResponseHeader, "Sec-WebSocket-Protocol"); proto != "" {
		resp.WriteString("Sec-WebSocket-Protocol: " + proto + "\r\n")
	}
	resp.WriteString("\r\n")
	if _, err := io.WriteString(rw, resp.String()); err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}

	// Interactive turn-by-turn replay: emit contiguous server frames immediately,
	// then wait for one client data frame whenever the transcript expects client input.
	for _, msg := range c.WSMessages {
		if msg.Direction == "server" {
			payload := decodeWSMessagePayload(msg)
			op := msg.Opcode
			if op == 0 {
				op = wsOpText
			}
			if err := writeWSFrame(conn, true, op, payload, false); err != nil {
				return
			}
			continue
		}
		// Wait for next client data message (answering Pings transparently).
		for {
			op, data, err := readWSMessage(rw.Reader)
			if err != nil {
				return
			}
			switch op {
			case wsOpPing:
				_ = writeWSFrame(conn, true, wsOpPong, data, false)
			case wsOpPong:
				continue
			case wsOpClose:
				_ = writeWSFrame(conn, true, wsOpClose, data, false)
				return
			default:
				// Client data message received; proceed to subsequent server frames.
				goto nextRecorded
			}
		}
	nextRecorded:
	}

	// Gracefully close after transcript completes.
	_ = writeWSFrame(conn, true, wsOpClose, []byte{0x03, 0xe8}, false)
}

func (s *Server) recordWebSocket(
	w http.ResponseWriter,
	r *http.Request,
	key string,
	cassettePath string,
	upstream *url.URL,
	redact map[string]bool,
) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusInternalServerError, map[string]any{"error": "websocket hijack unsupported"})
		return
	}

	upConn, err := dialUpstreamWS(upstream, s.allowInsecureTLS)
	if err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "dial upstream websocket: " + err.Error()})
		return
	}
	defer upConn.Close()

	targetPath := joinURLPath(upstream.Path, r.URL.Path)
	if targetPath == "" {
		targetPath = "/"
	}
	if r.URL.RawQuery != "" {
		targetPath += "?" + r.URL.RawQuery
	}

	var reqBuf strings.Builder
	reqBuf.WriteString("GET " + targetPath + " HTTP/1.1\r\n")
	reqBuf.WriteString("Host: " + upstream.Host + "\r\n")
	for k, vals := range r.Header {
		// Strip extensions (e.g. permessage-deflate) so recorded frames stay cleanly readable.
		if strings.EqualFold(k, "Host") || strings.EqualFold(k, "Sec-WebSocket-Extensions") {
			continue
		}
		for _, v := range vals {
			reqBuf.WriteString(k + ": " + v + "\r\n")
		}
	}
	reqBuf.WriteString("\r\n")
	if _, err := io.WriteString(upConn, reqBuf.String()); err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "write upstream ws handshake: " + err.Error()})
		return
	}

	upReader := bufio.NewReader(upConn)
	upResp, err := http.ReadResponse(upReader, r)
	if err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "read upstream ws handshake: " + err.Error()})
		return
	}
	if upResp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(upResp.Body)
		_ = upResp.Body.Close()
		for k, vals := range upResp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(upResp.StatusCode)
		_, _ = w.Write(body)
		return
	}

	clientConn, clientRW, err := hj.Hijack()
	if err != nil {
		s.errors.Add(1)
		return
	}
	defer clientConn.Close()

	var respHdr strings.Builder
	respHdr.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	for k, vals := range upResp.Header {
		for _, v := range vals {
			respHdr.WriteString(k + ": " + v + "\r\n")
		}
	}
	respHdr.WriteString("X-Midbox-Proxy: recorded\r\n")
	respHdr.WriteString("X-Midbox-Cassette-Key: " + key + "\r\n\r\n")
	if _, err := io.WriteString(clientRW, respHdr.String()); err != nil {
		return
	}
	if err := clientRW.Flush(); err != nil {
		return
	}

	start := time.Now()
	var (
		recMu        sync.Mutex
		transcript   []WSMessage
		clientWrite  sync.Mutex
		upWrite      sync.Mutex
		wg           sync.WaitGroup
		clientClosed = make(chan struct{})
		upClosed     = make(chan struct{})
	)
	recordMsg := func(dir string, op byte, data []byte) {
		m := WSMessage{
			Direction: dir,
			Opcode:    op,
			OffsetMs:  time.Since(start).Milliseconds(),
		}
		if op == wsOpText && utf8.Valid(data) {
			m.Text = string(data)
		} else {
			m.DataB64 = base64.StdEncoding.EncodeToString(data)
		}
		recMu.Lock()
		transcript = append(transcript, m)
		recMu.Unlock()
	}

	// Client -> Upstream
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(clientClosed)
		for {
			op, data, err := readWSMessage(clientRW.Reader)
			if err != nil {
				_ = upConn.Close()
				return
			}
			upWrite.Lock()
			werr := writeWSFrame(upConn, true, op, data, true)
			upWrite.Unlock()
			if werr != nil {
				return
			}
			if op == wsOpText || op == wsOpBinary {
				recordMsg("client", op, data)
			}
			if op == wsOpClose {
				return
			}
		}
	}()

	// Upstream -> Client
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(upClosed)
		for {
			op, data, err := readWSMessage(upReader)
			if err != nil {
				_ = clientConn.Close()
				return
			}
			clientWrite.Lock()
			werr := writeWSFrame(clientConn, true, op, data, false)
			clientWrite.Unlock()
			if werr != nil {
				return
			}
			if op == wsOpText || op == wsOpBinary {
				recordMsg("server", op, data)
			}
			if op == wsOpClose {
				return
			}
		}
	}()

	select {
	case <-clientClosed:
	case <-upClosed:
	}
	_ = upConn.Close()
	_ = clientConn.Close()
	wg.Wait()

	recMu.Lock()
	msgs := append([]WSMessage(nil), transcript...)
	recMu.Unlock()

	model := strings.TrimSpace(r.URL.Query().Get("model"))
	reqSummary, respSummary := formatWSTranscriptPreview(msgs)
	cassette := Cassette{
		Key:            key,
		Protocol:       "websocket",
		Method:         "WS",
		Path:           r.URL.Path,
		Query:          r.URL.RawQuery,
		Model:          model,
		Stream:         true,
		RequestHeaders: sanitizeHeaders(r.Header, redact),
		RequestBody:    reqSummary,
		StatusCode:     http.StatusSwitchingProtocols,
		ResponseHeader: sanitizeHeaders(upResp.Header, redact),
		ResponseBodyB6: base64.StdEncoding.EncodeToString([]byte(respSummary)),
		WSMessages:     msgs,
		DurationMs:     time.Since(start).Milliseconds(),
		RecordedAt:     time.Now().UTC(),
	}
	if err := fsutil.WriteJSONAtomic(cassettePath, cassette, 0o644); err == nil {
		s.recorded.Add(1)
	}
}

func dialUpstreamWS(upstream *url.URL, insecureTLS bool) (net.Conn, error) {
	scheme := strings.ToLower(upstream.Scheme)
	useTLS := scheme == "https" || scheme == "wss"
	host := upstream.Host
	if _, _, err := net.SplitHostPort(host); err != nil {
		if useTLS {
			host = net.JoinHostPort(host, "443")
		} else {
			host = net.JoinHostPort(host, "80")
		}
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second}
	if useTLS {
		serverName, _, err := net.SplitHostPort(host)
		if err != nil {
			serverName = upstream.Hostname()
		}
		return tls.DialWithDialer(dialer, "tcp", host, &tls.Config{
			ServerName:         serverName,
			InsecureSkipVerify: insecureTLS,
		})
	}
	return dialer.Dial("tcp", host)
}

func decodeWSMessagePayload(msg WSMessage) []byte {
	if msg.DataB64 != "" {
		if b, err := base64.StdEncoding.DecodeString(msg.DataB64); err == nil {
			return b
		}
	}
	return []byte(msg.Text)
}

func firstHeaderVal(h map[string][]string, name string) string {
	for k, vals := range h {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func formatWSTranscriptPreview(msgs []WSMessage) (clientJSON, serverJSON string) {
	clientItems := make([]WSMessage, 0)
	serverItems := make([]WSMessage, 0)
	for _, m := range msgs {
		if m.Direction == "client" {
			clientItems = append(clientItems, m)
		} else {
			serverItems = append(serverItems, m)
		}
	}
	cb, _ := json.MarshalIndent(clientItems, "", "  ")
	sb, _ := json.MarshalIndent(serverItems, "", "  ")
	return string(cb), string(sb)
}
