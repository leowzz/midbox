package mqtt

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const wsMagicGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// wsConn wraps an upgraded TCP net.Conn with transparent RFC 6455 binary framing.
type wsConn struct {
	net.Conn
	br      *bufio.Reader
	writeMu sync.Mutex
	buf     []byte
}

// upgradeWebSocket performs an RFC 6455 handshake on an HTTP GET upgrade request
// already buffered in br, returning a net.Conn carrying raw MQTT bytes over WS binary frames.
func upgradeWebSocket(conn net.Conn, br *bufio.Reader) (*wsConn, error) {
	req, err := http.ReadRequest(br)
	if err != nil {
		return nil, fmt.Errorf("ws read request: %w", err)
	}
	if !strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
		_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		return nil, errors.New("ws: missing Upgrade: websocket header")
	}
	key := strings.TrimSpace(req.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		return nil, errors.New("ws: missing Sec-WebSocket-Key")
	}

	h := sha1.Sum([]byte(key + wsMagicGUID))
	accept := base64.StdEncoding.EncodeToString(h[:])

	var subproto string
	if protoHdr := req.Header.Get("Sec-WebSocket-Protocol"); protoHdr != "" {
		parts := strings.Split(protoHdr, ",")
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "mqtt" || p == "mqttv3.1" {
				subproto = p
				break
			}
		}
		if subproto == "" && len(parts) > 0 {
			subproto = strings.TrimSpace(parts[0])
		}
	}

	var resp strings.Builder
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	resp.WriteString("Sec-WebSocket-Accept: ")
	resp.WriteString(accept)
	resp.WriteString("\r\n")
	if subproto != "" {
		resp.WriteString("Sec-WebSocket-Protocol: ")
		resp.WriteString(subproto)
		resp.WriteString("\r\n")
	}
	resp.WriteString("\r\n")

	if _, err := io.WriteString(conn, resp.String()); err != nil {
		return nil, err
	}
	return &wsConn{Conn: conn, br: br}, nil
}

func (w *wsConn) Read(p []byte) (int, error) {
	for len(w.buf) == 0 {
		var hdr [2]byte
		if _, err := io.ReadFull(w.br, hdr[:]); err != nil {
			return 0, err
		}
		opcode := hdr[0] & 0x0F
		masked := (hdr[1] & 0x80) != 0
		plen := uint64(hdr[1] & 0x7F)

		switch plen {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return 0, err
			}
			plen = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return 0, err
			}
			plen = binary.BigEndian.Uint64(ext[:])
		}
		if plen > maxPacketBodySize+64*1024 {
			return 0, ErrPacketTooLarge
		}

		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(w.br, mask[:]); err != nil {
				return 0, err
			}
		}

		payload := make([]byte, plen)
		if plen > 0 {
			if _, err := io.ReadFull(w.br, payload); err != nil {
				return 0, err
			}
			if masked {
				for i := range payload {
					payload[i] ^= mask[i&3]
				}
			}
		}

		switch opcode {
		case 0x08: // Close
			_ = w.writeFrame(0x08, nil)
			return 0, io.EOF
		case 0x09: // Ping -> Pong
			_ = w.writeFrame(0x0A, payload)
		case 0x0A: // Pong
			continue
		case 0x00, 0x01, 0x02: // Continuation, Text, Binary
			if len(payload) > 0 {
				w.buf = payload
			}
		default:
			return 0, ErrMalformedPacket
		}
	}

	n := copy(p, w.buf)
	w.buf = w.buf[n:]
	return n, nil
}

func (w *wsConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := w.writeFrame(0x02, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *wsConn) writeFrame(opcode byte, payload []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	var hdr [10]byte
	hdr[0] = 0x80 | (opcode & 0x0F)
	n := len(payload)
	var hdrLen int
	switch {
	case n < 126:
		hdr[1] = byte(n)
		hdrLen = 2
	case n <= 0xFFFF:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hdrLen = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hdrLen = 10
	}

	if _, err := w.Conn.Write(hdr[:hdrLen]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.Conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (w *wsConn) SetDeadline(t time.Time) error      { return w.Conn.SetDeadline(t) }
func (w *wsConn) SetReadDeadline(t time.Time) error  { return w.Conn.SetReadDeadline(t) }
func (w *wsConn) SetWriteDeadline(t time.Time) error { return w.Conn.SetWriteDeadline(t) }
