package postgres

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func writeMockPGMsg(w io.Writer, msgType byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := w.Write(payload)
		return err
	}
	return nil
}

func buildRowDescriptionPayload(cols []struct {
	name string
	oid  uint32
}) []byte {
	var buf bytes.Buffer
	var count [2]byte
	binary.BigEndian.PutUint16(count[:], uint16(len(cols)))
	buf.Write(count[:])
	for _, c := range cols {
		buf.WriteString(c.name)
		buf.WriteByte(0)
		var meta [18]byte
		binary.BigEndian.PutUint32(meta[6:10], c.oid)
		buf.Write(meta[:])
	}
	return buf.Bytes()
}

func buildDataRowPayload(vals []*string) []byte {
	var buf bytes.Buffer
	var count [2]byte
	binary.BigEndian.PutUint16(count[:], uint16(len(vals)))
	buf.Write(count[:])
	for _, v := range vals {
		var l [4]byte
		if v == nil {
			binary.BigEndian.PutUint32(l[:], 0xFFFFFFFF) // -1 = NULL
			buf.Write(l[:])
			continue
		}
		binary.BigEndian.PutUint32(l[:], uint32(len(*v)))
		buf.Write(l[:])
		buf.WriteString(*v)
	}
	return buf.Bytes()
}

func strPtr(s string) *string { return &s }

func TestWireClientFramingAndQuery(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	serverErrCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErrCh <- err
			return
		}
		defer conn.Close()

		// 1. Expect SSLRequest (8 bytes) and refuse SSL ('N')
		var sslReq [8]byte
		if _, err := io.ReadFull(conn, sslReq[:]); err != nil {
			serverErrCh <- err
			return
		}
		if binary.BigEndian.Uint32(sslReq[4:8]) != pgSSLRequestCode {
			serverErrCh <- errors.New("expected SSLRequest code")
			return
		}
		_, _ = conn.Write([]byte{'N'})

		// 2. Read StartupMessage
		var lenBuf [4]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			serverErrCh <- err
			return
		}
		startupLen := int(binary.BigEndian.Uint32(lenBuf[:]))
		startupBody := make([]byte, startupLen-4)
		if _, err := io.ReadFull(conn, startupBody); err != nil {
			serverErrCh <- err
			return
		}
		if binary.BigEndian.Uint32(startupBody[0:4]) != pgProtocolVersion30 {
			serverErrCh <- errors.New("unexpected protocol version")
			return
		}

		// 3. Send MD5 auth challenge
		salt := []byte{0x11, 0x22, 0x33, 0x44}
		authPayload := make([]byte, 8)
		binary.BigEndian.PutUint32(authPayload[0:4], 5)
		copy(authPayload[4:8], salt)
		_ = writeMockPGMsg(conn, 'R', authPayload)

		// Read PasswordMessage ('p')
		msgType, pwPayload, err := readMessage(conn)
		if err != nil || msgType != 'p' {
			serverErrCh <- errors.New("expected password message")
			return
		}
		gotHash := parseCString(pwPayload)
		wantHash := computeMD5Password("alice", "secret", salt)
		if gotHash != wantHash {
			serverErrCh <- errors.New("md5 password mismatch: " + gotHash)
			return
		}

		// AuthOk + ParameterStatus + ReadyForQuery
		_ = writeMockPGMsg(conn, 'R', []byte{0, 0, 0, 0})
		_ = writeMockPGMsg(conn, 'S', []byte("server_version\x0018.6\x00"))
		_ = writeMockPGMsg(conn, 'Z', []byte{'I'})

		// 4. Handle Query 1 (rows with truncation)
		msgType, _, err = readMessage(conn)
		if err != nil || msgType != 'Q' {
			serverErrCh <- errors.New("expected Simple Query")
			return
		}
		_ = writeMockPGMsg(conn, 'T', buildRowDescriptionPayload([]struct {
			name string
			oid  uint32
		}{
			{name: "id", oid: 23},
			{name: "active", oid: 16},
			{name: "score", oid: 701},
			{name: "note", oid: 25},
		}))
		_ = writeMockPGMsg(conn, 'D', buildDataRowPayload([]*string{strPtr("42"), strPtr("t"), strPtr("9.5"), nil}))
		_ = writeMockPGMsg(conn, 'D', buildDataRowPayload([]*string{strPtr("43"), strPtr("f"), strPtr("NaN"), strPtr("hello")}))
		_ = writeMockPGMsg(conn, 'C', []byte("SELECT 2\x00"))
		_ = writeMockPGMsg(conn, 'Z', []byte{'I'})

		// 5. Handle Query 2 (ErrorResponse)
		msgType, _, err = readMessage(conn)
		if err != nil || msgType != 'Q' {
			serverErrCh <- errors.New("expected second Simple Query")
			return
		}
		errPayload := []byte("SERROR\x00C42P01\x00Mrelation \"nope\" does not exist\x00HCheck table name\x00\x00")
		_ = writeMockPGMsg(conn, 'E', errPayload)
		_ = writeMockPGMsg(conn, 'Z', []byte{'I'})

		// 6. Expect Terminate ('X')
		msgType, _, _ = readMessage(conn)
		if msgType != 'X' {
			serverErrCh <- errors.New("expected terminate")
			return
		}
		serverErrCh <- nil
	}()

	tcpAddr := ln.Addr().(*net.TCPAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Dial(ctx, WireConfig{
		Host:     "127.0.0.1",
		Port:     tcpAddr.Port,
		User:     "alice",
		Password: "secret",
		Database: "midbox",
		TLSMode:  "prefer",
	})
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	if client.ServerParam("server_version") != "18.6" {
		t.Fatalf("expected server_version 18.6, got %q", client.ServerParam("server_version"))
	}
	if client.TLSActive() {
		t.Fatalf("expected plaintext fallback when server sent N")
	}

	// Query with limit=1 should keep 1 row and mark truncated=true
	res, err := client.QueryLimit(ctx, "SELECT * FROM demo", 1)
	if err != nil {
		t.Fatalf("QueryLimit failed: %v", err)
	}
	if !res.Truncated || len(res.Rows) != 1 || res.CommandTag != "SELECT 2" {
		t.Fatalf("unexpected query result: %+v", res)
	}
	if res.Columns[0].TypeName != "int4" || res.Columns[1].TypeName != "bool" || res.Columns[2].TypeName != "float8" {
		t.Fatalf("unexpected column types: %+v", res.Columns)
	}
	if res.Rows[0][0] != int64(42) || res.Rows[0][1] != true || res.Rows[0][2] != float64(9.5) || res.Rows[0][3] != nil {
		t.Fatalf("unexpected decoded row values: %#v", res.Rows[0])
	}

	// Error query should return structured *PGError
	_, err = client.Query(ctx, "SELECT * FROM nope")
	var pgErr *PGError
	if !errors.As(err, &pgErr) {
		t.Fatalf("expected *PGError, got %T (%v)", err, err)
	}
	if pgErr.Code != "42P01" || pgErr.Hint != "Check table name" || !strings.Contains(pgErr.Error(), "42P01") {
		t.Fatalf("unexpected PGError fields: %+v", pgErr)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := <-serverErrCh; err != nil {
		t.Fatalf("mock server error: %v", err)
	}
}

func TestWireClientSSLUpgrade(t *testing.T) {
	tlsCfg := core.DefaultServerTLSConfig()
	if tlsCfg == nil {
		t.Fatal("expected non-nil default server TLS config")
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		var sslReq [8]byte
		if _, err := io.ReadFull(conn, sslReq[:]); err != nil {
			return
		}
		_, _ = conn.Write([]byte{'S'})
		tlsConn := tls.Server(conn, tlsCfg)
		if err := tlsConn.Handshake(); err != nil {
			return
		}
		var lenBuf [4]byte
		if _, err := io.ReadFull(tlsConn, lenBuf[:]); err != nil {
			return
		}
		body := make([]byte, int(binary.BigEndian.Uint32(lenBuf[:]))-4)
		_, _ = io.ReadFull(tlsConn, body)

		_ = writeMockPGMsg(tlsConn, 'R', []byte{0, 0, 0, 0})
		_ = writeMockPGMsg(tlsConn, 'Z', []byte{'I'})
		_, _, _ = readMessage(tlsConn) // Q
		_ = writeMockPGMsg(tlsConn, 'C', []byte("SELECT 1\x00"))
		_ = writeMockPGMsg(tlsConn, 'Z', []byte{'I'})
		_, _, _ = readMessage(tlsConn) // X
	}()

	tcpAddr := ln.Addr().(*net.TCPAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Dial(ctx, WireConfig{
		Host:    "127.0.0.1",
		Port:    tcpAddr.Port,
		TLSMode: "require",
	})
	if err != nil {
		t.Fatalf("TLS Dial failed: %v", err)
	}
	defer client.Close()
	if !client.TLSActive() {
		t.Fatal("expected TLS to be active")
	}
	res, err := client.Query(ctx, "SELECT 1")
	if err != nil || res.CommandTag != "SELECT 1" {
		t.Fatalf("TLS Query failed: res=%+v err=%v", res, err)
	}
}

func TestOIDTypeName(t *testing.T) {
	cases := map[uint32]string{
		16:   "bool",
		20:   "int8",
		23:   "int4",
		25:   "text",
		1043: "varchar",
		1184: "timestamptz",
		1700: "numeric",
		2950: "uuid",
		3802: "jsonb",
		1009: "text[]",
		9999: "oid:9999",
	}
	for oid, want := range cases {
		if got := OIDTypeName(oid); got != want {
			t.Errorf("OIDTypeName(%d) = %q, want %q", oid, got, want)
		}
	}
}
