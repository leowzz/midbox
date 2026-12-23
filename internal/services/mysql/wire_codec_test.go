package mysql

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"strconv"
	"testing"
	"time"
)

func TestLenEncRoundTrip(t *testing.T) {
	values := []uint64{0, 1, 250, 251, 65535, 65536, 16777215, 16777216, 1 << 40}
	for _, want := range values {
		var buf bytes.Buffer
		writeLenEncInt(&buf, want)
		got, n, err := readLenEncInt(buf.Bytes())
		if err != nil {
			t.Fatalf("readLenEncInt(%d): %v", want, err)
		}
		if got != want || n != buf.Len() {
			t.Fatalf("lenenc(%d): got=%d n=%d wantLen=%d", want, got, n, buf.Len())
		}
	}
}

func TestParseERRAndOKPackets(t *testing.T) {
	errPkt := append([]byte{pktERR, 0x26, 0x04}, []byte("#23000Duplicate entry 'a' for key 'users.email'")...)
	myErr := parseERRPacket(errPkt)
	if myErr.Code != 1062 || myErr.SQLState != "23000" || myErr.Message != "Duplicate entry 'a' for key 'users.email'" {
		t.Fatalf("unexpected parsed ERR: %+v", myErr)
	}

	var okBuf bytes.Buffer
	okBuf.WriteByte(pktOK)
	writeLenEncInt(&okBuf, 3)
	writeLenEncInt(&okBuf, 42)
	var tail [4]byte
	binary.LittleEndian.PutUint16(tail[0:2], 0x0002)
	binary.LittleEndian.PutUint16(tail[2:4], 0)
	okBuf.Write(tail[:])
	ok, err := parseOKPacket(okBuf.Bytes())
	if err != nil {
		t.Fatalf("parseOKPacket: %v", err)
	}
	if ok.AffectedRows != 3 || ok.LastInsertID != 42 || ok.StatusFlags != 0x0002 {
		t.Fatalf("unexpected OK packet: %+v", ok)
	}
}

func TestScrambleHelpers(t *testing.T) {
	scramble := []byte("12345678901234567890")
	if got := scrambleAuthResponse("mysql_native_password", "", scramble); got != nil {
		t.Fatalf("expected nil response for empty password, got %x", got)
	}
	native := scrambleAuthResponse("mysql_native_password", "secret", scramble)
	if len(native) != 20 {
		t.Fatalf("expected 20-byte native scramble, got %d", len(native))
	}
	sha2 := scrambleAuthResponse("caching_sha2_password", "secret", scramble)
	if len(sha2) != 32 {
		t.Fatalf("expected 32-byte caching_sha2 scramble, got %d", len(sha2))
	}
}

func TestWireClientMockRoundTrip(t *testing.T) {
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

		// 1. Send Initial Handshake v10
		var hs bytes.Buffer
		hs.WriteByte(10)
		hs.WriteString("8.4.8")
		hs.WriteByte(0)
		var connID [4]byte
		binary.LittleEndian.PutUint32(connID[:], 7)
		hs.Write(connID[:])
		hs.WriteString("12345678")
		hs.WriteByte(0)
		caps := capLongPassword | capProtocol41 | capSecureConnection | capPluginAuth | capConnectWithDB
		var capLow [2]byte
		binary.LittleEndian.PutUint16(capLow[:], uint16(caps))
		hs.Write(capLow[:])
		hs.WriteByte(charsetUTF8MB4)
		hs.Write([]byte{0x02, 0x00}) // status
		var capHigh [2]byte
		binary.LittleEndian.PutUint16(capHigh[:], uint16(caps>>16))
		hs.Write(capHigh[:])
		hs.WriteByte(21)
		hs.Write(make([]byte, 10))
		hs.WriteString("901234567890")
		hs.WriteByte(0)
		hs.WriteString("mysql_native_password")
		hs.WriteByte(0)
		_, _ = writePacket(conn, 0, hs.Bytes())

		// 2. Read HandshakeResponse41 and reply OK
		_, seq, err := readPacket(conn)
		if err != nil {
			return
		}
		_, _ = writePacket(conn, seq+1, []byte{pktOK, 0, 0, 0x02, 0x00, 0, 0})

		// 3. Handle commands loop
		for {
			pkt, _, err := readPacket(conn)
			if err != nil || len(pkt) == 0 {
				return
			}
			switch pkt[0] {
			case comPing:
				_, _ = writePacket(conn, 1, []byte{pktOK, 0, 0, 0x02, 0x00, 0, 0})
			case comQuery:
				sql := string(pkt[1:])
				if sql == "SELECT 1 AS n, NULL AS empty_col" {
					_, _ = writePacket(conn, 1, []byte{2})
					_, _ = writePacket(conn, 2, mockColDef("n", fieldTypeLongLong))
					_, _ = writePacket(conn, 3, mockColDef("empty_col", fieldTypeVarString))
					_, _ = writePacket(conn, 4, []byte{pktEOF, 0, 0, 0x02, 0x00})
					var row bytes.Buffer
					row.WriteByte(1)
					row.WriteByte('1')
					row.WriteByte(0xfb)
					_, _ = writePacket(conn, 5, row.Bytes())
					_, _ = writePacket(conn, 6, []byte{pktEOF, 0, 0, 0x02, 0x00})
				} else {
					errPkt := append([]byte{pktERR, 0x26, 0x04}, []byte("#23000Duplicate entry")...)
					_, _ = writePacket(conn, 1, errPkt)
				}
			case comQuit:
				return
			}
		}
	}()

	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c, err := Dial(ctx, WireConfig{
		Host:     host,
		Port:     port,
		User:     "root",
		Database: "midbox",
		TLSMode:  "disable",
	})
	if err != nil {
		t.Fatalf("Dial mock mysql: %v", err)
	}
	defer c.Close()

	if c.ServerVersion() != "8.4.8" {
		t.Fatalf("unexpected ServerVersion: %q", c.ServerVersion())
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	res, err := c.Query(ctx, "SELECT 1 AS n, NULL AS empty_col")
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(res.Columns) != 2 || res.Columns[0].Name != "n" || res.Columns[0].TypeName != "bigint" {
		t.Fatalf("unexpected columns: %+v", res.Columns)
	}
	if len(res.Rows) != 1 || res.Rows[0][0] != int64(1) || res.Rows[0][1] != nil {
		t.Fatalf("unexpected rows: %+v", res.Rows)
	}

	_, err = c.Query(ctx, "BAD SQL")
	if err == nil {
		t.Fatalf("expected error from mock ERR packet")
	}
}

func mockColDef(name string, fieldType byte) []byte {
	var b bytes.Buffer
	for _, s := range []string{"def", "midbox", "t", "t", name, name} {
		writeLenEncInt(&b, uint64(len(s)))
		b.WriteString(s)
	}
	b.WriteByte(0x0c)
	b.Write([]byte{charsetUTF8MB4, 0}) // charset
	b.Write([]byte{20, 0, 0, 0})       // col len
	b.WriteByte(fieldType)
	b.Write([]byte{0, 0}) // flags
	b.WriteByte(0)        // decimals
	b.Write([]byte{0, 0}) // filler
	return b.Bytes()
}
