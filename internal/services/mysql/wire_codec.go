package mysql

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// MySQL client capability flags (Wire Protocol v10 / 4.1).
const (
	capLongPassword         uint32 = 1 << 0
	capFoundRows            uint32 = 1 << 1
	capLongFlag             uint32 = 1 << 2
	capConnectWithDB        uint32 = 1 << 3
	capProtocol41           uint32 = 1 << 9
	capSSL                  uint32 = 1 << 11
	capTransactions         uint32 = 1 << 13
	capSecureConnection     uint32 = 1 << 15
	capMultiStatements      uint32 = 1 << 16
	capMultiResults         uint32 = 1 << 17
	capPluginAuth           uint32 = 1 << 19
	capPluginAuthLenEncData uint32 = 1 << 21
)

// MySQL server status flags.
const (
	statusMoreResultsExists uint16 = 0x0008
)

// MySQL command bytes.
const (
	comQuit  byte = 0x01
	comQuery byte = 0x03
	comPing  byte = 0x0e
)

// MySQL packet header markers.
const (
	pktOK           byte = 0x00
	pktAuthMoreData byte = 0x01
	pktEOF          byte = 0xfe
	pktERR          byte = 0xff
)

const (
	maxPacketPayload = 16*1024*1024 - 1
	charsetUTF8MB4   = 45 // utf8mb4_general_ci (universal across 5.7, 8.0, 8.4)
)

// MySQL wire field types.
const (
	fieldTypeDecimal    byte = 0x00
	fieldTypeTiny       byte = 0x01
	fieldTypeShort      byte = 0x02
	fieldTypeLong       byte = 0x03
	fieldTypeFloat      byte = 0x04
	fieldTypeDouble     byte = 0x05
	fieldTypeNull       byte = 0x06
	fieldTypeTimestamp  byte = 0x07
	fieldTypeLongLong   byte = 0x08
	fieldTypeInt24      byte = 0x09
	fieldTypeDate       byte = 0x0a
	fieldTypeTime       byte = 0x0b
	fieldTypeDateTime   byte = 0x0c
	fieldTypeYear       byte = 0x0d
	fieldTypeVarchar    byte = 0x0f
	fieldTypeBit        byte = 0x10
	fieldTypeJSON       byte = 0xf5
	fieldTypeNewDecimal byte = 0xf6
	fieldTypeEnum       byte = 0xf7
	fieldTypeSet        byte = 0xf8
	fieldTypeTinyBlob   byte = 0xf9
	fieldTypeMediumBlob byte = 0xfa
	fieldTypeLongBlob   byte = 0xfb
	fieldTypeBlob       byte = 0xfc
	fieldTypeVarString  byte = 0xfd
	fieldTypeString     byte = 0xfe
	fieldTypeGeometry   byte = 0xff
)

const (
	colFlagUnsigned uint16 = 0x0020
	colFlagBinary   uint16 = 0x0080
)

type handshakeV10 struct {
	ProtocolVersion byte
	ServerVersion   string
	ConnID          uint32
	AuthData        []byte
	Capabilities    uint32
	Charset         byte
	StatusFlags     uint16
	AuthPlugin      string
}

type okPacket struct {
	AffectedRows uint64
	LastInsertID uint64
	StatusFlags  uint16
	Warnings     uint16
	Info         string
}

type colDef41 struct {
	Name       string
	FieldType  byte
	Flags      uint16
	Decimals   byte
	CharsetNum uint16
}

// MySQLError represents a structured wire-level ERR packet from MySQL.
type MySQLError struct {
	Code     uint16
	SQLState string
	Message  string
}

func (e *MySQLError) Error() string {
	if e.SQLState != "" {
		return fmt.Sprintf("ERROR %d (%s): %s", e.Code, e.SQLState, e.Message)
	}
	return fmt.Sprintf("ERROR %d: %s", e.Code, e.Message)
}

func readPacket(r io.Reader) ([]byte, byte, error) {
	var full []byte
	var lastSeq byte
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil, 0, err
		}
		length := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		lastSeq = hdr[3]
		chunk := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(r, chunk); err != nil {
				return nil, lastSeq, err
			}
		}
		if full == nil {
			full = chunk
		} else {
			full = append(full, chunk...)
		}
		if length < maxPacketPayload {
			return full, lastSeq, nil
		}
	}
}

func writePacket(w io.Writer, seq byte, payload []byte) (byte, error) {
	for {
		chunk := payload
		if len(chunk) > maxPacketPayload {
			chunk = payload[:maxPacketPayload]
		}
		var hdr [4]byte
		n := len(chunk)
		hdr[0] = byte(n)
		hdr[1] = byte(n >> 8)
		hdr[2] = byte(n >> 16)
		hdr[3] = seq
		seq++

		if _, err := w.Write(hdr[:]); err != nil {
			return seq, err
		}
		if len(chunk) > 0 {
			if _, err := w.Write(chunk); err != nil {
				return seq, err
			}
		}
		if len(payload) < maxPacketPayload {
			return seq, nil
		}
		payload = payload[maxPacketPayload:]
	}
}

func parseHandshakeV10(data []byte) (*handshakeV10, error) {
	if len(data) < 4 {
		return nil, errors.New("mysql handshake packet too short")
	}
	if data[0] == pktERR {
		return nil, parseERRPacket(data)
	}
	if data[0] != 10 {
		return nil, fmt.Errorf("unsupported mysql protocol version %d", data[0])
	}

	pos := 1
	nulIdx := bytes.IndexByte(data[pos:], 0)
	if nulIdx < 0 {
		return nil, errors.New("malformed mysql handshake server version")
	}
	h := &handshakeV10{
		ProtocolVersion: data[0],
		ServerVersion:   string(data[pos : pos+nulIdx]),
	}
	pos += nulIdx + 1

	if pos+4+8+1+2 > len(data) {
		return nil, errors.New("truncated mysql handshake body")
	}
	h.ConnID = binary.LittleEndian.Uint32(data[pos : pos+4])
	pos += 4

	authPart1 := append([]byte(nil), data[pos:pos+8]...)
	pos += 8
	pos++ // filler 0x00

	capLow := uint32(binary.LittleEndian.Uint16(data[pos : pos+2]))
	pos += 2
	h.Capabilities = capLow

	var authLen byte
	if pos < len(data) {
		if pos+1+2+2+1+10 > len(data) {
			return nil, errors.New("truncated mysql handshake extended fields")
		}
		h.Charset = data[pos]
		pos++
		h.StatusFlags = binary.LittleEndian.Uint16(data[pos : pos+2])
		pos += 2
		capHigh := uint32(binary.LittleEndian.Uint16(data[pos : pos+2]))
		pos += 2
		h.Capabilities |= capHigh << 16
		authLen = data[pos]
		pos++
		pos += 10 // reserved 10 zero bytes

		if h.Capabilities&capSecureConnection != 0 && pos < len(data) {
			part2Len := 13
			if int(authLen) > 8 {
				part2Len = int(authLen) - 8
				if part2Len < 13 {
					part2Len = 13
				}
			}
			if pos+part2Len > len(data) {
				part2Len = len(data) - pos
			}
			part2 := data[pos : pos+part2Len]
			pos += part2Len
			// Trim trailing NUL terminator from scramble part 2.
			part2 = bytes.TrimRight(part2, "\x00")
			h.AuthData = append(authPart1, part2...)
		} else {
			h.AuthData = authPart1
		}

		if h.Capabilities&capPluginAuth != 0 && pos < len(data) {
			rest := data[pos:]
			if idx := bytes.IndexByte(rest, 0); idx >= 0 {
				rest = rest[:idx]
			}
			h.AuthPlugin = string(rest)
		}
	} else {
		h.AuthData = authPart1
	}

	if h.AuthPlugin == "" {
		h.AuthPlugin = "mysql_native_password"
	}
	return h, nil
}

func buildSSLRequest(caps uint32) []byte {
	var buf [32]byte
	binary.LittleEndian.PutUint32(buf[0:4], caps)
	binary.LittleEndian.PutUint32(buf[4:8], maxPacketPayload)
	buf[8] = charsetUTF8MB4
	return buf[:]
}

func buildHandshakeResponse41(caps uint32, user string, authResp []byte, database, plugin string) []byte {
	var b bytes.Buffer
	var hdr [32]byte
	binary.LittleEndian.PutUint32(hdr[0:4], caps)
	binary.LittleEndian.PutUint32(hdr[4:8], maxPacketPayload)
	hdr[8] = charsetUTF8MB4
	b.Write(hdr[:])

	b.WriteString(user)
	b.WriteByte(0)

	if caps&capPluginAuthLenEncData != 0 {
		writeLenEncInt(&b, uint64(len(authResp)))
		b.Write(authResp)
	} else if caps&capSecureConnection != 0 {
		b.WriteByte(byte(len(authResp)))
		b.Write(authResp)
	} else {
		b.Write(authResp)
		b.WriteByte(0)
	}

	if caps&capConnectWithDB != 0 && database != "" {
		b.WriteString(database)
		b.WriteByte(0)
	}
	if caps&capPluginAuth != 0 && plugin != "" {
		b.WriteString(plugin)
		b.WriteByte(0)
	}
	return b.Bytes()
}

func scrambleAuthResponse(plugin, password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	switch plugin {
	case "caching_sha2_password":
		return scrambleSHA256(password, scramble)
	default:
		return scrambleNativePassword(password, scramble)
	}
}

func scrambleNativePassword(password string, scramble []byte) []byte {
	stage1 := sha1.Sum([]byte(password))
	stage2 := sha1.Sum(stage1[:])
	h := sha1.New()
	h.Write(scramble)
	h.Write(stage2[:])
	sum := h.Sum(nil)
	out := make([]byte, len(stage1))
	for i := range stage1 {
		out[i] = stage1[i] ^ sum[i]
	}
	return out
}

func scrambleSHA256(password string, scramble []byte) []byte {
	stage1 := sha256.Sum256([]byte(password))
	stage2 := sha256.Sum256(stage1[:])
	h := sha256.New()
	h.Write(stage2[:])
	h.Write(scramble)
	sum := h.Sum(nil)
	out := make([]byte, len(stage1))
	for i := range stage1 {
		out[i] = stage1[i] ^ sum[i]
	}
	return out
}

func parseERRPacket(data []byte) *MySQLError {
	if len(data) < 3 {
		return &MySQLError{Message: "malformed mysql ERR packet"}
	}
	code := binary.LittleEndian.Uint16(data[1:3])
	rest := data[3:]
	var state string
	if len(rest) >= 6 && rest[0] == '#' {
		state = string(rest[1:6])
		rest = rest[6:]
	}
	return &MySQLError{
		Code:     code,
		SQLState: state,
		Message:  string(rest),
	}
}

func parseOKPacket(data []byte) (okPacket, error) {
	if len(data) < 5 {
		return okPacket{}, errors.New("short mysql OK packet")
	}
	pos := 1
	affected, n, err := readLenEncInt(data[pos:])
	if err != nil {
		return okPacket{}, err
	}
	pos += n
	lastID, n, err := readLenEncInt(data[pos:])
	if err != nil {
		return okPacket{}, err
	}
	pos += n
	var status, warnings uint16
	if pos+4 <= len(data) {
		status = binary.LittleEndian.Uint16(data[pos : pos+2])
		warnings = binary.LittleEndian.Uint16(data[pos+2 : pos+4])
		pos += 4
	}
	var info string
	if pos < len(data) {
		info = strings.TrimSpace(string(data[pos:]))
	}
	return okPacket{
		AffectedRows: affected,
		LastInsertID: lastID,
		StatusFlags:  status,
		Warnings:     warnings,
		Info:         info,
	}, nil
}

func isEOFPacket(data []byte) bool {
	return len(data) > 0 && data[0] == pktEOF && len(data) < 9
}

func parseEOFStatus(data []byte) uint16 {
	if len(data) >= 5 {
		return binary.LittleEndian.Uint16(data[3:5])
	}
	return 0
}

func parseColumnDef41(data []byte) (colDef41, error) {
	pos := 0
	// catalog, schema, table, org_table, name, org_name (6 lenenc strings)
	var name string
	for i := 0; i < 6; i++ {
		s, n, err := readLenEncString(data[pos:])
		if err != nil {
			return colDef41{}, fmt.Errorf("parse column def field %d: %w", i, err)
		}
		if i == 4 {
			name = s
		}
		pos += n
	}
	// length of fixed-length fields (0x0c) + 12 bytes
	if pos+13 > len(data) {
		return colDef41{Name: name}, nil
	}
	pos++ // 0x0c
	charset := binary.LittleEndian.Uint16(data[pos : pos+2])
	pos += 2
	pos += 4 // column_length
	fieldType := data[pos]
	pos++
	flags := binary.LittleEndian.Uint16(data[pos : pos+2])
	pos += 2
	decimals := data[pos]
	return colDef41{
		Name:       name,
		FieldType:  fieldType,
		Flags:      flags,
		Decimals:   decimals,
		CharsetNum: charset,
	}, nil
}

func writeLenEncInt(b *bytes.Buffer, v uint64) {
	switch {
	case v < 251:
		b.WriteByte(byte(v))
	case v < 1<<16:
		b.WriteByte(0xfc)
		b.WriteByte(byte(v))
		b.WriteByte(byte(v >> 8))
	case v < 1<<24:
		b.WriteByte(0xfd)
		b.WriteByte(byte(v))
		b.WriteByte(byte(v >> 8))
		b.WriteByte(byte(v >> 16))
	default:
		b.WriteByte(0xfe)
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v)
		b.Write(buf[:])
	}
}

func readLenEncInt(data []byte) (uint64, int, error) {
	if len(data) == 0 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	switch b := data[0]; {
	case b < 0xfb:
		return uint64(b), 1, nil
	case b == 0xfc:
		if len(data) < 3 {
			return 0, 0, io.ErrUnexpectedEOF
		}
		return uint64(binary.LittleEndian.Uint16(data[1:3])), 3, nil
	case b == 0xfd:
		if len(data) < 4 {
			return 0, 0, io.ErrUnexpectedEOF
		}
		return uint64(data[1]) | uint64(data[2])<<8 | uint64(data[3])<<16, 4, nil
	case b == 0xfe:
		if len(data) < 9 {
			return 0, 0, io.ErrUnexpectedEOF
		}
		return binary.LittleEndian.Uint64(data[1:9]), 9, nil
	default:
		return 0, 0, fmt.Errorf("unexpected lenenc int marker 0x%02x", b)
	}
}

func readLenEncString(data []byte) (string, int, error) {
	n, hdr, err := readLenEncInt(data)
	if err != nil {
		return "", 0, err
	}
	end := hdr + int(n)
	if end > len(data) || end < hdr {
		return "", 0, io.ErrUnexpectedEOF
	}
	return string(data[hdr:end]), end, nil
}

func parseTextRow(data []byte, cols []colDef41) ([]any, error) {
	row := make([]any, len(cols))
	pos := 0
	for i, col := range cols {
		if pos >= len(data) {
			return nil, io.ErrUnexpectedEOF
		}
		if data[pos] == 0xfb {
			row[i] = nil
			pos++
			continue
		}
		raw, n, err := readLenEncString(data[pos:])
		if err != nil {
			return nil, err
		}
		pos += n
		row[i] = decodeTextValue(raw, col)
	}
	return row, nil
}

func decodeTextValue(raw string, col colDef41) any {
	switch col.FieldType {
	case fieldTypeTiny, fieldTypeShort, fieldTypeLong, fieldTypeLongLong, fieldTypeInt24, fieldTypeYear:
		if col.Flags&colFlagUnsigned != 0 {
			if u, err := strconv.ParseUint(raw, 10, 64); err == nil {
				if u <= 1<<63-1 {
					return int64(u)
				}
				return raw
			}
		}
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return v
		}
		return raw
	case fieldTypeFloat, fieldTypeDouble:
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
		return raw
	default:
		return raw
	}
}

func mysqlTypeName(ft byte, flags uint16) string {
	switch ft {
	case fieldTypeDecimal, fieldTypeNewDecimal:
		return "decimal"
	case fieldTypeTiny:
		return "tinyint"
	case fieldTypeShort:
		return "smallint"
	case fieldTypeInt24:
		return "mediumint"
	case fieldTypeLong:
		return "int"
	case fieldTypeLongLong:
		return "bigint"
	case fieldTypeFloat:
		return "float"
	case fieldTypeDouble:
		return "double"
	case fieldTypeNull:
		return "null"
	case fieldTypeTimestamp:
		return "timestamp"
	case fieldTypeDate:
		return "date"
	case fieldTypeTime:
		return "time"
	case fieldTypeDateTime:
		return "datetime"
	case fieldTypeYear:
		return "year"
	case fieldTypeBit:
		return "bit"
	case fieldTypeJSON:
		return "json"
	case fieldTypeEnum:
		return "enum"
	case fieldTypeSet:
		return "set"
	case fieldTypeTinyBlob, fieldTypeMediumBlob, fieldTypeLongBlob, fieldTypeBlob:
		if flags&colFlagBinary != 0 {
			return "blob"
		}
		return "text"
	case fieldTypeVarchar, fieldTypeVarString:
		return "varchar"
	case fieldTypeString:
		return "char"
	case fieldTypeGeometry:
		return "geometry"
	default:
		return fmt.Sprintf("type(%d)", ft)
	}
}
