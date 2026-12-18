package postgres

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// PGError represents a structured PostgreSQL ErrorResponse ('E').
type PGError struct {
	Severity   string
	Code       string
	Message    string
	Detail     string
	Hint       string
	Position   string
	Where      string
	Schema     string
	Table      string
	Column     string
	Constraint string
}

func (e *PGError) Error() string {
	var b strings.Builder
	if e.Severity != "" {
		b.WriteString(e.Severity)
		b.WriteString(": ")
	}
	b.WriteString(e.Message)
	if e.Code != "" {
		b.WriteString(" (SQLSTATE ")
		b.WriteString(e.Code)
		b.WriteByte(')')
	}
	if e.Detail != "" {
		b.WriteString(" — ")
		b.WriteString(e.Detail)
	}
	if e.Hint != "" {
		b.WriteString(" [hint: ")
		b.WriteString(e.Hint)
		b.WriteByte(']')
	}
	return b.String()
}

func computeMD5Password(user, password string, salt []byte) string {
	inner := md5.Sum([]byte(password + user))
	innerHex := hex.EncodeToString(inner[:])
	outerInput := make([]byte, 0, len(innerHex)+len(salt))
	outerInput = append(outerInput, innerHex...)
	outerInput = append(outerInput, salt...)
	outer := md5.Sum(outerInput)
	return "md5" + hex.EncodeToString(outer[:])
}

func encodeStartupMessage(user, database, appName string) []byte {
	var body bytes.Buffer
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], pgProtocolVersion30)
	body.Write(proto[:])

	writeKV := func(k, v string) {
		body.WriteString(k)
		body.WriteByte(0)
		body.WriteString(v)
		body.WriteByte(0)
	}
	writeKV("user", user)
	if database != "" {
		writeKV("database", database)
	}
	if appName != "" {
		writeKV("application_name", appName)
	}
	writeKV("client_encoding", "UTF8")
	body.WriteByte(0)

	out := make([]byte, 4+body.Len())
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	copy(out[4:], body.Bytes())
	return out
}

func writePasswordMessage(w io.Writer, password string) error {
	length := uint32(4 + len(password) + 1)
	var hdr [5]byte
	hdr[0] = 'p'
	binary.BigEndian.PutUint32(hdr[1:5], length)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := io.WriteString(w, password); err != nil {
		return err
	}
	_, err := w.Write([]byte{0})
	return err
}

func writeSimpleQuery(w io.Writer, sql string) error {
	length := uint32(4 + len(sql) + 1)
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], length)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := io.WriteString(w, sql); err != nil {
		return err
	}
	_, err := w.Write([]byte{0})
	return err
}

func readMessage(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	msgType := hdr[0]
	msgLen := int(binary.BigEndian.Uint32(hdr[1:5]))
	if msgLen < 4 || msgLen > maxWireMessageSize {
		return 0, nil, fmt.Errorf("invalid postgres wire message length %d for type %q", msgLen, msgType)
	}
	payloadLen := msgLen - 4
	if payloadLen == 0 {
		return msgType, nil, nil
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return msgType, payload, nil
}

func parseRowDescription(payload []byte) ([]ColumnInfo, error) {
	if len(payload) < 2 {
		return nil, errors.New("malformed RowDescription payload")
	}
	numCols := int(binary.BigEndian.Uint16(payload[0:2]))
	cols := make([]ColumnInfo, 0, numCols)
	pos := 2
	for i := 0; i < numCols; i++ {
		nul := bytes.IndexByte(payload[pos:], 0)
		if nul < 0 {
			return nil, errors.New("unterminated column name in RowDescription")
		}
		name := string(payload[pos : pos+nul])
		pos += nul + 1
		if pos+18 > len(payload) {
			return nil, errors.New("truncated column metadata in RowDescription")
		}
		// tableOID(4), attrNum(2), typeOID(4), typeSize(2), typeMod(4), formatCode(2)
		typeOID := binary.BigEndian.Uint32(payload[pos+6 : pos+10])
		pos += 18
		cols = append(cols, ColumnInfo{
			Name:     name,
			TypeOID:  typeOID,
			TypeName: OIDTypeName(typeOID),
		})
	}
	return cols, nil
}

func parseDataRow(payload []byte, cols []ColumnInfo) ([]any, error) {
	if len(payload) < 2 {
		return nil, errors.New("malformed DataRow payload")
	}
	numCols := int(binary.BigEndian.Uint16(payload[0:2]))
	row := make([]any, numCols)
	pos := 2
	for i := 0; i < numCols; i++ {
		if pos+4 > len(payload) {
			return nil, errors.New("truncated column length in DataRow")
		}
		valLen := int32(binary.BigEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if valLen == -1 {
			row[i] = nil
			continue
		}
		if valLen < 0 || pos+int(valLen) > len(payload) {
			return nil, errors.New("invalid column length in DataRow")
		}
		raw := string(payload[pos : pos+int(valLen)])
		pos += int(valLen)

		var oid uint32
		if i < len(cols) {
			oid = cols[i].TypeOID
		}
		row[i] = decodeTextValue(raw, oid)
	}
	return row, nil
}

func decodeTextValue(raw string, oid uint32) any {
	switch oid {
	case 16: // bool
		if raw == "t" || raw == "true" {
			return true
		}
		if raw == "f" || raw == "false" {
			return false
		}
		return raw
	case 21, 23, 20: // int2, int4, int8
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return v
		}
		return raw
	case 700, 701: // float4, float8
		if v, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			return v
		}
		return raw
	default:
		return raw
	}
}

func parseErrorResponse(payload []byte) *PGError {
	pgErr := &PGError{}
	pos := 0
	for pos < len(payload) {
		fieldType := payload[pos]
		pos++
		if fieldType == 0 {
			break
		}
		nul := bytes.IndexByte(payload[pos:], 0)
		var val string
		if nul < 0 {
			val = string(payload[pos:])
			pos = len(payload)
		} else {
			val = string(payload[pos : pos+nul])
			pos += nul + 1
		}
		switch fieldType {
		case 'S', 'V':
			if pgErr.Severity == "" || fieldType == 'V' {
				pgErr.Severity = val
			}
		case 'C':
			pgErr.Code = val
		case 'M':
			pgErr.Message = val
		case 'D':
			pgErr.Detail = val
		case 'H':
			pgErr.Hint = val
		case 'P':
			pgErr.Position = val
		case 'W':
			pgErr.Where = val
		case 's':
			pgErr.Schema = val
		case 't':
			pgErr.Table = val
		case 'c':
			pgErr.Column = val
		case 'n':
			pgErr.Constraint = val
		}
	}
	if pgErr.Message == "" {
		pgErr.Message = "unknown PostgreSQL error"
	}
	return pgErr
}

func parseParamStatus(payload []byte) (string, string) {
	first := bytes.IndexByte(payload, 0)
	if first < 0 {
		return "", ""
	}
	k := string(payload[:first])
	rest := payload[first+1:]
	second := bytes.IndexByte(rest, 0)
	if second < 0 {
		return k, string(rest)
	}
	return k, string(rest[:second])
}

func parseCString(payload []byte) string {
	if idx := bytes.IndexByte(payload, 0); idx >= 0 {
		return string(payload[:idx])
	}
	return string(payload)
}

// OIDTypeName maps common PostgreSQL built-in type OIDs to readable type names.
func OIDTypeName(oid uint32) string {
	switch oid {
	case 16:
		return "bool"
	case 17:
		return "bytea"
	case 18:
		return "char"
	case 19:
		return "name"
	case 20:
		return "int8"
	case 21:
		return "int2"
	case 23:
		return "int4"
	case 25:
		return "text"
	case 26:
		return "oid"
	case 114:
		return "json"
	case 142:
		return "xml"
	case 199:
		return "json[]"
	case 600:
		return "point"
	case 650:
		return "cidr"
	case 700:
		return "float4"
	case 701:
		return "float8"
	case 790:
		return "money"
	case 829:
		return "macaddr"
	case 869:
		return "inet"
	case 1000:
		return "bool[]"
	case 1005:
		return "int2[]"
	case 1007:
		return "int4[]"
	case 1009:
		return "text[]"
	case 1015:
		return "varchar[]"
	case 1016:
		return "int8[]"
	case 1021:
		return "float4[]"
	case 1022:
		return "float8[]"
	case 1028:
		return "oid[]"
	case 1042:
		return "bpchar"
	case 1043:
		return "varchar"
	case 1082:
		return "date"
	case 1083:
		return "time"
	case 1114:
		return "timestamp"
	case 1115:
		return "timestamp[]"
	case 1184:
		return "timestamptz"
	case 1185:
		return "timestamptz[]"
	case 1186:
		return "interval"
	case 1231:
		return "numeric[]"
	case 1266:
		return "timetz"
	case 1560:
		return "bit"
	case 1562:
		return "varbit"
	case 1700:
		return "numeric"
	case 2950:
		return "uuid"
	case 2951:
		return "uuid[]"
	case 3802:
		return "jsonb"
	case 3807:
		return "jsonb[]"
	default:
		return fmt.Sprintf("oid:%d", oid)
	}
}
