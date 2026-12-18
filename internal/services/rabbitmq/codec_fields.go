package rabbitmq

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"time"
)

// Decimal represents an AMQP 0-9-1 decimal field value (scale + signed 32-bit value).
type Decimal struct {
	Scale uint8 `json:"scale"`
	Value int32 `json:"value"`
}

// FieldTable maps field names to AMQP typed values.
type FieldTable map[string]any

func cloneFieldTable(t FieldTable) FieldTable {
	if t == nil {
		return nil
	}
	out := make(FieldTable, len(t))
	for k, v := range t {
		out[k] = cloneFieldValue(v)
	}
	return out
}

func cloneFieldValue(v any) any {
	switch val := v.(type) {
	case FieldTable:
		return cloneFieldTable(val)
	case map[string]any:
		return cloneFieldTable(FieldTable(val))
	case []any:
		cp := make([]any, len(val))
		for i, e := range val {
			cp[i] = cloneFieldValue(e)
		}
		return cp
	case []byte:
		return append([]byte(nil), val...)
	default:
		return val
	}
}

// Writer builds AMQP binary payloads.
type Writer struct {
	b []byte
}

func (w *Writer) Bytes() []byte { return w.b }

func (w *Writer) U8(v uint8) { w.b = append(w.b, v) }

func (w *Writer) U16(v uint16) { w.b = binary.BigEndian.AppendUint16(w.b, v) }

func (w *Writer) U32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }

func (w *Writer) U64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }

func (w *Writer) I8(v int8) { w.b = append(w.b, byte(v)) }

func (w *Writer) I16(v int16) { w.b = binary.BigEndian.AppendUint16(w.b, uint16(v)) }

func (w *Writer) I32(v int32) { w.b = binary.BigEndian.AppendUint32(w.b, uint32(v)) }

func (w *Writer) I64(v int64) { w.b = binary.BigEndian.AppendUint64(w.b, uint64(v)) }

func (w *Writer) Bool(v bool) {
	if v {
		w.U8(1)
	} else {
		w.U8(0)
	}
}

func (w *Writer) Bits(bits ...bool) {
	var octet byte
	for i, b := range bits {
		if i > 0 && i%8 == 0 {
			w.U8(octet)
			octet = 0
		}
		if b {
			octet |= 1 << (uint(i) % 8)
		}
	}
	w.U8(octet)
}

func (w *Writer) ShortStr(s string) {
	if len(s) > 255 {
		s = s[:255]
	}
	w.U8(uint8(len(s)))
	w.b = append(w.b, s...)
}

func (w *Writer) LongStr(s string) {
	w.U32(uint32(len(s)))
	w.b = append(w.b, s...)
}

func (w *Writer) LongBytes(p []byte) {
	w.U32(uint32(len(p)))
	w.b = append(w.b, p...)
}

func (w *Writer) MethodHeader(classID, methodID uint16) {
	w.U16(classID)
	w.U16(methodID)
}

func (w *Writer) Table(t FieldTable) error {
	if len(t) == 0 {
		w.U32(0)
		return nil
	}
	var sub Writer
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		sub.ShortStr(k)
		if err := sub.FieldValue(t[k]); err != nil {
			return fmt.Errorf("encode table key %q: %w", k, err)
		}
	}
	w.LongBytes(sub.b)
	return nil
}

func (w *Writer) Array(arr []any) error {
	var sub Writer
	for _, elem := range arr {
		if err := sub.FieldValue(elem); err != nil {
			return err
		}
	}
	w.LongBytes(sub.b)
	return nil
}

func (w *Writer) FieldValue(v any) error {
	switch val := v.(type) {
	case nil:
		w.U8('V')
	case bool:
		w.U8('t')
		w.Bool(val)
	case int8:
		w.U8('b')
		w.I8(val)
	case uint8:
		w.U8('B')
		w.U8(val)
	case int16:
		w.U8('s')
		w.I16(val)
	case uint16:
		w.U8('u')
		w.U16(val)
	case int32:
		w.U8('I')
		w.I32(val)
	case uint32:
		w.U8('i')
		w.U32(val)
	case int:
		if val >= math.MinInt32 && val <= math.MaxInt32 {
			w.U8('I')
			w.I32(int32(val))
		} else {
			w.U8('l')
			w.I64(int64(val))
		}
	case int64:
		w.U8('l')
		w.I64(val)
	case uint64:
		w.U8('l')
		w.I64(int64(val))
	case float32:
		w.U8('f')
		w.U32(math.Float32bits(val))
	case float64:
		w.U8('d')
		w.U64(math.Float64bits(val))
	case Decimal:
		w.U8('D')
		w.U8(val.Scale)
		w.I32(val.Value)
	case string:
		w.U8('S')
		w.LongStr(val)
	case []byte:
		w.U8('x')
		w.LongBytes(val)
	case time.Time:
		w.U8('T')
		w.U64(uint64(val.Unix()))
	case FieldTable:
		w.U8('F')
		return w.Table(val)
	case map[string]any:
		w.U8('F')
		return w.Table(FieldTable(val))
	case []any:
		w.U8('A')
		return w.Array(val)
	default:
		// Fallback to string representation so JSON-decoded maps never break encoding.
		w.U8('S')
		w.LongStr(fmt.Sprintf("%v", val))
	}
	return nil
}

// Reader decodes AMQP binary payloads with bounds checking.
type Reader struct {
	b     []byte
	pos   int
	depth int
}

func NewReader(b []byte) *Reader { return &Reader{b: b} }

func (r *Reader) Remaining() int { return len(r.b) - r.pos }

func (r *Reader) need(n int) error {
	if n < 0 || r.pos+n > len(r.b) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (r *Reader) U8() (uint8, error) {
	if err := r.need(1); err != nil {
		return 0, err
	}
	v := r.b[r.pos]
	r.pos++
	return v, nil
}

func (r *Reader) Bool() (bool, error) {
	v, err := r.U8()
	return v != 0, err
}

func (r *Reader) U16() (uint16, error) {
	if err := r.need(2); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint16(r.b[r.pos : r.pos+2])
	r.pos += 2
	return v, nil
}

func (r *Reader) U32() (uint32, error) {
	if err := r.need(4); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])
	r.pos += 4
	return v, nil
}

func (r *Reader) U64() (uint64, error) {
	if err := r.need(8); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint64(r.b[r.pos : r.pos+8])
	r.pos += 8
	return v, nil
}

func (r *Reader) I8() (int8, error) {
	v, err := r.U8()
	return int8(v), err
}

func (r *Reader) I16() (int16, error) {
	v, err := r.U16()
	return int16(v), err
}

func (r *Reader) I32() (int32, error) {
	v, err := r.U32()
	return int32(v), err
}

func (r *Reader) I64() (int64, error) {
	v, err := r.U64()
	return int64(v), err
}

func (r *Reader) Bytes(n int) ([]byte, error) {
	if err := r.need(n); err != nil {
		return nil, err
	}
	out := make([]byte, n)
	copy(out, r.b[r.pos:r.pos+n])
	r.pos += n
	return out, nil
}

func (r *Reader) ShortStr() (string, error) {
	n, err := r.U8()
	if err != nil {
		return "", err
	}
	if err := r.need(int(n)); err != nil {
		return "", err
	}
	s := string(r.b[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *Reader) LongStr() (string, error) {
	n, err := r.U32()
	if err != nil {
		return "", err
	}
	if n > HardMaxFrameBytes {
		return "", errors.New("longstr too large")
	}
	if err := r.need(int(n)); err != nil {
		return "", err
	}
	s := string(r.b[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s, nil
}

func (r *Reader) LongBytes() ([]byte, error) {
	n, err := r.U32()
	if err != nil {
		return nil, err
	}
	if n > HardMaxFrameBytes {
		return nil, errors.New("longbytes too large")
	}
	return r.Bytes(int(n))
}

func (r *Reader) Table() (FieldTable, error) {
	if r.depth >= maxFieldNestingDepth {
		return nil, newConnectionError(ReplyFrameError, "field table nesting depth exceeded", 0, 0)
	}
	size, err := r.U32()
	if err != nil {
		return nil, err
	}
	if size == 0 {
		return nil, nil
	}
	if size > HardMaxFrameBytes {
		return nil, errors.New("field table too large")
	}
	if err := r.need(int(size)); err != nil {
		return nil, err
	}
	sub := &Reader{b: r.b[r.pos : r.pos+int(size)], depth: r.depth + 1}
	r.pos += int(size)

	table := make(FieldTable)
	for sub.Remaining() > 0 {
		key, err := sub.ShortStr()
		if err != nil {
			return nil, err
		}
		val, err := sub.FieldValue()
		if err != nil {
			return nil, fmt.Errorf("decode field %q: %w", key, err)
		}
		table[key] = val
	}
	return table, nil
}

func (r *Reader) Array() ([]any, error) {
	if r.depth >= maxFieldNestingDepth {
		return nil, newConnectionError(ReplyFrameError, "field array nesting depth exceeded", 0, 0)
	}
	size, err := r.U32()
	if err != nil {
		return nil, err
	}
	if size == 0 {
		return []any{}, nil
	}
	if size > HardMaxFrameBytes {
		return nil, errors.New("field array too large")
	}
	if err := r.need(int(size)); err != nil {
		return nil, err
	}
	sub := &Reader{b: r.b[r.pos : r.pos+int(size)], depth: r.depth + 1}
	r.pos += int(size)

	var out []any
	for sub.Remaining() > 0 {
		val, err := sub.FieldValue()
		if err != nil {
			return nil, err
		}
		out = append(out, val)
	}
	return out, nil
}

func (r *Reader) FieldValue() (any, error) {
	tag, err := r.U8()
	if err != nil {
		return nil, err
	}
	switch tag {
	case 't':
		return r.Bool()
	case 'b':
		return r.I8()
	case 'B':
		return r.U8()
	case 's', 'U':
		return r.I16()
	case 'u':
		return r.U16()
	case 'I':
		return r.I32()
	case 'i':
		return r.U32()
	case 'l', 'L':
		return r.I64()
	case 'f':
		bits, err := r.U32()
		return math.Float32frombits(bits), err
	case 'd':
		bits, err := r.U64()
		return math.Float64frombits(bits), err
	case 'D':
		scale, err := r.U8()
		if err != nil {
			return nil, err
		}
		val, err := r.I32()
		return Decimal{Scale: scale, Value: val}, err
	case 'S':
		return r.LongStr()
	case 'x':
		return r.LongBytes()
	case 'A':
		return r.Array()
	case 'T':
		sec, err := r.U64()
		if err != nil {
			return nil, err
		}
		return time.Unix(int64(sec), 0).UTC(), nil
	case 'F':
		return r.Table()
	case 'V':
		return nil, nil
	default:
		return nil, fmt.Errorf("unknown AMQP field value tag 0x%02x (%q)", tag, tag)
	}
}
