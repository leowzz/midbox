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

// AMQP 0-9-1 Protocol Header.
var ProtocolHeader = [8]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}

// Frame types.
const (
	FrameMethod    byte = 1
	FrameHeader    byte = 2
	FrameBody      byte = 3
	FrameHeartbeat byte = 8
	FrameEnd       byte = 0xCE
)

// Frame size limits.
const (
	DefaultFrameMax      uint32 = 131072           // 128 KiB
	MinFrameMax          uint32 = 4096             // AMQP 0-9-1 minimum frame-max
	HardMaxFrameBytes    uint32 = 16 * 1024 * 1024 // 16 MiB safety cap
	DefaultChannelMax    uint16 = 2047
	DefaultHeartbeat     uint16 = 60
	maxFieldNestingDepth int    = 32
)

// Class IDs.
const (
	ClassConnection uint16 = 10
	ClassChannel    uint16 = 20
	ClassExchange   uint16 = 40
	ClassQueue      uint16 = 50
	ClassBasic      uint16 = 60
	ClassConfirm    uint16 = 85
)

// Method IDs.
const (
	// Connection (10)
	MethodConnectionStart   uint16 = 10
	MethodConnectionStartOk uint16 = 11
	MethodConnectionTune    uint16 = 30
	MethodConnectionTuneOk  uint16 = 31
	MethodConnectionOpen    uint16 = 40
	MethodConnectionOpenOk  uint16 = 41
	MethodConnectionClose   uint16 = 50
	MethodConnectionCloseOk uint16 = 51

	// Channel (20)
	MethodChannelOpen    uint16 = 10
	MethodChannelOpenOk  uint16 = 11
	MethodChannelFlow    uint16 = 20
	MethodChannelFlowOk  uint16 = 21
	MethodChannelClose   uint16 = 40
	MethodChannelCloseOk uint16 = 41

	// Exchange (40)
	MethodExchangeDeclare   uint16 = 10
	MethodExchangeDeclareOk uint16 = 11
	MethodExchangeDelete    uint16 = 20
	MethodExchangeDeleteOk  uint16 = 21

	// Queue (50)
	MethodQueueDeclare   uint16 = 10
	MethodQueueDeclareOk uint16 = 11
	MethodQueueBind      uint16 = 20
	MethodQueueBindOk    uint16 = 21
	MethodQueuePurge     uint16 = 30
	MethodQueuePurgeOk   uint16 = 31
	MethodQueueDelete    uint16 = 40
	MethodQueueDeleteOk  uint16 = 41
	MethodQueueUnbind    uint16 = 50
	MethodQueueUnbindOk  uint16 = 51

	// Basic (60)
	MethodBasicQos          uint16 = 10
	MethodBasicQosOk        uint16 = 11
	MethodBasicConsume      uint16 = 20
	MethodBasicConsumeOk    uint16 = 21
	MethodBasicCancel       uint16 = 30
	MethodBasicCancelOk     uint16 = 31
	MethodBasicPublish      uint16 = 40
	MethodBasicReturn       uint16 = 50
	MethodBasicDeliver      uint16 = 60
	MethodBasicGet          uint16 = 70
	MethodBasicGetOk        uint16 = 71
	MethodBasicGetEmpty     uint16 = 72
	MethodBasicAck          uint16 = 80
	MethodBasicReject       uint16 = 90
	MethodBasicRecoverAsync uint16 = 100
	MethodBasicRecover      uint16 = 110
	MethodBasicRecoverOk    uint16 = 111
	MethodBasicNack         uint16 = 120

	// Confirm (85)
	MethodConfirmSelect   uint16 = 10
	MethodConfirmSelectOk uint16 = 11
)

// AMQP 0-9-1 reply codes.
const (
	ReplySuccess            uint16 = 200
	ReplyContentTooLarge    uint16 = 311
	ReplyNoRoute            uint16 = 312
	ReplyNoConsumers        uint16 = 313
	ReplyConnectionForced   uint16 = 320
	ReplyInvalidPath        uint16 = 402
	ReplyAccessRefused      uint16 = 403
	ReplyNotFound           uint16 = 404
	ReplyResourceLocked     uint16 = 405
	ReplyPreconditionFailed uint16 = 406
	ReplyFrameError         uint16 = 501
	ReplySyntaxError        uint16 = 502
	ReplyCommandInvalid     uint16 = 503
	ReplyChannelError       uint16 = 504
	ReplyUnexpectedFrame    uint16 = 505
	ReplyNotImplemented     uint16 = 540
	ReplyInternalError      uint16 = 541
)

// AMQPError represents a protocol-level channel or connection exception.
type AMQPError struct {
	Code       uint16
	Text       string
	ClassID    uint16
	MethodID   uint16
	Connection bool // true -> Connection.Close, false -> Channel.Close
}

func (e *AMQPError) Error() string {
	return fmt.Sprintf("AMQP %d: %s (class=%d, method=%d)", e.Code, e.Text, e.ClassID, e.MethodID)
}

func newChannelError(code uint16, text string, classID, methodID uint16) *AMQPError {
	return &AMQPError{Code: code, Text: text, ClassID: classID, MethodID: methodID, Connection: false}
}

func newConnectionError(code uint16, text string, classID, methodID uint16) *AMQPError {
	return &AMQPError{Code: code, Text: text, ClassID: classID, MethodID: methodID, Connection: true}
}

// Decimal represents an AMQP 0-9-1 decimal field value (scale + signed 32-bit value).
type Decimal struct {
	Scale uint8 `json:"scale"`
	Value int32 `json:"value"`
}

// FieldTable maps field names to AMQP typed values.
type FieldTable map[string]any

// Frame is a decoded AMQP 0-9-1 wire frame.
type Frame struct {
	Type    byte
	Channel uint16
	Payload []byte
}

// ReadFrame reads a single AMQP 0-9-1 frame from r.
func ReadFrame(r io.Reader, maxPayload uint32) (Frame, error) {
	var hdr [7]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	fType := hdr[0]
	channel := binary.BigEndian.Uint16(hdr[1:3])
	size := binary.BigEndian.Uint32(hdr[3:7])

	limit := maxPayload
	if limit == 0 || limit > HardMaxFrameBytes {
		limit = HardMaxFrameBytes
	}
	if size > limit {
		return Frame{}, newConnectionError(ReplyFrameError, fmt.Sprintf("frame payload size %d exceeds limit %d", size, limit), 0, 0)
	}

	var payload []byte
	if size > 0 {
		payload = make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
	}
	var end [1]byte
	if _, err := io.ReadFull(r, end[:]); err != nil {
		return Frame{}, err
	}
	if end[0] != FrameEnd {
		return Frame{}, newConnectionError(ReplyFrameError, fmt.Sprintf("invalid frame end octet 0x%02x", end[0]), 0, 0)
	}
	return Frame{
		Type:    fType,
		Channel: channel,
		Payload: payload,
	}, nil
}

// EncodeFrame builds the raw wire bytes for an AMQP 0-9-1 frame.
func EncodeFrame(fType byte, channel uint16, payload []byte) []byte {
	out := make([]byte, 7+len(payload)+1)
	out[0] = fType
	binary.BigEndian.PutUint16(out[1:3], channel)
	binary.BigEndian.PutUint32(out[3:7], uint32(len(payload)))
	copy(out[7:], payload)
	out[len(out)-1] = FrameEnd
	return out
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

// BasicProperties holds AMQP 0-9-1 Basic content header properties.
type BasicProperties struct {
	ContentType     string     `json:"content_type,omitempty"`
	ContentEncoding string     `json:"content_encoding,omitempty"`
	Headers         FieldTable `json:"headers,omitempty"`
	DeliveryMode    uint8      `json:"delivery_mode,omitempty"`
	Priority        uint8      `json:"priority,omitempty"`
	CorrelationID   string     `json:"correlation_id,omitempty"`
	ReplyTo         string     `json:"reply_to,omitempty"`
	Expiration      string     `json:"expiration,omitempty"`
	MessageID       string     `json:"message_id,omitempty"`
	Timestamp       uint64     `json:"timestamp,omitempty"`
	Type            string     `json:"type,omitempty"`
	UserID          string     `json:"user_id,omitempty"`
	AppID           string     `json:"app_id,omitempty"`
	ClusterID       string     `json:"cluster_id,omitempty"`
}

func (p BasicProperties) Clone() BasicProperties {
	cp := p
	if p.Headers != nil {
		cp.Headers = cloneFieldTable(p.Headers)
	}
	return cp
}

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

// EncodeHeaderPayload builds the AMQP Content Header frame payload for Basic class (60).
func EncodeHeaderPayload(bodySize uint64, p BasicProperties) ([]byte, error) {
	var flags uint16
	var props Writer

	if p.ContentType != "" {
		flags |= 1 << 15
		props.ShortStr(p.ContentType)
	}
	if p.ContentEncoding != "" {
		flags |= 1 << 14
		props.ShortStr(p.ContentEncoding)
	}
	if len(p.Headers) > 0 {
		flags |= 1 << 13
		if err := props.Table(p.Headers); err != nil {
			return nil, err
		}
	}
	if p.DeliveryMode != 0 {
		flags |= 1 << 12
		props.U8(p.DeliveryMode)
	}
	if p.Priority != 0 {
		flags |= 1 << 11
		props.U8(p.Priority)
	}
	if p.CorrelationID != "" {
		flags |= 1 << 10
		props.ShortStr(p.CorrelationID)
	}
	if p.ReplyTo != "" {
		flags |= 1 << 9
		props.ShortStr(p.ReplyTo)
	}
	if p.Expiration != "" {
		flags |= 1 << 8
		props.ShortStr(p.Expiration)
	}
	if p.MessageID != "" {
		flags |= 1 << 7
		props.ShortStr(p.MessageID)
	}
	if p.Timestamp != 0 {
		flags |= 1 << 6
		props.U64(p.Timestamp)
	}
	if p.Type != "" {
		flags |= 1 << 5
		props.ShortStr(p.Type)
	}
	if p.UserID != "" {
		flags |= 1 << 4
		props.ShortStr(p.UserID)
	}
	if p.AppID != "" {
		flags |= 1 << 3
		props.ShortStr(p.AppID)
	}
	if p.ClusterID != "" {
		flags |= 1 << 2
		props.ShortStr(p.ClusterID)
	}

	var w Writer
	w.U16(ClassBasic)
	w.U16(0) // weight
	w.U64(bodySize)
	w.U16(flags)
	w.b = append(w.b, props.b...)
	return w.b, nil
}

// DecodeHeaderPayload decodes an AMQP Content Header frame payload.
func DecodeHeaderPayload(payload []byte) (classID uint16, bodySize uint64, props BasicProperties, err error) {
	r := NewReader(payload)
	classID, err = r.U16()
	if err != nil {
		return
	}
	if _, err = r.U16(); err != nil { // weight
		return
	}
	bodySize, err = r.U64()
	if err != nil {
		return
	}
	flags, err := r.U16()
	if err != nil {
		return
	}
	// Consume any continuation flag words if bit 0 is set.
	extra := flags
	for extra&1 != 0 {
		extra, err = r.U16()
		if err != nil {
			return
		}
	}

	if flags&(1<<15) != 0 {
		if props.ContentType, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<14) != 0 {
		if props.ContentEncoding, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<13) != 0 {
		if props.Headers, err = r.Table(); err != nil {
			return
		}
	}
	if flags&(1<<12) != 0 {
		if props.DeliveryMode, err = r.U8(); err != nil {
			return
		}
	}
	if flags&(1<<11) != 0 {
		if props.Priority, err = r.U8(); err != nil {
			return
		}
	}
	if flags&(1<<10) != 0 {
		if props.CorrelationID, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<9) != 0 {
		if props.ReplyTo, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<8) != 0 {
		if props.Expiration, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<7) != 0 {
		if props.MessageID, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<6) != 0 {
		if props.Timestamp, err = r.U64(); err != nil {
			return
		}
	}
	if flags&(1<<5) != 0 {
		if props.Type, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<4) != 0 {
		if props.UserID, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<3) != 0 {
		if props.AppID, err = r.ShortStr(); err != nil {
			return
		}
	}
	if flags&(1<<2) != 0 {
		if props.ClusterID, err = r.ShortStr(); err != nil {
			return
		}
	}
	return
}
