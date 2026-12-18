package rabbitmq

import (
	"encoding/binary"
	"fmt"
	"io"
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
