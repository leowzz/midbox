package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
)

// MQTT Control Packet types (MQTT 3.1.1 §2.2.1 & MQTT 5.0 §2.1.2).
const (
	PacketConnect     byte = 1
	PacketConnAck     byte = 2
	PacketPublish     byte = 3
	PacketPubAck      byte = 4
	PacketPubRec      byte = 5
	PacketPubRel      byte = 6
	PacketPubComp     byte = 7
	PacketSubscribe   byte = 8
	PacketSubAck      byte = 9
	PacketUnsubscribe byte = 10
	PacketUnsubAck    byte = 11
	PacketPingReq     byte = 12
	PacketPingResp    byte = 13
	PacketDisconnect  byte = 14
	PacketAuth        byte = 15
)

// Protocol versions.
const (
	Proto31  byte = 3
	Proto311 byte = 4
	Proto5   byte = 5
)

// MQTT 3.1.1 CONNACK return codes.
const (
	V3ConnAccepted              byte = 0x00
	V3ConnUnacceptableProtocol  byte = 0x01
	V3ConnIdentifierRejected    byte = 0x02
	V3ConnServerUnavailable     byte = 0x03
	V3ConnBadUsernameOrPassword byte = 0x04
	V3ConnNotAuthorized         byte = 0x05
)

// MQTT 5.0 Reason Codes.
const (
	ReasonSuccess                 byte = 0x00
	ReasonDisconnectWithWill      byte = 0x04
	ReasonNoMatchingSubscribers   byte = 0x10
	ReasonNoSubscriptionExisted   byte = 0x11
	ReasonUnspecifiedError        byte = 0x80
	ReasonMalformedPacket         byte = 0x81
	ReasonProtocolError           byte = 0x82
	ReasonUnsupportedProtoVersion byte = 0x84
	ReasonClientIDNotValid        byte = 0x85
	ReasonBadUserNameOrPassword   byte = 0x86
	ReasonNotAuthorized           byte = 0x87
	ReasonServerUnavailable       byte = 0x88
	ReasonServerShuttingDown      byte = 0x8B
	ReasonKeepAliveTimeout        byte = 0x8D
	ReasonSessionTakenOver        byte = 0x8E
	ReasonTopicFilterInvalid      byte = 0x8F
	ReasonTopicNameInvalid        byte = 0x90
	ReasonPacketTooLarge          byte = 0x95
	ReasonQoSNotSupported         byte = 0x9B
)

// MQTT 5.0 Property Identifiers.
const (
	PropPayloadFormatIndicator byte = 0x01
	PropMessageExpiryInterval  byte = 0x02
	PropContentType            byte = 0x03
	PropResponseTopic          byte = 0x08
	PropCorrelationData        byte = 0x09
	PropSubscriptionIdentifier byte = 0x0B
	PropSessionExpiryInterval  byte = 0x11
	PropAssignedClientID       byte = 0x12
	PropServerKeepAlive        byte = 0x13
	PropAuthMethod             byte = 0x15
	PropAuthData               byte = 0x16
	PropRequestProblemInfo     byte = 0x17
	PropWillDelayInterval      byte = 0x18
	PropRequestResponseInfo    byte = 0x19
	PropResponseInfo           byte = 0x1A
	PropServerReference        byte = 0x1C
	PropReasonString           byte = 0x1F
	PropReceiveMaximum         byte = 0x21
	PropTopicAliasMaximum      byte = 0x22
	PropTopicAlias             byte = 0x23
	PropMaximumQoS             byte = 0x24
	PropRetainAvailable        byte = 0x25
	PropUserProperty           byte = 0x26
	PropMaximumPacketSize      byte = 0x27
	PropWildcardSubAvailable   byte = 0x28
	PropSubIDAvailable         byte = 0x29
	PropSharedSubAvailable     byte = 0x2A
)

const maxPacketBodySize = 16 * 1024 * 1024 // 16 MiB safety cap

var (
	ErrMalformedPacket = errors.New("mqtt: malformed packet")
	ErrPacketTooLarge  = errors.New("mqtt: packet exceeds maximum size")
)

// UserProperty represents an MQTT 5.0 UTF-8 key-value pair property (0x26).
type UserProperty struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Properties holds decoded MQTT 5.0 packet properties.
type Properties struct {
	PayloadFormatIndicator *byte
	MessageExpiryInterval  *uint32
	ContentType            string
	ResponseTopic          string
	CorrelationData        []byte
	SubscriptionIdentifier *uint32
	SessionExpiryInterval  *uint32
	AssignedClientID       string
	ServerKeepAlive        *uint16
	WillDelayInterval      *uint32
	ReasonString           string
	ReceiveMaximum         *uint16
	TopicAliasMaximum      *uint16
	TopicAlias             *uint16
	MaximumQoS             *byte
	RetainAvailable        *byte
	UserProperties         []UserProperty
	MaximumPacketSize      *uint32
	WildcardSubAvailable   *byte
	SubIDAvailable         *byte
	SharedSubAvailable     *byte
}

func (p *Properties) IsEmpty() bool {
	if p == nil {
		return true
	}
	return p.PayloadFormatIndicator == nil &&
		p.MessageExpiryInterval == nil &&
		p.ContentType == "" &&
		p.ResponseTopic == "" &&
		len(p.CorrelationData) == 0 &&
		p.SubscriptionIdentifier == nil &&
		p.SessionExpiryInterval == nil &&
		p.AssignedClientID == "" &&
		p.ServerKeepAlive == nil &&
		p.WillDelayInterval == nil &&
		p.ReasonString == "" &&
		p.ReceiveMaximum == nil &&
		p.TopicAliasMaximum == nil &&
		p.TopicAlias == nil &&
		p.MaximumQoS == nil &&
		p.RetainAvailable == nil &&
		len(p.UserProperties) == 0 &&
		p.MaximumPacketSize == nil &&
		p.WildcardSubAvailable == nil &&
		p.SubIDAvailable == nil &&
		p.SharedSubAvailable == nil
}

// Clone returns a deep copy of Properties safe for fan-out mutation.
func (p *Properties) Clone() *Properties {
	if p == nil {
		return nil
	}
	cp := *p
	if p.PayloadFormatIndicator != nil {
		v := *p.PayloadFormatIndicator
		cp.PayloadFormatIndicator = &v
	}
	if p.MessageExpiryInterval != nil {
		v := *p.MessageExpiryInterval
		cp.MessageExpiryInterval = &v
	}
	if len(p.CorrelationData) > 0 {
		cp.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if p.SubscriptionIdentifier != nil {
		v := *p.SubscriptionIdentifier
		cp.SubscriptionIdentifier = &v
	}
	if p.SessionExpiryInterval != nil {
		v := *p.SessionExpiryInterval
		cp.SessionExpiryInterval = &v
	}
	if p.ServerKeepAlive != nil {
		v := *p.ServerKeepAlive
		cp.ServerKeepAlive = &v
	}
	if p.WillDelayInterval != nil {
		v := *p.WillDelayInterval
		cp.WillDelayInterval = &v
	}
	if p.ReceiveMaximum != nil {
		v := *p.ReceiveMaximum
		cp.ReceiveMaximum = &v
	}
	if p.TopicAliasMaximum != nil {
		v := *p.TopicAliasMaximum
		cp.TopicAliasMaximum = &v
	}
	if p.TopicAlias != nil {
		v := *p.TopicAlias
		cp.TopicAlias = &v
	}
	if len(p.UserProperties) > 0 {
		cp.UserProperties = append([]UserProperty(nil), p.UserProperties...)
	}
	return &cp
}

// Packet is the marker interface for all MQTT control packets.
type Packet interface {
	Type() byte
}

type ConnectPacket struct {
	ProtocolName    string
	ProtocolVersion byte
	CleanStart      bool
	KeepAlive       uint16
	ClientID        string
	UsernameFlag    bool
	PasswordFlag    bool
	Username        string
	Password        string
	WillFlag        bool
	WillQoS         byte
	WillRetain      bool
	WillTopic       string
	WillPayload     []byte
	WillProps       *Properties
	Props           *Properties
}

func (*ConnectPacket) Type() byte { return PacketConnect }

type ConnAckPacket struct {
	SessionPresent bool
	ReasonCode     byte
	Props          *Properties
}

func (*ConnAckPacket) Type() byte { return PacketConnAck }

type PublishPacket struct {
	Dup      bool
	QoS      byte
	Retain   bool
	Topic    string
	PacketID uint16
	Payload  []byte
	Props    *Properties
}

func (*PublishPacket) Type() byte { return PacketPublish }

// AckPacket covers PUBACK, PUBREC, PUBREL, and PUBCOMP.
type AckPacket struct {
	Kind       byte // PacketPubAck | PacketPubRec | PacketPubRel | PacketPubComp
	PacketID   uint16
	ReasonCode byte
	Props      *Properties
}

func (p *AckPacket) Type() byte { return p.Kind }

type SubOption struct {
	Filter            string `json:"filter"`
	QoS               byte   `json:"qos"`
	NoLocal           bool   `json:"no_local,omitempty"`
	RetainAsPublished bool   `json:"retain_as_published,omitempty"`
	RetainHandling    byte   `json:"retain_handling,omitempty"`
	SubID             uint32 `json:"sub_id,omitempty"`
}

type SubscribePacket struct {
	PacketID      uint16
	Props         *Properties
	Subscriptions []SubOption
}

func (*SubscribePacket) Type() byte { return PacketSubscribe }

type SubAckPacket struct {
	PacketID    uint16
	Props       *Properties
	ReasonCodes []byte
}

func (*SubAckPacket) Type() byte { return PacketSubAck }

type UnsubscribePacket struct {
	PacketID uint16
	Props    *Properties
	Filters  []string
}

func (*UnsubscribePacket) Type() byte { return PacketUnsubscribe }

type UnsubAckPacket struct {
	PacketID    uint16
	Props       *Properties
	ReasonCodes []byte
}

func (*UnsubAckPacket) Type() byte { return PacketUnsubAck }

type PingReqPacket struct{}

func (*PingReqPacket) Type() byte { return PacketPingReq }

type PingRespPacket struct{}

func (*PingRespPacket) Type() byte { return PacketPingResp }

type DisconnectPacket struct {
	ReasonCode byte
	Props      *Properties
}

func (*DisconnectPacket) Type() byte { return PacketDisconnect }

// AuthPacket represents an MQTT v5.0 AUTH control packet (type 15).
type AuthPacket struct {
	ReasonCode byte
	Props      *Properties
}

func (*AuthPacket) Type() byte { return PacketAuth }

// ---- Variable Byte Integer & Binary Helpers ----

func readVarIntFromReader(r *bufio.Reader) (uint32, error) {
	var mult uint32 = 1
	var val uint32
	for i := 0; i < 4; i++ {
		b, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		val += uint32(b&0x7F) * mult
		if (b & 0x80) == 0 {
			return val, nil
		}
		mult *= 128
	}
	return 0, ErrMalformedPacket
}

func readVarInt(buf *bytes.Reader) (uint32, error) {
	var mult uint32 = 1
	var val uint32
	for i := 0; i < 4; i++ {
		b, err := buf.ReadByte()
		if err != nil {
			return 0, err
		}
		val += uint32(b&0x7F) * mult
		if (b & 0x80) == 0 {
			return val, nil
		}
		mult *= 128
	}
	return 0, ErrMalformedPacket
}

func appendVarInt(dst []byte, x uint32) []byte {
	for {
		b := byte(x & 0x7F)
		x >>= 7
		if x > 0 {
			b |= 0x80
		}
		dst = append(dst, b)
		if x == 0 {
			return dst
		}
	}
}

func readUint16(buf *bytes.Reader) (uint16, error) {
	var b [2]byte
	if _, err := io.ReadFull(buf, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b[:]), nil
}

func readUint32(buf *bytes.Reader) (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(buf, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b[:]), nil
}

func readBinary(buf *bytes.Reader) ([]byte, error) {
	n, err := readUint16(buf)
	if err != nil {
		return nil, err
	}
	if int(n) > buf.Len() {
		return nil, ErrMalformedPacket
	}
	out := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(buf, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func readString(buf *bytes.Reader) (string, error) {
	b, err := readBinary(buf)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func appendUint16(dst []byte, v uint16) []byte {
	return append(dst, byte(v>>8), byte(v))
}

func appendUint32(dst []byte, v uint32) []byte {
	return append(dst, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func appendBinary(dst []byte, b []byte) []byte {
	dst = appendUint16(dst, uint16(len(b)))
	return append(dst, b...)
}

func appendString(dst []byte, s string) []byte {
	dst = appendUint16(dst, uint16(len(s)))
	return append(dst, s...)
}

// ---- MQTT 5.0 Properties Codec ----

func decodeProperties(buf *bytes.Reader) (*Properties, error) {
	propLen, err := readVarInt(buf)
	if err != nil {
		return nil, err
	}
	if int(propLen) > buf.Len() {
		return nil, ErrMalformedPacket
	}
	if propLen == 0 {
		return nil, nil
	}
	raw := make([]byte, propLen)
	if _, err := io.ReadFull(buf, raw); err != nil {
		return nil, err
	}
	pr := bytes.NewReader(raw)
	props := &Properties{}
	for pr.Len() > 0 {
		id, err := pr.ReadByte()
		if err != nil {
			return nil, err
		}
		switch id {
		case PropPayloadFormatIndicator:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.PayloadFormatIndicator = &v
		case PropMessageExpiryInterval:
			v, err := readUint32(pr)
			if err != nil {
				return nil, err
			}
			props.MessageExpiryInterval = &v
		case PropContentType:
			v, err := readString(pr)
			if err != nil {
				return nil, err
			}
			props.ContentType = v
		case PropResponseTopic:
			v, err := readString(pr)
			if err != nil {
				return nil, err
			}
			props.ResponseTopic = v
		case PropCorrelationData:
			v, err := readBinary(pr)
			if err != nil {
				return nil, err
			}
			props.CorrelationData = v
		case PropSubscriptionIdentifier:
			v, err := readVarInt(pr)
			if err != nil {
				return nil, err
			}
			props.SubscriptionIdentifier = &v
		case PropSessionExpiryInterval:
			v, err := readUint32(pr)
			if err != nil {
				return nil, err
			}
			props.SessionExpiryInterval = &v
		case PropAssignedClientID:
			v, err := readString(pr)
			if err != nil {
				return nil, err
			}
			props.AssignedClientID = v
		case PropServerKeepAlive:
			v, err := readUint16(pr)
			if err != nil {
				return nil, err
			}
			props.ServerKeepAlive = &v
		case PropWillDelayInterval:
			v, err := readUint32(pr)
			if err != nil {
				return nil, err
			}
			props.WillDelayInterval = &v
		case PropReasonString:
			v, err := readString(pr)
			if err != nil {
				return nil, err
			}
			props.ReasonString = v
		case PropReceiveMaximum:
			v, err := readUint16(pr)
			if err != nil {
				return nil, err
			}
			props.ReceiveMaximum = &v
		case PropTopicAliasMaximum:
			v, err := readUint16(pr)
			if err != nil {
				return nil, err
			}
			props.TopicAliasMaximum = &v
		case PropTopicAlias:
			v, err := readUint16(pr)
			if err != nil {
				return nil, err
			}
			props.TopicAlias = &v
		case PropMaximumQoS:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.MaximumQoS = &v
		case PropRetainAvailable:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.RetainAvailable = &v
		case PropUserProperty:
			k, err := readString(pr)
			if err != nil {
				return nil, err
			}
			v, err := readString(pr)
			if err != nil {
				return nil, err
			}
			props.UserProperties = append(props.UserProperties, UserProperty{Key: k, Value: v})
		case PropMaximumPacketSize:
			v, err := readUint32(pr)
			if err != nil {
				return nil, err
			}
			props.MaximumPacketSize = &v
		case PropWildcardSubAvailable:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.WildcardSubAvailable = &v
		case PropSubIDAvailable:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.SubIDAvailable = &v
		case PropSharedSubAvailable:
			v, err := pr.ReadByte()
			if err != nil {
				return nil, err
			}
			props.SharedSubAvailable = &v
		case PropRequestProblemInfo, PropRequestResponseInfo:
			if _, err := pr.ReadByte(); err != nil {
				return nil, err
			}
		case PropAuthMethod, PropResponseInfo, PropServerReference:
			if _, err := readString(pr); err != nil {
				return nil, err
			}
		case PropAuthData:
			if _, err := readBinary(pr); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%w: unknown property id 0x%02x", ErrMalformedPacket, id)
		}
	}
	return props, nil
}

func appendProperties(dst []byte, p *Properties) []byte {
	if p == nil || p.IsEmpty() {
		return append(dst, 0x00)
	}
	var body []byte
	if p.PayloadFormatIndicator != nil {
		body = append(body, PropPayloadFormatIndicator, *p.PayloadFormatIndicator)
	}
	if p.MessageExpiryInterval != nil {
		body = append(body, PropMessageExpiryInterval)
		body = appendUint32(body, *p.MessageExpiryInterval)
	}
	if p.ContentType != "" {
		body = append(body, PropContentType)
		body = appendString(body, p.ContentType)
	}
	if p.ResponseTopic != "" {
		body = append(body, PropResponseTopic)
		body = appendString(body, p.ResponseTopic)
	}
	if len(p.CorrelationData) > 0 {
		body = append(body, PropCorrelationData)
		body = appendBinary(body, p.CorrelationData)
	}
	if p.SubscriptionIdentifier != nil {
		body = append(body, PropSubscriptionIdentifier)
		body = appendVarInt(body, *p.SubscriptionIdentifier)
	}
	if p.SessionExpiryInterval != nil {
		body = append(body, PropSessionExpiryInterval)
		body = appendUint32(body, *p.SessionExpiryInterval)
	}
	if p.AssignedClientID != "" {
		body = append(body, PropAssignedClientID)
		body = appendString(body, p.AssignedClientID)
	}
	if p.ServerKeepAlive != nil {
		body = append(body, PropServerKeepAlive)
		body = appendUint16(body, *p.ServerKeepAlive)
	}
	if p.WillDelayInterval != nil {
		body = append(body, PropWillDelayInterval)
		body = appendUint32(body, *p.WillDelayInterval)
	}
	if p.ReasonString != "" {
		body = append(body, PropReasonString)
		body = appendString(body, p.ReasonString)
	}
	if p.ReceiveMaximum != nil {
		body = append(body, PropReceiveMaximum)
		body = appendUint16(body, *p.ReceiveMaximum)
	}
	if p.TopicAliasMaximum != nil {
		body = append(body, PropTopicAliasMaximum)
		body = appendUint16(body, *p.TopicAliasMaximum)
	}
	if p.TopicAlias != nil {
		body = append(body, PropTopicAlias)
		body = appendUint16(body, *p.TopicAlias)
	}
	if p.MaximumQoS != nil {
		body = append(body, PropMaximumQoS, *p.MaximumQoS)
	}
	if p.RetainAvailable != nil {
		body = append(body, PropRetainAvailable, *p.RetainAvailable)
	}
	for _, up := range p.UserProperties {
		body = append(body, PropUserProperty)
		body = appendString(body, up.Key)
		body = appendString(body, up.Value)
	}
	if p.MaximumPacketSize != nil {
		body = append(body, PropMaximumPacketSize)
		body = appendUint32(body, *p.MaximumPacketSize)
	}
	if p.WildcardSubAvailable != nil {
		body = append(body, PropWildcardSubAvailable, *p.WildcardSubAvailable)
	}
	if p.SubIDAvailable != nil {
		body = append(body, PropSubIDAvailable, *p.SubIDAvailable)
	}
	if p.SharedSubAvailable != nil {
		body = append(body, PropSharedSubAvailable, *p.SharedSubAvailable)
	}

	dst = appendVarInt(dst, uint32(len(body)))
	return append(dst, body...)
}

// ---- Packet Reader ----

// ReadPacket reads a single MQTT control packet from r using the connection's negotiated protocol version.
func ReadPacket(r *bufio.Reader, protoVersion byte) (Packet, error) {
	first, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	pktType := first >> 4
	flags := first & 0x0F

	remLen, err := readVarIntFromReader(r)
	if err != nil {
		return nil, err
	}
	if remLen > maxPacketBodySize {
		return nil, ErrPacketTooLarge
	}

	var body []byte
	if remLen > 0 {
		body = make([]byte, remLen)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
	}
	buf := bytes.NewReader(body)

	switch pktType {
	case PacketConnect:
		if flags != 0 {
			return nil, ErrMalformedPacket
		}
		return decodeConnect(buf)

	case PacketConnAck:
		if flags != 0 || len(body) < 2 {
			return nil, ErrMalformedPacket
		}
		ackFlags, _ := buf.ReadByte()
		rc, _ := buf.ReadByte()
		var props *Properties
		if protoVersion == Proto5 && buf.Len() > 0 {
			props, err = decodeProperties(buf)
			if err != nil {
				return nil, err
			}
		}
		return &ConnAckPacket{
			SessionPresent: (ackFlags & 0x01) != 0,
			ReasonCode:     rc,
			Props:          props,
		}, nil

	case PacketPublish:
		return decodePublish(flags, buf, protoVersion)

	case PacketPubAck, PacketPubRec, PacketPubRel, PacketPubComp:
		expectedFlags := byte(0x00)
		if pktType == PacketPubRel {
			expectedFlags = 0x02
		}
		if flags != expectedFlags {
			return nil, ErrMalformedPacket
		}
		pid, err := readUint16(buf)
		if err != nil || pid == 0 {
			return nil, ErrMalformedPacket
		}
		var rc byte
		var props *Properties
		if protoVersion == Proto5 && buf.Len() > 0 {
			rc, err = buf.ReadByte()
			if err != nil {
				return nil, ErrMalformedPacket
			}
			if buf.Len() > 0 {
				props, err = decodeProperties(buf)
				if err != nil {
					return nil, err
				}
			}
		}
		return &AckPacket{
			Kind:       pktType,
			PacketID:   pid,
			ReasonCode: rc,
			Props:      props,
		}, nil

	case PacketSubscribe:
		if flags != 0x02 {
			return nil, ErrMalformedPacket
		}
		return decodeSubscribe(buf, protoVersion)

	case PacketSubAck:
		if flags != 0 {
			return nil, ErrMalformedPacket
		}
		pid, err := readUint16(buf)
		if err != nil || pid == 0 {
			return nil, ErrMalformedPacket
		}
		var props *Properties
		if protoVersion == Proto5 {
			props, err = decodeProperties(buf)
			if err != nil {
				return nil, err
			}
		}
		codes := make([]byte, buf.Len())
		_, _ = io.ReadFull(buf, codes)
		return &SubAckPacket{PacketID: pid, Props: props, ReasonCodes: codes}, nil

	case PacketUnsubscribe:
		if flags != 0x02 {
			return nil, ErrMalformedPacket
		}
		return decodeUnsubscribe(buf, protoVersion)

	case PacketUnsubAck:
		if flags != 0 {
			return nil, ErrMalformedPacket
		}
		pid, err := readUint16(buf)
		if err != nil || pid == 0 {
			return nil, ErrMalformedPacket
		}
		var props *Properties
		var codes []byte
		if protoVersion == Proto5 {
			props, err = decodeProperties(buf)
			if err != nil {
				return nil, err
			}
			codes = make([]byte, buf.Len())
			_, _ = io.ReadFull(buf, codes)
		}
		return &UnsubAckPacket{PacketID: pid, Props: props, ReasonCodes: codes}, nil

	case PacketPingReq:
		if flags != 0 || remLen != 0 {
			return nil, ErrMalformedPacket
		}
		return &PingReqPacket{}, nil

	case PacketPingResp:
		if flags != 0 || remLen != 0 {
			return nil, ErrMalformedPacket
		}
		return &PingRespPacket{}, nil

	case PacketDisconnect:
		if flags != 0 {
			return nil, ErrMalformedPacket
		}
		pkt := &DisconnectPacket{}
		if protoVersion == Proto5 && buf.Len() > 0 {
			pkt.ReasonCode, err = buf.ReadByte()
			if err != nil {
				return nil, ErrMalformedPacket
			}
			if buf.Len() > 0 {
				pkt.Props, err = decodeProperties(buf)
				if err != nil {
					return nil, err
				}
			}
		}
		return pkt, nil

	case PacketAuth:
		if flags != 0 {
			return nil, ErrMalformedPacket
		}
		pkt := &AuthPacket{}
		if protoVersion == Proto5 && buf.Len() > 0 {
			pkt.ReasonCode, err = buf.ReadByte()
			if err != nil {
				return nil, ErrMalformedPacket
			}
			if buf.Len() > 0 {
				pkt.Props, err = decodeProperties(buf)
				if err != nil {
					return nil, err
				}
			}
		}
		return pkt, nil

	default:
		return nil, fmt.Errorf("%w: unsupported packet type %d", ErrMalformedPacket, pktType)
	}
}

func decodeConnect(buf *bytes.Reader) (*ConnectPacket, error) {
	protoName, err := readString(buf)
	if err != nil {
		return nil, ErrMalformedPacket
	}
	protoVer, err := buf.ReadByte()
	if err != nil {
		return nil, ErrMalformedPacket
	}
	connFlags, err := buf.ReadByte()
	if err != nil {
		return nil, ErrMalformedPacket
	}
	if (connFlags & 0x01) != 0 {
		// Reserved bit MUST be 0.
		return nil, ErrMalformedPacket
	}
	keepAlive, err := readUint16(buf)
	if err != nil {
		return nil, ErrMalformedPacket
	}

	pkt := &ConnectPacket{
		ProtocolName:    protoName,
		ProtocolVersion: protoVer,
		CleanStart:      (connFlags & 0x02) != 0,
		WillFlag:        (connFlags & 0x04) != 0,
		WillQoS:         (connFlags >> 3) & 0x03,
		WillRetain:      (connFlags & 0x20) != 0,
		PasswordFlag:    (connFlags & 0x40) != 0,
		UsernameFlag:    (connFlags & 0x80) != 0,
		KeepAlive:       keepAlive,
	}
	if pkt.WillQoS > 2 {
		return nil, ErrMalformedPacket
	}
	if !pkt.WillFlag && (pkt.WillQoS != 0 || pkt.WillRetain) {
		return nil, ErrMalformedPacket
	}
	if protoVer == Proto311 && !pkt.UsernameFlag && pkt.PasswordFlag {
		return nil, ErrMalformedPacket
	}

	if protoVer == Proto5 {
		pkt.Props, err = decodeProperties(buf)
		if err != nil {
			return nil, err
		}
	}

	pkt.ClientID, err = readString(buf)
	if err != nil {
		return nil, ErrMalformedPacket
	}

	if pkt.WillFlag {
		if protoVer == Proto5 {
			pkt.WillProps, err = decodeProperties(buf)
			if err != nil {
				return nil, err
			}
		}
		pkt.WillTopic, err = readString(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
		pkt.WillPayload, err = readBinary(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
	}

	if pkt.UsernameFlag {
		pkt.Username, err = readString(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
	}
	if pkt.PasswordFlag {
		passBytes, err := readBinary(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
		pkt.Password = string(passBytes)
	}
	return pkt, nil
}

func decodePublish(flags byte, buf *bytes.Reader, protoVersion byte) (*PublishPacket, error) {
	dup := (flags & 0x08) != 0
	qos := (flags >> 1) & 0x03
	retain := (flags & 0x01) != 0
	if qos > 2 {
		return nil, ErrMalformedPacket
	}
	topic, err := readString(buf)
	if err != nil {
		return nil, ErrMalformedPacket
	}
	var pid uint16
	if qos > 0 {
		pid, err = readUint16(buf)
		if err != nil || pid == 0 {
			return nil, ErrMalformedPacket
		}
	}
	var props *Properties
	if protoVersion == Proto5 {
		props, err = decodeProperties(buf)
		if err != nil {
			return nil, err
		}
	}
	payload := make([]byte, buf.Len())
	if len(payload) > 0 {
		if _, err := io.ReadFull(buf, payload); err != nil {
			return nil, ErrMalformedPacket
		}
	}
	return &PublishPacket{
		Dup:      dup,
		QoS:      qos,
		Retain:   retain,
		Topic:    topic,
		PacketID: pid,
		Payload:  payload,
		Props:    props,
	}, nil
}

func decodeSubscribe(buf *bytes.Reader, protoVersion byte) (*SubscribePacket, error) {
	pid, err := readUint16(buf)
	if err != nil || pid == 0 {
		return nil, ErrMalformedPacket
	}
	var props *Properties
	if protoVersion == Proto5 {
		props, err = decodeProperties(buf)
		if err != nil {
			return nil, err
		}
	}
	var subID uint32
	if props != nil && props.SubscriptionIdentifier != nil {
		subID = *props.SubscriptionIdentifier
	}
	var subs []SubOption
	for buf.Len() > 0 {
		filter, err := readString(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
		opts, err := buf.ReadByte()
		if err != nil {
			return nil, ErrMalformedPacket
		}
		if protoVersion == Proto311 && (opts&0xFC) != 0 {
			return nil, ErrMalformedPacket
		}
		if protoVersion == Proto5 && (opts&0xC0) != 0 {
			return nil, ErrMalformedPacket
		}
		qos := opts & 0x03
		if qos > 2 {
			return nil, ErrMalformedPacket
		}
		so := SubOption{
			Filter: filter,
			QoS:    qos,
			SubID:  subID,
		}
		if protoVersion == Proto5 {
			so.NoLocal = (opts & 0x04) != 0
			so.RetainAsPublished = (opts & 0x08) != 0
			so.RetainHandling = (opts >> 4) & 0x03
			if so.RetainHandling == 3 {
				return nil, ErrMalformedPacket
			}
			// MQTT 5.0 §3.8.3.1: Setting NoLocal=1 on a Shared Subscription is a Protocol Error.
			if so.NoLocal && strings.HasPrefix(filter, "$share/") {
				return nil, ErrMalformedPacket
			}
		}
		subs = append(subs, so)
	}
	if len(subs) == 0 {
		return nil, ErrMalformedPacket
	}
	return &SubscribePacket{
		PacketID:      pid,
		Props:         props,
		Subscriptions: subs,
	}, nil
}

func decodeUnsubscribe(buf *bytes.Reader, protoVersion byte) (*UnsubscribePacket, error) {
	pid, err := readUint16(buf)
	if err != nil || pid == 0 {
		return nil, ErrMalformedPacket
	}
	var props *Properties
	if protoVersion == Proto5 {
		props, err = decodeProperties(buf)
		if err != nil {
			return nil, err
		}
	}
	var filters []string
	for buf.Len() > 0 {
		filter, err := readString(buf)
		if err != nil {
			return nil, ErrMalformedPacket
		}
		filters = append(filters, filter)
	}
	if len(filters) == 0 {
		return nil, ErrMalformedPacket
	}
	return &UnsubscribePacket{
		PacketID: pid,
		Props:    props,
		Filters:  filters,
	}, nil
}

// ---- Packet Encoder ----

// EncodePacket serializes pkt into wire bytes according to protoVersion.
func EncodePacket(pkt Packet, protoVersion byte) ([]byte, error) {
	var fixedHeader byte
	var body []byte

	switch p := pkt.(type) {
	case *ConnectPacket:
		fixedHeader = PacketConnect << 4
		protoName := p.ProtocolName
		if protoName == "" {
			protoName = "MQTT"
		}
		ver := p.ProtocolVersion
		if ver == 0 {
			ver = protoVersion
		}
		if ver == 0 {
			ver = Proto311
		}
		var flags byte
		if p.CleanStart {
			flags |= 0x02
		}
		if p.WillFlag {
			flags |= 0x04
			flags |= (p.WillQoS & 0x03) << 3
			if p.WillRetain {
				flags |= 0x20
			}
		}
		if p.PasswordFlag || p.Password != "" {
			flags |= 0x40
		}
		if p.UsernameFlag || p.Username != "" {
			flags |= 0x80
		}
		body = appendString(body, protoName)
		body = append(body, ver, flags)
		body = appendUint16(body, p.KeepAlive)
		if ver == Proto5 {
			body = appendProperties(body, p.Props)
		}
		body = appendString(body, p.ClientID)
		if p.WillFlag {
			if ver == Proto5 {
				body = appendProperties(body, p.WillProps)
			}
			body = appendString(body, p.WillTopic)
			body = appendBinary(body, p.WillPayload)
		}
		if (flags & 0x80) != 0 {
			body = appendString(body, p.Username)
		}
		if (flags & 0x40) != 0 {
			body = appendBinary(body, []byte(p.Password))
		}

	case *ConnAckPacket:
		fixedHeader = PacketConnAck << 4
		var ackFlags byte
		if p.SessionPresent {
			ackFlags = 0x01
		}
		body = append(body, ackFlags, p.ReasonCode)
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
		}

	case *PublishPacket:
		var flags byte
		if p.Dup {
			flags |= 0x08
		}
		flags |= (p.QoS & 0x03) << 1
		if p.Retain {
			flags |= 0x01
		}
		fixedHeader = (PacketPublish << 4) | flags
		body = make([]byte, 0, len(p.Topic)+len(p.Payload)+16)
		body = appendString(body, p.Topic)
		if p.QoS > 0 {
			body = appendUint16(body, p.PacketID)
		}
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
		}
		body = append(body, p.Payload...)

	case *AckPacket:
		var flags byte
		if p.Kind == PacketPubRel {
			flags = 0x02
		}
		fixedHeader = (p.Kind << 4) | flags
		body = appendUint16(body, p.PacketID)
		if protoVersion == Proto5 && (p.ReasonCode != 0 || (p.Props != nil && !p.Props.IsEmpty())) {
			body = append(body, p.ReasonCode)
			if p.Props != nil && !p.Props.IsEmpty() {
				body = appendProperties(body, p.Props)
			}
		}

	case *SubscribePacket:
		fixedHeader = (PacketSubscribe << 4) | 0x02
		body = appendUint16(body, p.PacketID)
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
		}
		for _, sub := range p.Subscriptions {
			body = appendString(body, sub.Filter)
			opts := sub.QoS & 0x03
			if protoVersion == Proto5 {
				if sub.NoLocal {
					opts |= 0x04
				}
				if sub.RetainAsPublished {
					opts |= 0x08
				}
				opts |= (sub.RetainHandling & 0x03) << 4
			}
			body = append(body, opts)
		}

	case *SubAckPacket:
		fixedHeader = PacketSubAck << 4
		body = appendUint16(body, p.PacketID)
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
		}
		body = append(body, p.ReasonCodes...)

	case *UnsubscribePacket:
		fixedHeader = (PacketUnsubscribe << 4) | 0x02
		body = appendUint16(body, p.PacketID)
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
		}
		for _, f := range p.Filters {
			body = appendString(body, f)
		}

	case *UnsubAckPacket:
		fixedHeader = PacketUnsubAck << 4
		body = appendUint16(body, p.PacketID)
		if protoVersion == Proto5 {
			body = appendProperties(body, p.Props)
			body = append(body, p.ReasonCodes...)
		}

	case *PingReqPacket:
		return []byte{PacketPingReq << 4, 0x00}, nil

	case *PingRespPacket:
		return []byte{PacketPingResp << 4, 0x00}, nil

	case *DisconnectPacket:
		fixedHeader = PacketDisconnect << 4
		if protoVersion == Proto5 && (p.ReasonCode != 0 || (p.Props != nil && !p.Props.IsEmpty())) {
			body = append(body, p.ReasonCode)
			if p.Props != nil && !p.Props.IsEmpty() {
				body = appendProperties(body, p.Props)
			}
		}

	case *AuthPacket:
		fixedHeader = PacketAuth << 4
		if protoVersion == Proto5 && (p.ReasonCode != 0 || (p.Props != nil && !p.Props.IsEmpty())) {
			body = append(body, p.ReasonCode)
			if p.Props != nil && !p.Props.IsEmpty() {
				body = appendProperties(body, p.Props)
			}
		}

	default:
		return nil, fmt.Errorf("mqtt: cannot encode unsupported packet type %T", pkt)
	}

	out := make([]byte, 0, 5+len(body))
	out = append(out, fixedHeader)
	out = appendVarInt(out, uint32(len(body)))
	out = append(out, body...)
	return out, nil
}

// WritePacket encodes and writes pkt directly to w.
func WritePacket(w io.Writer, pkt Packet, protoVersion byte) error {
	raw, err := EncodePacket(pkt, protoVersion)
	if err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}
