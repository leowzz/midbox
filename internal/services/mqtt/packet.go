package mqtt

import (
	"errors"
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
