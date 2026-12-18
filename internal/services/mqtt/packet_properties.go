package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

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
