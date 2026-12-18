package mqtt

import (
	"fmt"
	"io"
)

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
