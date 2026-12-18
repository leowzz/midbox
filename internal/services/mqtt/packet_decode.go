package mqtt

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
)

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
