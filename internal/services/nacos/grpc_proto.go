package nacos

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

const (
	grpcPathUnary    = "/Request/request"
	grpcPathBiStream = "/BiRequestStream/requestBiStream"

	grpcFrameHeaderLen = 5
	grpcMaxFrameBytes  = MaxConfigBodyBytes + 1024*1024

	grpcStatusOK              = 0
	grpcStatusInvalidArgument = 3
	grpcStatusUnimplemented   = 12
	grpcStatusInternal        = 13
)

// grpcMetadata mirrors Nacos 2.x Metadata protobuf message:
//
//	message Metadata {
//	  string type = 3;
//	  string clientIp = 8;
//	  map<string, string> headers = 7;
//	}
type grpcMetadata struct {
	Type     string
	ClientIP string
	Headers  map[string]string
}

// grpcPayload mirrors Nacos 2.x Payload protobuf message:
//
//	message Payload {
//	  Metadata metadata = 2;
//	  google.protobuf.Any body = 3;
//	}
type grpcPayload struct {
	Metadata grpcMetadata
	TypeURL  string
	Body     []byte
}

func encodeGRPCPayload(p grpcPayload) []byte {
	var out []byte
	metaBytes := encodeGRPCMetadata(p.Metadata)
	if len(metaBytes) > 0 {
		out = appendProtoBytes(out, 2, metaBytes)
	}
	anyBytes := encodeProtoAny(p.TypeURL, p.Body)
	if len(anyBytes) > 0 {
		out = appendProtoBytes(out, 3, anyBytes)
	}
	return out
}

func encodeGRPCMetadata(m grpcMetadata) []byte {
	var out []byte
	if m.Type != "" {
		out = appendProtoString(out, 3, m.Type)
	}
	if len(m.Headers) > 0 {
		keys := make([]string, 0, len(m.Headers))
		for k := range m.Headers {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			var entry []byte
			entry = appendProtoString(entry, 1, k)
			entry = appendProtoString(entry, 2, m.Headers[k])
			out = appendProtoBytes(out, 7, entry)
		}
	}
	if m.ClientIP != "" {
		out = appendProtoString(out, 8, m.ClientIP)
	}
	return out
}

func encodeProtoAny(typeURL string, value []byte) []byte {
	var out []byte
	if typeURL != "" {
		out = appendProtoString(out, 1, typeURL)
	}
	if len(value) > 0 {
		out = appendProtoBytes(out, 2, value)
	}
	return out
}

func decodeGRPCPayload(data []byte) (grpcPayload, error) {
	var p grpcPayload
	p.Metadata.Headers = make(map[string]string)

	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return p, fmt.Errorf("invalid protobuf tag")
		}
		data = data[n:]
		fieldNum := tag >> 3
		wireType := tag & 7

		switch wireType {
		case 2: // length-delimited
			val, rest, err := readProtoBytes(data)
			if err != nil {
				return p, err
			}
			data = rest
			switch fieldNum {
			case 2:
				meta, err := decodeGRPCMetadata(val)
				if err != nil {
					return p, err
				}
				p.Metadata = meta
			case 3:
				typeURL, body, err := decodeProtoAny(val)
				if err != nil {
					return p, err
				}
				p.TypeURL = typeURL
				p.Body = body
			}
		default:
			rest, err := skipProtoField(data, wireType)
			if err != nil {
				return p, err
			}
			data = rest
		}
	}
	return p, nil
}

func decodeGRPCMetadata(data []byte) (grpcMetadata, error) {
	m := grpcMetadata{Headers: make(map[string]string)}
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return m, fmt.Errorf("invalid metadata tag")
		}
		data = data[n:]
		fieldNum := tag >> 3
		wireType := tag & 7

		switch wireType {
		case 2:
			val, rest, err := readProtoBytes(data)
			if err != nil {
				return m, err
			}
			data = rest
			switch fieldNum {
			case 3:
				m.Type = string(val)
			case 7:
				k, v, err := decodeProtoMapEntry(val)
				if err == nil && k != "" {
					m.Headers[k] = v
				}
			case 8:
				m.ClientIP = string(val)
			}
		default:
			rest, err := skipProtoField(data, wireType)
			if err != nil {
				return m, err
			}
			data = rest
		}
	}
	return m, nil
}

func decodeProtoMapEntry(data []byte) (string, string, error) {
	var k, v string
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return "", "", fmt.Errorf("invalid map entry tag")
		}
		data = data[n:]
		fieldNum := tag >> 3
		wireType := tag & 7
		if wireType == 2 {
			val, rest, err := readProtoBytes(data)
			if err != nil {
				return "", "", err
			}
			data = rest
			if fieldNum == 1 {
				k = string(val)
			} else if fieldNum == 2 {
				v = string(val)
			}
		} else {
			rest, err := skipProtoField(data, wireType)
			if err != nil {
				return "", "", err
			}
			data = rest
		}
	}
	return k, v, nil
}

func decodeProtoAny(data []byte) (string, []byte, error) {
	var typeURL string
	var value []byte
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return "", nil, fmt.Errorf("invalid Any tag")
		}
		data = data[n:]
		fieldNum := tag >> 3
		wireType := tag & 7
		if wireType == 2 {
			val, rest, err := readProtoBytes(data)
			if err != nil {
				return "", nil, err
			}
			data = rest
			switch fieldNum {
			case 1:
				typeURL = string(val)
			case 2:
				value = append([]byte(nil), val...)
			}
		} else {
			rest, err := skipProtoField(data, wireType)
			if err != nil {
				return "", nil, err
			}
			data = rest
		}
	}
	return typeURL, value, nil
}

func appendProtoString(dst []byte, fieldNum uint64, s string) []byte {
	return appendProtoBytes(dst, fieldNum, []byte(s))
}

func appendProtoBytes(dst []byte, fieldNum uint64, b []byte) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|2)
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func readProtoBytes(data []byte) ([]byte, []byte, error) {
	length, n := binary.Uvarint(data)
	if n <= 0 || length > uint64(len(data)-n) {
		return nil, nil, fmt.Errorf("truncated length-delimited field")
	}
	data = data[n:]
	return data[:length], data[length:], nil
}

func skipProtoField(data []byte, wireType uint64) ([]byte, error) {
	switch wireType {
	case 0: // varint
		_, n := binary.Uvarint(data)
		if n <= 0 {
			return nil, fmt.Errorf("truncated varint")
		}
		return data[n:], nil
	case 1: // 64-bit
		if len(data) < 8 {
			return nil, fmt.Errorf("truncated fixed64")
		}
		return data[8:], nil
	case 2: // length-delimited
		_, rest, err := readProtoBytes(data)
		return rest, err
	case 5: // 32-bit
		if len(data) < 4 {
			return nil, fmt.Errorf("truncated fixed32")
		}
		return data[4:], nil
	default:
		return nil, fmt.Errorf("unsupported protobuf wire type %d", wireType)
	}
}

// readNextGRPCFrame reads one 5-byte length-prefixed gRPC message from r.
// Returns io.EOF cleanly when the stream ends before a new frame header.
func readNextGRPCFrame(r io.Reader, encoding string) ([]byte, error) {
	var hdr [grpcFrameHeaderLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	compressed := hdr[0]
	msgLen := binary.BigEndian.Uint32(hdr[1:5])
	if msgLen > uint32(grpcMaxFrameBytes) {
		return nil, fmt.Errorf("gRPC message length %d exceeds limit %d", msgLen, grpcMaxFrameBytes)
	}
	payload := make([]byte, msgLen)
	if msgLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, fmt.Errorf("truncated gRPC frame body: %w", err)
		}
	}
	switch compressed {
	case 0:
		return payload, nil
	case 1:
		if !strings.EqualFold(strings.TrimSpace(encoding), "gzip") {
			return nil, fmt.Errorf("unsupported grpc-encoding %q", encoding)
		}
		gz, err := gzip.NewReader(bytes.NewReader(payload))
		if err != nil {
			return nil, fmt.Errorf("open gzip gRPC frame: %w", err)
		}
		defer gz.Close()
		out, err := io.ReadAll(io.LimitReader(gz, int64(grpcMaxFrameBytes)+1))
		if err != nil {
			return nil, fmt.Errorf("read gzip gRPC frame: %w", err)
		}
		if len(out) > grpcMaxFrameBytes {
			return nil, fmt.Errorf("decompressed gRPC frame exceeds limit")
		}
		return out, nil
	default:
		return nil, fmt.Errorf("invalid gRPC compression flag %d", compressed)
	}
}

func frameGRPCMessage(msg []byte) []byte {
	frame := make([]byte, grpcFrameHeaderLen+len(msg))
	frame[0] = 0
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(msg)))
	copy(frame[grpcFrameHeaderLen:], msg)
	return frame
}

func writeGRPCError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Accept-Encoding", "gzip, identity")
	w.Header().Set("Grpc-Status", strconv.Itoa(code))
	if msg != "" {
		w.Header().Set("Grpc-Message", encodeGRPCMessage(msg))
	}
	w.WriteHeader(http.StatusOK)
}

func encodeGRPCMessage(msg string) string {
	var sb strings.Builder
	sb.Grow(len(msg))
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c >= 0x20 && c <= 0x7e && c != '%' {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}
