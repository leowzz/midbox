package otlp

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
)

// Hand-written zero-dependency Protobuf wire decoder for OpenTelemetry OTLP v1
// ExportTraceServiceRequest, ExportMetricsServiceRequest, and ExportLogsServiceRequest.

const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

var (
	errTruncated = errors.New("protobuf: unexpected EOF")
	errVarint    = errors.New("protobuf: varint overflow")
	errWireType  = errors.New("protobuf: unsupported wire type")
)

type pbReader struct {
	b []byte
	i int
}

func (r *pbReader) eof() bool {
	return r.i >= len(r.b)
}

func (r *pbReader) readVarint() (uint64, error) {
	var x uint64
	var s uint
	for {
		if r.i >= len(r.b) {
			return 0, errTruncated
		}
		c := r.b[r.i]
		r.i++
		if c < 0x80 {
			if s >= 64 || (s == 63 && c > 1) {
				return 0, errVarint
			}
			return x | uint64(c)<<s, nil
		}
		x |= uint64(c&0x7f) << s
		s += 7
		if s >= 64 {
			return 0, errVarint
		}
	}
}

func (r *pbReader) readTag() (fieldNum int, wireType int, err error) {
	v, err := r.readVarint()
	if err != nil {
		return 0, 0, err
	}
	fieldNum = int(v >> 3)
	wireType = int(v & 0x7)
	if fieldNum <= 0 {
		return 0, 0, fmt.Errorf("protobuf: invalid field number %d", fieldNum)
	}
	return fieldNum, wireType, nil
}

func (r *pbReader) readFixed64() (uint64, error) {
	if r.i+8 > len(r.b) {
		return 0, errTruncated
	}
	v := binary.LittleEndian.Uint64(r.b[r.i : r.i+8])
	r.i += 8
	return v, nil
}

func (r *pbReader) readFixed32() (uint32, error) {
	if r.i+4 > len(r.b) {
		return 0, errTruncated
	}
	v := binary.LittleEndian.Uint32(r.b[r.i : r.i+4])
	r.i += 4
	return v, nil
}

func (r *pbReader) readBytes() ([]byte, error) {
	n, err := r.readVarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.b)-r.i) {
		return nil, errTruncated
	}
	out := r.b[r.i : r.i+int(n)]
	r.i += int(n)
	return out, nil
}

func (r *pbReader) skip(wireType int) error {
	switch wireType {
	case wireVarint:
		_, err := r.readVarint()
		return err
	case wireFixed64:
		_, err := r.readFixed64()
		return err
	case wireBytes:
		_, err := r.readBytes()
		return err
	case wireFixed32:
		_, err := r.readFixed32()
		return err
	default:
		return fmt.Errorf("%w: %d", errWireType, wireType)
	}
}

// --- Common OTLP messages ---

func decodePBResource(data []byte) (map[string]any, error) {
	r := pbReader{b: data}
	var attrs map[string]any
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		if num == 1 && wt == wireBytes {
			kvBytes, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			k, v, err := decodePBKeyValue(kvBytes)
			if err != nil {
				return nil, err
			}
			if k != "" {
				if attrs == nil {
					attrs = make(map[string]any)
				}
				attrs[k] = v
			}
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return attrs, nil
}

func decodePBScope(data []byte) (string, error) {
	r := pbReader{b: data}
	var name string
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return "", err
		}
		if num == 1 && wt == wireBytes {
			b, err := r.readBytes()
			if err != nil {
				return "", err
			}
			name = string(b)
		} else {
			if err := r.skip(wt); err != nil {
				return "", err
			}
		}
	}
	return name, nil
}

func decodePBKeyValue(data []byte) (string, any, error) {
	r := pbReader{b: data}
	var key string
	var val any
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return "", nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return "", nil, err
			}
			key = string(b)
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return "", nil, err
			}
			v, err := decodePBAnyValue(b)
			if err != nil {
				return "", nil, err
			}
			val = v
		default:
			if err := r.skip(wt); err != nil {
				return "", nil, err
			}
		}
	}
	return key, val, nil
}

func decodePBAnyValue(data []byte) (any, error) {
	r := pbReader{b: data}
	var val any
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes: // string_value
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			val = string(b)
		case num == 2 && wt == wireVarint: // bool_value
			v, err := r.readVarint()
			if err != nil {
				return nil, err
			}
			val = v != 0
		case num == 3 && wt == wireVarint: // int_value
			v, err := r.readVarint()
			if err != nil {
				return nil, err
			}
			val = int64(v)
		case num == 4 && wt == wireFixed64: // double_value
			v, err := r.readFixed64()
			if err != nil {
				return nil, err
			}
			val = math.Float64frombits(v)
		case num == 5 && wt == wireBytes: // array_value
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			arr, err := decodePBArrayValue(b)
			if err != nil {
				return nil, err
			}
			val = arr
		case num == 6 && wt == wireBytes: // kvlist_value
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			m, err := decodePBKvList(b)
			if err != nil {
				return nil, err
			}
			val = m
		case num == 7 && wt == wireBytes: // bytes_value
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			val = hex.EncodeToString(b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return val, nil
}

func decodePBArrayValue(data []byte) ([]any, error) {
	r := pbReader{b: data}
	var out []any
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		if num == 1 && wt == wireBytes {
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			v, err := decodePBAnyValue(b)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBKvList(data []byte) (map[string]any, error) {
	r := pbReader{b: data}
	out := make(map[string]any)
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		if num == 1 && wt == wireBytes {
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return nil, err
			}
			if k != "" {
				out[k] = v
			}
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}
