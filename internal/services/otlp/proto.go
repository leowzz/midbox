package otlp

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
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

// --- Traces Protobuf ---

func decodeTracesProtobuf(body []byte) ([]SpanRecord, error) {
	r := pbReader{b: body}
	now := time.Now().UnixNano()
	var out []SpanRecord
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid OTLP traces protobuf: %w", err)
		}
		if num == 1 && wt == wireBytes {
			rsBytes, err := r.readBytes()
			if err != nil {
				return nil, fmt.Errorf("invalid OTLP resource_spans: %w", err)
			}
			spans, err := decodePBResourceSpans(rsBytes, now)
			if err != nil {
				return nil, err
			}
			out = append(out, spans...)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBResourceSpans(data []byte, now int64) ([]SpanRecord, error) {
	r := pbReader{b: data}
	var resAttrs map[string]any
	var rawScopeSpans [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			resAttrs, err = decodePBResource(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawScopeSpans = append(rawScopeSpans, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}

	svc := serviceNameFromAttrs(resAttrs)
	var out []SpanRecord
	for _, ssBytes := range rawScopeSpans {
		spans, err := decodePBScopeSpans(ssBytes, svc, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, spans...)
	}
	return out, nil
}

func decodePBScopeSpans(data []byte, svc string, resAttrs map[string]any, now int64) ([]SpanRecord, error) {
	r := pbReader{b: data}
	var scopeName string
	var rawSpans [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			scopeName, err = decodePBScope(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawSpans = append(rawSpans, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}

	out := make([]SpanRecord, 0, len(rawSpans))
	for _, spBytes := range rawSpans {
		sp, err := decodePBSpan(spBytes, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, sp)
	}
	return out, nil
}

func decodePBSpan(data []byte, svc, scopeName string, resAttrs map[string]any, now int64) (SpanRecord, error) {
	r := pbReader{b: data}
	sp := SpanRecord{
		Service:            svc,
		ScopeName:          scopeName,
		Kind:               "UNSPECIFIED",
		StatusCode:         "UNSET",
		ResourceAttributes: cloneMap(resAttrs),
	}
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return sp, err
		}
		switch {
		case num == 1 && wt == wireBytes: // trace_id
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			sp.TraceID = hex.EncodeToString(b)
		case num == 2 && wt == wireBytes: // span_id
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			sp.SpanID = hex.EncodeToString(b)
		case num == 4 && wt == wireBytes: // parent_span_id
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			sp.ParentSpanID = hex.EncodeToString(b)
		case num == 5 && wt == wireBytes: // name
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			sp.Name = string(b)
		case num == 6 && wt == wireVarint: // kind
			v, err := r.readVarint()
			if err != nil {
				return sp, err
			}
			sp.Kind = spanKindFromInt(int(v))
		case num == 7 && wt == wireFixed64: // start_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return sp, err
			}
			sp.StartTimeUnixNano = int64(v)
		case num == 8 && wt == wireFixed64: // end_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return sp, err
			}
			sp.EndTimeUnixNano = int64(v)
		case num == 9 && wt == wireBytes: // attributes
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return sp, err
			}
			if k != "" {
				if sp.Attributes == nil {
					sp.Attributes = make(map[string]any)
				}
				sp.Attributes[k] = v
			}
		case num == 11 && wt == wireBytes: // events
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			ev, err := decodePBSpanEvent(b)
			if err != nil {
				return sp, err
			}
			sp.Events = append(sp.Events, ev)
		case num == 15 && wt == wireBytes: // status
			b, err := r.readBytes()
			if err != nil {
				return sp, err
			}
			code, msg, err := decodePBStatus(b)
			if err != nil {
				return sp, err
			}
			sp.StatusCode = code
			sp.StatusMessage = msg
		default:
			if err := r.skip(wt); err != nil {
				return sp, err
			}
		}
	}
	if sp.StartTimeUnixNano == 0 {
		sp.StartTimeUnixNano = now
	}
	if sp.EndTimeUnixNano < sp.StartTimeUnixNano {
		sp.EndTimeUnixNano = sp.StartTimeUnixNano
	}
	sp.DurationMs = float64(sp.EndTimeUnixNano-sp.StartTimeUnixNano) / 1e6
	return sp, nil
}

func decodePBSpanEvent(data []byte) (SpanEvent, error) {
	r := pbReader{b: data}
	var ev SpanEvent
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return ev, err
		}
		switch {
		case num == 1 && wt == wireFixed64:
			v, err := r.readFixed64()
			if err != nil {
				return ev, err
			}
			ev.TimeUnixNano = int64(v)
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return ev, err
			}
			ev.Name = string(b)
		case num == 3 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return ev, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return ev, err
			}
			if k != "" {
				if ev.Attributes == nil {
					ev.Attributes = make(map[string]any)
				}
				ev.Attributes[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return ev, err
			}
		}
	}
	return ev, nil
}

func decodePBStatus(data []byte) (string, string, error) {
	r := pbReader{b: data}
	code := "UNSET"
	var msg string
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return code, msg, err
		}
		switch {
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return code, msg, err
			}
			msg = string(b)
		case num == 3 && wt == wireVarint:
			v, err := r.readVarint()
			if err != nil {
				return code, msg, err
			}
			code = statusCodeFromInt(int(v))
		default:
			if err := r.skip(wt); err != nil {
				return code, msg, err
			}
		}
	}
	return code, msg, nil
}

// --- Metrics Protobuf ---

func decodeMetricsProtobuf(body []byte) ([]MetricRecord, error) {
	r := pbReader{b: body}
	now := time.Now().UnixNano()
	var out []MetricRecord
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid OTLP metrics protobuf: %w", err)
		}
		if num == 1 && wt == wireBytes {
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			ms, err := decodePBResourceMetrics(b, now)
			if err != nil {
				return nil, err
			}
			out = append(out, ms...)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBResourceMetrics(data []byte, now int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var resAttrs map[string]any
	var rawScopes [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			resAttrs, err = decodePBResource(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawScopes = append(rawScopes, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	svc := serviceNameFromAttrs(resAttrs)
	var out []MetricRecord
	for _, smBytes := range rawScopes {
		ms, err := decodePBScopeMetrics(smBytes, svc, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, ms...)
	}
	return out, nil
}

func decodePBScopeMetrics(data []byte, svc string, resAttrs map[string]any, now int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var scopeName string
	var rawMetrics [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			scopeName, err = decodePBScope(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawMetrics = append(rawMetrics, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	var out []MetricRecord
	for _, mBytes := range rawMetrics {
		ms, err := decodePBMetric(mBytes, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, ms...)
	}
	return out, nil
}

func decodePBMetric(data []byte, svc, scopeName string, resAttrs map[string]any, now int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var name, desc, unit string
	var gaugeData, sumData, histData []byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			name = string(b)
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			desc = string(b)
		case num == 3 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			unit = string(b)
		case num == 5 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			gaugeData = b
		case num == 7 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			sumData = b
		case num == 9 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			histData = b
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}

	var out []MetricRecord
	if gaugeData != nil {
		dps, err := decodePBNumberPointsContainer(gaugeData, "gauge", name, desc, unit, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, dps...)
	}
	if sumData != nil {
		dps, err := decodePBNumberPointsContainer(sumData, "sum", name, desc, unit, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, dps...)
	}
	if histData != nil {
		dps, err := decodePBHistogramContainer(histData, name, desc, unit, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, dps...)
	}
	return out, nil
}

func decodePBNumberPointsContainer(data []byte, typ, name, desc, unit, svc, scopeName string, resAttrs map[string]any, now int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var out []MetricRecord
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
			m, err := decodePBNumberDataPoint(b, typ, name, desc, unit, svc, scopeName, resAttrs, now)
			if err != nil {
				return nil, err
			}
			out = append(out, m)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBNumberDataPoint(data []byte, typ, name, desc, unit, svc, scopeName string, resAttrs map[string]any, now int64) (MetricRecord, error) {
	r := pbReader{b: data}
	m := MetricRecord{
		Name:               name,
		Description:        desc,
		Unit:               unit,
		Type:               typ,
		Service:            svc,
		ScopeName:          scopeName,
		TimeUnixNano:       now,
		ResourceAttributes: cloneMap(resAttrs),
	}
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return m, err
		}
		switch {
		case num == 3 && wt == wireFixed64: // time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			if v > 0 {
				m.TimeUnixNano = int64(v)
			}
		case num == 4 && wt == wireFixed64: // as_double
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.Value = math.Float64frombits(v)
		case num == 6 && wt == wireFixed64: // as_int (sfixed64)
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.Value = float64(int64(v))
		case num == 7 && wt == wireBytes: // attributes
			b, err := r.readBytes()
			if err != nil {
				return m, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return m, err
			}
			if k != "" {
				if m.Attributes == nil {
					m.Attributes = make(map[string]any)
				}
				m.Attributes[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return m, err
			}
		}
	}
	return m, nil
}

func decodePBHistogramContainer(data []byte, name, desc, unit, svc, scopeName string, resAttrs map[string]any, now int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var out []MetricRecord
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
			m, err := decodePBHistogramDataPoint(b, name, desc, unit, svc, scopeName, resAttrs, now)
			if err != nil {
				return nil, err
			}
			out = append(out, m)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBHistogramDataPoint(data []byte, name, desc, unit, svc, scopeName string, resAttrs map[string]any, now int64) (MetricRecord, error) {
	r := pbReader{b: data}
	m := MetricRecord{
		Name:               name,
		Description:        desc,
		Unit:               unit,
		Type:               "histogram",
		Service:            svc,
		ScopeName:          scopeName,
		TimeUnixNano:       now,
		ResourceAttributes: cloneMap(resAttrs),
	}
	hasSum := false
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return m, err
		}
		switch {
		case num == 3 && wt == wireFixed64: // time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			if v > 0 {
				m.TimeUnixNano = int64(v)
			}
		case num == 4 && wt == wireFixed64: // count
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.Count = v
		case num == 5 && wt == wireFixed64: // sum
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.Sum = math.Float64frombits(v)
			hasSum = true
		case num == 6 && wt == wireFixed64: // unpacked bucket_counts
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.BucketCounts = append(m.BucketCounts, v)
		case num == 6 && wt == wireBytes: // packed bucket_counts (repeated fixed64)
			b, err := r.readBytes()
			if err != nil {
				return m, err
			}
			if len(b)%8 != 0 {
				return m, errTruncated
			}
			for i := 0; i < len(b); i += 8 {
				m.BucketCounts = append(m.BucketCounts, binary.LittleEndian.Uint64(b[i:i+8]))
			}
		case num == 7 && wt == wireFixed64: // unpacked explicit_bounds
			v, err := r.readFixed64()
			if err != nil {
				return m, err
			}
			m.ExplicitBounds = append(m.ExplicitBounds, math.Float64frombits(v))
		case num == 7 && wt == wireBytes: // packed explicit_bounds (repeated double)
			b, err := r.readBytes()
			if err != nil {
				return m, err
			}
			if len(b)%8 != 0 {
				return m, errTruncated
			}
			for i := 0; i < len(b); i += 8 {
				m.ExplicitBounds = append(m.ExplicitBounds, math.Float64frombits(binary.LittleEndian.Uint64(b[i:i+8])))
			}
		case num == 9 && wt == wireBytes: // attributes
			b, err := r.readBytes()
			if err != nil {
				return m, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return m, err
			}
			if k != "" {
				if m.Attributes == nil {
					m.Attributes = make(map[string]any)
				}
				m.Attributes[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return m, err
			}
		}
	}
	if hasSum {
		if m.Count > 0 {
			m.Value = m.Sum / float64(m.Count)
		} else {
			m.Value = m.Sum
		}
	}
	return m, nil
}

// --- Logs Protobuf ---

func decodeLogsProtobuf(body []byte) ([]LogRecord, error) {
	r := pbReader{b: body}
	now := time.Now().UnixNano()
	var out []LogRecord
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid OTLP logs protobuf: %w", err)
		}
		if num == 1 && wt == wireBytes {
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			ls, err := decodePBResourceLogs(b, now)
			if err != nil {
				return nil, err
			}
			out = append(out, ls...)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodePBResourceLogs(data []byte, now int64) ([]LogRecord, error) {
	r := pbReader{b: data}
	var resAttrs map[string]any
	var rawScopes [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			resAttrs, err = decodePBResource(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawScopes = append(rawScopes, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	svc := serviceNameFromAttrs(resAttrs)
	var out []LogRecord
	for _, slBytes := range rawScopes {
		ls, err := decodePBScopeLogs(slBytes, svc, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, ls...)
	}
	return out, nil
}

func decodePBScopeLogs(data []byte, svc string, resAttrs map[string]any, now int64) ([]LogRecord, error) {
	r := pbReader{b: data}
	var scopeName string
	var rawLogs [][]byte
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			scopeName, err = decodePBScope(b)
			if err != nil {
				return nil, err
			}
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawLogs = append(rawLogs, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	out := make([]LogRecord, 0, len(rawLogs))
	for _, lBytes := range rawLogs {
		l, err := decodePBLogRecord(lBytes, svc, scopeName, resAttrs, now)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, nil
}

func decodePBLogRecord(data []byte, svc, scopeName string, resAttrs map[string]any, now int64) (LogRecord, error) {
	r := pbReader{b: data}
	lr := LogRecord{
		Service:            svc,
		ScopeName:          scopeName,
		ResourceAttributes: cloneMap(resAttrs),
	}
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return lr, err
		}
		switch {
		case num == 1 && wt == wireFixed64: // time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return lr, err
			}
			lr.TimeUnixNano = int64(v)
		case num == 2 && wt == wireVarint: // severity_number
			v, err := r.readVarint()
			if err != nil {
				return lr, err
			}
			lr.SeverityNumber = int(v)
		case num == 3 && wt == wireBytes: // severity_text
			b, err := r.readBytes()
			if err != nil {
				return lr, err
			}
			lr.SeverityText = string(b)
		case num == 5 && wt == wireBytes: // body (AnyValue)
			b, err := r.readBytes()
			if err != nil {
				return lr, err
			}
			v, err := decodePBAnyValue(b)
			if err != nil {
				return lr, err
			}
			switch tv := v.(type) {
			case string:
				lr.Body = tv
			case nil:
				lr.Body = ""
			default:
				if encoded, err := json.Marshal(tv); err == nil {
					lr.Body = string(encoded)
				} else {
					lr.Body = fmt.Sprint(tv)
				}
			}
		case num == 6 && wt == wireBytes: // attributes
			b, err := r.readBytes()
			if err != nil {
				return lr, err
			}
			k, v, err := decodePBKeyValue(b)
			if err != nil {
				return lr, err
			}
			if k != "" {
				if lr.Attributes == nil {
					lr.Attributes = make(map[string]any)
				}
				lr.Attributes[k] = v
			}
		case num == 9 && wt == wireBytes: // trace_id
			b, err := r.readBytes()
			if err != nil {
				return lr, err
			}
			lr.TraceID = hex.EncodeToString(b)
		case num == 10 && wt == wireBytes: // span_id
			b, err := r.readBytes()
			if err != nil {
				return lr, err
			}
			lr.SpanID = hex.EncodeToString(b)
		case num == 11 && wt == wireFixed64: // observed_time_unix_nano
			v, err := r.readFixed64()
			if err != nil {
				return lr, err
			}
			lr.ObservedTimeUnixNano = int64(v)
		default:
			if err := r.skip(wt); err != nil {
				return lr, err
			}
		}
	}
	if lr.TimeUnixNano == 0 && lr.ObservedTimeUnixNano > 0 {
		lr.TimeUnixNano = lr.ObservedTimeUnixNano
	}
	if lr.TimeUnixNano == 0 {
		lr.TimeUnixNano = now
	}
	if lr.ObservedTimeUnixNano == 0 {
		lr.ObservedTimeUnixNano = lr.TimeUnixNano
	}
	lr.SeverityNumber, lr.SeverityText = normalizeSeverity(lr.SeverityNumber, lr.SeverityText)
	return lr, nil
}
