package otlp

import (
	"encoding/hex"
	"fmt"
	"time"
)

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
