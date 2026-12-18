package otlp

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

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
