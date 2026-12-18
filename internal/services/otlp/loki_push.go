package otlp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Lightweight Grafana Loki Push compatible ingestion on POST /loki/api/v1/push.
// Supports both Loki JSON push (with optional gzip and Loki v3 structured metadata)
// and Snappy-compressed logproto.PushRequest protobuf (Promtail / Alloy / Vector).

func (h *httpHandler) handleLokiPush(w http.ResponseWriter, r *http.Request) {
	logs, err := readAndDecodeLokiPush(r)
	if err != nil {
		h.recordIngestErr("loki", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(logs) > 0 {
		h.store.AppendLogs(logs)
	}
	h.recordOp()
	w.WriteHeader(http.StatusNoContent)
}

func readAndDecodeLokiPush(r *http.Request) ([]LogRecord, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxOTLPBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read loki push body: %w", err)
	}
	if len(raw) > maxOTLPBodyBytes {
		return nil, fmt.Errorf("request body exceeds %d bytes", maxOTLPBodyBytes)
	}
	if len(raw) == 0 {
		return nil, nil
	}

	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	isProto := strings.Contains(ct, "application/x-protobuf") || strings.Contains(ct, "protobuf")

	switch {
	case strings.Contains(enc, "gzip"):
		decoded, err := gunzipBounded(raw, maxOTLPBodyBytes)
		if err != nil {
			return nil, fmt.Errorf("invalid gzip loki body: %w", err)
		}
		if isProto {
			return decodeLokiPushProtobuf(decoded)
		}
		return decodeLokiPushJSON(decoded)
	case strings.Contains(enc, "snappy"):
		decoded, err := snappyDecodeBounded(raw, maxOTLPBodyBytes)
		if err != nil {
			return nil, fmt.Errorf("invalid snappy loki body: %w", err)
		}
		if isProto || (len(decoded) > 0 && decoded[0] != '{') {
			return decodeLokiPushProtobuf(decoded)
		}
		return decodeLokiPushJSON(decoded)
	}

	if isProto {
		// Promtail / Grafana Alloy / Vector send Snappy-compressed logproto.PushRequest
		// with Content-Type: application/x-protobuf and typically no Content-Encoding header.
		if enc == "identity" || enc == "none" {
			return decodeLokiPushProtobuf(raw)
		}
		if decoded, snErr := snappyDecodeBounded(raw, maxOTLPBodyBytes); snErr == nil {
			if logs, pbErr := decodeLokiPushProtobuf(decoded); pbErr == nil {
				if len(logs) > 0 {
					return logs, nil
				}
				if rawLogs, rawErr := decodeLokiPushProtobuf(raw); rawErr == nil && len(rawLogs) > 0 {
					return rawLogs, nil
				}
				return logs, nil
			}
		}
		return decodeLokiPushProtobuf(raw)
	}

	return decodeLokiPushJSON(raw)
}

// --- Loki JSON Push ---

type lokiJSONPushRequest struct {
	Streams []lokiJSONStream `json:"streams"`
}

type lokiJSONStream struct {
	Stream map[string]string   `json:"stream"`
	Values [][]json.RawMessage `json:"values"`
}

func decodeLokiPushJSON(body []byte) ([]LogRecord, error) {
	var req lokiJSONPushRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid loki json push: %w", err)
	}
	now := time.Now().UnixNano()
	var out []LogRecord

	for _, st := range req.Streams {
		for _, val := range st.Values {
			if len(val) < 2 {
				continue
			}
			tsNs, err := parseLokiJSONTimestamp(val[0], now)
			if err != nil {
				return nil, fmt.Errorf("invalid loki timestamp: %w", err)
			}
			var line string
			if err := json.Unmarshal(val[1], &line); err != nil {
				return nil, fmt.Errorf("invalid loki log line: %w", err)
			}
			var structured map[string]any
			if len(val) >= 3 && len(val[2]) > 0 && string(val[2]) != "null" {
				if err := json.Unmarshal(val[2], &structured); err != nil {
					return nil, fmt.Errorf("invalid loki structured metadata: %w", err)
				}
			}
			out = append(out, buildLokiLogRecord(st.Stream, structured, tsNs, line, now))
		}
	}
	return out, nil
}

func parseLokiJSONTimestamp(raw json.RawMessage, fallbackNs int64) (int64, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		s = strings.TrimSpace(s)
		if s == "" {
			return fallbackNs, nil
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			if n <= 0 {
				return fallbackNs, nil
			}
			return n, nil
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UnixNano(), nil
		}
		return 0, fmt.Errorf("cannot parse timestamp %q", s)
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		if n <= 0 {
			return fallbackNs, nil
		}
		return n, nil
	}
	return 0, fmt.Errorf("unsupported timestamp value %s", string(raw))
}

// --- Loki Protobuf Push (logproto.PushRequest) ---

func decodeLokiPushProtobuf(body []byte) ([]LogRecord, error) {
	r := pbReader{b: body}
	now := time.Now().UnixNano()
	var out []LogRecord
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid loki protobuf push: %w", err)
		}
		if num == 1 && wt == wireBytes { // repeated StreamAdapter streams = 1
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			logs, err := decodeLokiPBStream(b, now)
			if err != nil {
				return nil, err
			}
			out = append(out, logs...)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func decodeLokiPBStream(data []byte, now int64) ([]LogRecord, error) {
	r := pbReader{b: data}
	var rawLabels string
	var rawEntries [][]byte

	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, err
		}
		switch {
		case num == 1 && wt == wireBytes: // string labels = 1
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawLabels = string(b)
		case num == 2 && wt == wireBytes: // repeated EntryAdapter entries = 2
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			rawEntries = append(rawEntries, b)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}

	labels := parseLokiLabels(rawLabels)
	out := make([]LogRecord, 0, len(rawEntries))
	for _, entryBytes := range rawEntries {
		tsNs, line, structured, err := decodeLokiPBEntry(entryBytes, now)
		if err != nil {
			return nil, err
		}
		out = append(out, buildLokiLogRecord(labels, structured, tsNs, line, now))
	}
	return out, nil
}

func decodeLokiPBEntry(data []byte, now int64) (int64, string, map[string]any, error) {
	r := pbReader{b: data}
	var tsNs int64
	var line string
	var structured map[string]any

	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return 0, "", nil, err
		}
		switch {
		case num == 1 && wt == wireBytes: // google.protobuf.Timestamp timestamp = 1
			b, err := r.readBytes()
			if err != nil {
				return 0, "", nil, err
			}
			ts, err := decodePBTimestamp(b)
			if err != nil {
				return 0, "", nil, err
			}
			tsNs = ts
		case num == 2 && wt == wireBytes: // string line = 2
			b, err := r.readBytes()
			if err != nil {
				return 0, "", nil, err
			}
			line = string(b)
		case num == 3 && wt == wireBytes: // repeated LabelPairAdapter structuredMetadata = 3
			b, err := r.readBytes()
			if err != nil {
				return 0, "", nil, err
			}
			k, v, err := decodePromLabel(b)
			if err != nil {
				return 0, "", nil, err
			}
			if k != "" {
				if structured == nil {
					structured = make(map[string]any)
				}
				structured[k] = v
			}
		default:
			if err := r.skip(wt); err != nil {
				return 0, "", nil, err
			}
		}
	}

	if tsNs <= 0 {
		tsNs = now
	}
	return tsNs, line, structured, nil
}

func decodePBTimestamp(data []byte) (int64, error) {
	r := pbReader{b: data}
	var secs, nanos int64
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return 0, err
		}
		switch {
		case num == 1 && wt == wireVarint: // int64 seconds
			v, err := r.readVarint()
			if err != nil {
				return 0, err
			}
			secs = int64(v)
		case num == 2 && wt == wireVarint: // int32 nanos
			v, err := r.readVarint()
			if err != nil {
				return 0, err
			}
			nanos = int64(int32(v))
		default:
			if err := r.skip(wt); err != nil {
				return 0, err
			}
		}
	}
	if secs == 0 && nanos == 0 {
		return 0, nil
	}
	return secs*int64(time.Second) + nanos, nil
}

// parseLokiLabels parses PromQL/Loki stream label sets such as `{job="api", level="error", msg="a, \"b\""}`.
func parseLokiLabels(raw string) map[string]string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "{")
	s = strings.TrimSuffix(s, "}")
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}

	out := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == ',' || s[i] == '\n' || s[i] == '\r') {
			i++
		}
		if i >= n {
			break
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq <= 0 {
			break
		}
		key := strings.TrimSpace(s[i : i+eq])
		i += eq + 1
		for i < n && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= n {
			break
		}

		var val string
		if s[i] == '"' {
			i++
			var sb strings.Builder
			for i < n && s[i] != '"' {
				if s[i] == '\\' && i+1 < n {
					i++
					switch s[i] {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					case 'r':
						sb.WriteByte('\r')
					case '\\', '"':
						sb.WriteByte(s[i])
					default:
						sb.WriteByte(s[i])
					}
				} else {
					sb.WriteByte(s[i])
				}
				i++
			}
			if i < n && s[i] == '"' {
				i++
			}
			val = sb.String()
		} else {
			start := i
			for i < n && s[i] != ',' {
				i++
			}
			val = strings.TrimSpace(s[start:i])
		}
		if key != "" {
			out[key] = val
		}
	}
	return out
}

func buildLokiLogRecord(labels map[string]string, structured map[string]any, tsNs int64, line string, nowNs int64) LogRecord {
	if tsNs <= 0 {
		tsNs = nowNs
	}
	svc, svcKey := resolveServiceLabel(labels, "loki", "service_name", "service.name", "service", "app", "job")

	rawSeverity := ""
	for _, k := range []string{"level", "severity", "lvl"} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			rawSeverity = v
			break
		}
	}
	if rawSeverity == "" && structured != nil {
		for _, k := range []string{"level", "severity", "lvl"} {
			if v, ok := structured[k]; ok && v != nil {
				if s := strings.TrimSpace(fmt.Sprint(v)); s != "" {
					rawSeverity = s
					break
				}
			}
		}
	}
	sevNum, sevText := normalizeLokiSeverity(rawSeverity)

	var attrs map[string]any
	if len(labels) > 0 || len(structured) > 0 {
		attrs = make(map[string]any, len(labels)+len(structured))
		for k, v := range labels {
			if k == svcKey {
				continue
			}
			attrs[k] = v
		}
		for k, v := range structured {
			attrs[k] = v
		}
		if len(attrs) == 0 {
			attrs = nil
		}
	}

	traceID := extractCorrID(labels, structured, "trace_id", "traceID", "traceId")
	spanID := extractCorrID(labels, structured, "span_id", "spanID", "spanId")

	return LogRecord{
		TimeUnixNano:         tsNs,
		ObservedTimeUnixNano: tsNs,
		SeverityNumber:       sevNum,
		SeverityText:         sevText,
		Body:                 line,
		Service:              svc,
		ScopeName:            "loki.push",
		TraceID:              strings.ToLower(traceID),
		SpanID:               strings.ToLower(spanID),
		Attributes:           attrs,
		ResourceAttributes:   map[string]any{"service.name": svc},
	}
}

func normalizeLokiSeverity(raw string) (int, string) {
	t := strings.ToUpper(strings.TrimSpace(raw))
	switch {
	case strings.HasPrefix(t, "CRIT"), strings.HasPrefix(t, "PANIC"), strings.HasPrefix(t, "DPANIC"), strings.HasPrefix(t, "EMERG"), strings.HasPrefix(t, "ALERT"):
		return 21, "FATAL"
	case t == "WRN" || strings.HasPrefix(t, "WARN"):
		return 13, "WARN"
	case t == "INF":
		return 9, "INFO"
	case t == "DBG":
		return 5, "DEBUG"
	case t == "TRC":
		return 1, "TRACE"
	default:
		return normalizeSeverity(0, raw)
	}
}

func extractCorrID(labels map[string]string, structured map[string]any, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return v
		}
		if structured != nil {
			if v, ok := structured[k]; ok && v != nil {
				if s := strings.TrimSpace(fmt.Sprint(v)); s != "" && s != "<nil>" {
					return s
				}
			}
		}
	}
	return ""
}
