package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// flexInt64 unmarshals JSON numbers or quoted numeric strings (as used in OTLP JSON for int64/fixed64).
type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		*f = 0
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			*f = flexInt64(v)
			return nil
		}
		if u, err := strconv.ParseUint(s, 10, 64); err == nil {
			*f = flexInt64(u)
			return nil
		}
		return fmt.Errorf("invalid int64 string %q", s)
	}
	var num json.Number
	if err := json.Unmarshal(data, &num); err != nil {
		return err
	}
	if v, err := num.Int64(); err == nil {
		*f = flexInt64(v)
		return nil
	}
	if fv, err := num.Float64(); err == nil {
		*f = flexInt64(int64(fv))
		return nil
	}
	return fmt.Errorf("invalid int64 number %q", string(data))
}

type flexUint64 uint64

func (f *flexUint64) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		*f = 0
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		*f = flexUint64(v)
		return nil
	}
	var num json.Number
	if err := json.Unmarshal(data, &num); err != nil {
		return err
	}
	if v, err := strconv.ParseUint(num.String(), 10, 64); err == nil {
		*f = flexUint64(v)
		return nil
	}
	if fv, err := num.Float64(); err == nil && fv >= 0 {
		*f = flexUint64(uint64(fv))
		return nil
	}
	return fmt.Errorf("invalid uint64 number %q", string(data))
}

type flexFloat64 float64

func (f *flexFloat64) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		*f = 0
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		*f = flexFloat64(v)
		return nil
	}
	var v float64
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	*f = flexFloat64(v)
	return nil
}

type otlpJSONAnyValue struct {
	StringValue *string           `json:"stringValue,omitempty"`
	BoolValue   *bool             `json:"boolValue,omitempty"`
	IntValue    *flexInt64        `json:"intValue,omitempty"`
	DoubleValue *flexFloat64      `json:"doubleValue,omitempty"`
	BytesValue  *string           `json:"bytesValue,omitempty"`
	ArrayValue  *otlpJSONArrayVal `json:"arrayValue,omitempty"`
	KvlistValue *otlpJSONKvList   `json:"kvlistValue,omitempty"`
}

type otlpJSONArrayVal struct {
	Values []otlpJSONAnyValue `json:"values"`
}

type otlpJSONKvList struct {
	Values []otlpJSONKeyValue `json:"values"`
}

type otlpJSONKeyValue struct {
	Key   string           `json:"key"`
	Value otlpJSONAnyValue `json:"value"`
}

type otlpJSONResource struct {
	Attributes []otlpJSONKeyValue `json:"attributes"`
}

type otlpJSONScope struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

func decodeAnyValue(v otlpJSONAnyValue) any {
	switch {
	case v.StringValue != nil:
		return *v.StringValue
	case v.BoolValue != nil:
		return *v.BoolValue
	case v.IntValue != nil:
		return int64(*v.IntValue)
	case v.DoubleValue != nil:
		return float64(*v.DoubleValue)
	case v.BytesValue != nil:
		return *v.BytesValue
	case v.ArrayValue != nil:
		out := make([]any, 0, len(v.ArrayValue.Values))
		for _, item := range v.ArrayValue.Values {
			out = append(out, decodeAnyValue(item))
		}
		return out
	case v.KvlistValue != nil:
		return decodeKeyValues(v.KvlistValue.Values)
	default:
		return nil
	}
}

func decodeKeyValues(kvs []otlpJSONKeyValue) map[string]any {
	if len(kvs) == 0 {
		return nil
	}
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		out[kv.Key] = decodeAnyValue(kv.Value)
	}
	return out
}

func normalizeIDHex(raw string, expectedBytes int) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) == expectedBytes*2 {
		if _, err := hex.DecodeString(s); err == nil {
			return strings.ToLower(s)
		}
	}
	// Fallback: protojson serializers may encode bytes fields as base64.
	if b, err := base64.StdEncoding.DecodeString(s); err == nil && len(b) == expectedBytes {
		return hex.EncodeToString(b)
	}
	return strings.ToLower(s)
}

func parseEnumToken(raw json.RawMessage) (int, string) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return 0, ""
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return 0, s
		}
	}
	var n int
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, ""
	}
	return 0, ""
}

// --- Traces JSON ---

type otlpJSONExportTraces struct {
	ResourceSpans []struct {
		Resource   otlpJSONResource `json:"resource"`
		ScopeSpans []struct {
			Scope otlpJSONScope `json:"scope"`
			Spans []struct {
				TraceID           string             `json:"traceId"`
				SpanID            string             `json:"spanId"`
				ParentSpanID      string             `json:"parentSpanId"`
				Name              string             `json:"name"`
				Kind              json.RawMessage    `json:"kind"`
				StartTimeUnixNano flexInt64          `json:"startTimeUnixNano"`
				EndTimeUnixNano   flexInt64          `json:"endTimeUnixNano"`
				Attributes        []otlpJSONKeyValue `json:"attributes"`
				Events            []struct {
					TimeUnixNano flexInt64          `json:"timeUnixNano"`
					Name         string             `json:"name"`
					Attributes   []otlpJSONKeyValue `json:"attributes"`
				} `json:"events"`
				Status *struct {
					Message string          `json:"message"`
					Code    json.RawMessage `json:"code"`
				} `json:"status"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

func decodeTracesJSON(body []byte) ([]SpanRecord, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	var req otlpJSONExportTraces
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid OTLP traces JSON: %w", err)
	}
	now := time.Now().UnixNano()
	var out []SpanRecord
	for _, rs := range req.ResourceSpans {
		resAttrs := decodeKeyValues(rs.Resource.Attributes)
		svc := serviceNameFromAttrs(resAttrs)
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				startNano := int64(sp.StartTimeUnixNano)
				endNano := int64(sp.EndTimeUnixNano)
				if startNano == 0 {
					startNano = now
				}
				if endNano < startNano {
					endNano = startNano
				}
				kindNum, kindStr := parseEnumToken(sp.Kind)
				kind := spanKindFromInt(kindNum)
				if kindStr != "" {
					kind = normalizeSpanKind(kindStr)
				}
				statusCode := "UNSET"
				statusMsg := ""
				if sp.Status != nil {
					statusMsg = sp.Status.Message
					cNum, cStr := parseEnumToken(sp.Status.Code)
					if cStr != "" {
						statusCode = normalizeStatusCode(cStr)
					} else {
						statusCode = statusCodeFromInt(cNum)
					}
				}
				events := make([]SpanEvent, 0, len(sp.Events))
				for _, ev := range sp.Events {
					events = append(events, SpanEvent{
						TimeUnixNano: int64(ev.TimeUnixNano),
						Name:         ev.Name,
						Attributes:   decodeKeyValues(ev.Attributes),
					})
				}
				out = append(out, SpanRecord{
					TraceID:            normalizeIDHex(sp.TraceID, 16),
					SpanID:             normalizeIDHex(sp.SpanID, 8),
					ParentSpanID:       normalizeIDHex(sp.ParentSpanID, 8),
					Name:               sp.Name,
					Kind:               kind,
					Service:            svc,
					ScopeName:          ss.Scope.Name,
					StartTimeUnixNano:  startNano,
					EndTimeUnixNano:    endNano,
					DurationMs:         float64(endNano-startNano) / 1e6,
					StatusCode:         statusCode,
					StatusMessage:      statusMsg,
					Attributes:         decodeKeyValues(sp.Attributes),
					ResourceAttributes: cloneMap(resAttrs),
					Events:             events,
				})
			}
		}
	}
	return out, nil
}

// --- Metrics JSON ---

type otlpJSONNumberDataPoint struct {
	Attributes        []otlpJSONKeyValue `json:"attributes"`
	StartTimeUnixNano flexInt64          `json:"startTimeUnixNano"`
	TimeUnixNano      flexInt64          `json:"timeUnixNano"`
	AsDouble          *flexFloat64       `json:"asDouble,omitempty"`
	AsInt             *flexInt64         `json:"asInt,omitempty"`
}

type otlpJSONHistogramDataPoint struct {
	Attributes        []otlpJSONKeyValue `json:"attributes"`
	StartTimeUnixNano flexInt64          `json:"startTimeUnixNano"`
	TimeUnixNano      flexInt64          `json:"timeUnixNano"`
	Count             flexUint64         `json:"count"`
	Sum               *flexFloat64       `json:"sum,omitempty"`
	BucketCounts      []flexUint64       `json:"bucketCounts"`
	ExplicitBounds    []flexFloat64      `json:"explicitBounds"`
}

type otlpJSONExportMetrics struct {
	ResourceMetrics []struct {
		Resource     otlpJSONResource `json:"resource"`
		ScopeMetrics []struct {
			Scope   otlpJSONScope `json:"scope"`
			Metrics []struct {
				Name        string `json:"name"`
				Description string `json:"description"`
				Unit        string `json:"unit"`
				Gauge       *struct {
					DataPoints []otlpJSONNumberDataPoint `json:"dataPoints"`
				} `json:"gauge,omitempty"`
				Sum *struct {
					DataPoints []otlpJSONNumberDataPoint `json:"dataPoints"`
				} `json:"sum,omitempty"`
				Histogram *struct {
					DataPoints []otlpJSONHistogramDataPoint `json:"dataPoints"`
				} `json:"histogram,omitempty"`
			} `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

func decodeMetricsJSON(body []byte) ([]MetricRecord, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	var req otlpJSONExportMetrics
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid OTLP metrics JSON: %w", err)
	}
	now := time.Now().UnixNano()
	var out []MetricRecord
	for _, rm := range req.ResourceMetrics {
		resAttrs := decodeKeyValues(rm.Resource.Attributes)
		svc := serviceNameFromAttrs(resAttrs)
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Gauge != nil {
					for _, dp := range m.Gauge.DataPoints {
						out = append(out, numberDPToMetric("gauge", m.Name, m.Description, m.Unit, svc, sm.Scope.Name, resAttrs, dp, now))
					}
				}
				if m.Sum != nil {
					for _, dp := range m.Sum.DataPoints {
						out = append(out, numberDPToMetric("sum", m.Name, m.Description, m.Unit, svc, sm.Scope.Name, resAttrs, dp, now))
					}
				}
				if m.Histogram != nil {
					for _, dp := range m.Histogram.DataPoints {
						ts := int64(dp.TimeUnixNano)
						if ts == 0 {
							ts = now
						}
						var sumVal float64
						if dp.Sum != nil {
							sumVal = float64(*dp.Sum)
						}
						val := sumVal
						if dp.Count > 0 && dp.Sum != nil {
							val = sumVal / float64(dp.Count)
						}
						buckets := make([]uint64, len(dp.BucketCounts))
						for i, bc := range dp.BucketCounts {
							buckets[i] = uint64(bc)
						}
						bounds := make([]float64, len(dp.ExplicitBounds))
						for i, b := range dp.ExplicitBounds {
							bounds[i] = float64(b)
						}
						out = append(out, MetricRecord{
							Name:               m.Name,
							Description:        m.Description,
							Unit:               m.Unit,
							Type:               "histogram",
							Service:            svc,
							ScopeName:          sm.Scope.Name,
							TimeUnixNano:       ts,
							Value:              val,
							Count:              uint64(dp.Count),
							Sum:                sumVal,
							BucketCounts:       buckets,
							ExplicitBounds:     bounds,
							Attributes:         decodeKeyValues(dp.Attributes),
							ResourceAttributes: cloneMap(resAttrs),
						})
					}
				}
			}
		}
	}
	return out, nil
}

func numberDPToMetric(typ, name, desc, unit, svc, scope string, resAttrs map[string]any, dp otlpJSONNumberDataPoint, now int64) MetricRecord {
	ts := int64(dp.TimeUnixNano)
	if ts == 0 {
		ts = now
	}
	var val float64
	if dp.AsDouble != nil {
		val = float64(*dp.AsDouble)
	} else if dp.AsInt != nil {
		val = float64(*dp.AsInt)
	}
	return MetricRecord{
		Name:               name,
		Description:        desc,
		Unit:               unit,
		Type:               typ,
		Service:            svc,
		ScopeName:          scope,
		TimeUnixNano:       ts,
		Value:              val,
		Attributes:         decodeKeyValues(dp.Attributes),
		ResourceAttributes: cloneMap(resAttrs),
	}
}

// --- Logs JSON ---

type otlpJSONExportLogs struct {
	ResourceLogs []struct {
		Resource  otlpJSONResource `json:"resource"`
		ScopeLogs []struct {
			Scope      otlpJSONScope `json:"scope"`
			LogRecords []struct {
				TimeUnixNano         flexInt64          `json:"timeUnixNano"`
				ObservedTimeUnixNano flexInt64          `json:"observedTimeUnixNano"`
				SeverityNumber       json.RawMessage    `json:"severityNumber"`
				SeverityText         string             `json:"severityText"`
				Body                 *otlpJSONAnyValue  `json:"body,omitempty"`
				Attributes           []otlpJSONKeyValue `json:"attributes"`
				TraceID              string             `json:"traceId"`
				SpanID               string             `json:"spanId"`
			} `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

func decodeLogsJSON(body []byte) ([]LogRecord, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	var req otlpJSONExportLogs
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid OTLP logs JSON: %w", err)
	}
	now := time.Now().UnixNano()
	var out []LogRecord
	for _, rl := range req.ResourceLogs {
		resAttrs := decodeKeyValues(rl.Resource.Attributes)
		svc := serviceNameFromAttrs(resAttrs)
		for _, sl := range rl.ScopeLogs {
			for _, lr := range sl.LogRecords {
				ts := int64(lr.TimeUnixNano)
				obs := int64(lr.ObservedTimeUnixNano)
				if ts == 0 && obs > 0 {
					ts = obs
				}
				if ts == 0 {
					ts = now
				}
				if obs == 0 {
					obs = ts
				}
				sevNum, sevToken := parseEnumToken(lr.SeverityNumber)
				sevText := lr.SeverityText
				if sevText == "" && sevToken != "" {
					sevText = strings.TrimPrefix(strings.ToUpper(sevToken), "SEVERITY_NUMBER_")
				}
				sevNum, sevText = normalizeSeverity(sevNum, sevText)

				var msg string
				if lr.Body != nil {
					v := decodeAnyValue(*lr.Body)
					switch tv := v.(type) {
					case string:
						msg = tv
					case nil:
						msg = ""
					default:
						if b, err := json.Marshal(tv); err == nil {
							msg = string(b)
						} else {
							msg = fmt.Sprint(tv)
						}
					}
				}
				out = append(out, LogRecord{
					TimeUnixNano:         ts,
					ObservedTimeUnixNano: obs,
					SeverityNumber:       sevNum,
					SeverityText:         sevText,
					Body:                 msg,
					Service:              svc,
					ScopeName:            sl.Scope.Name,
					TraceID:              normalizeIDHex(lr.TraceID, 16),
					SpanID:               normalizeIDHex(lr.SpanID, 8),
					Attributes:           decodeKeyValues(lr.Attributes),
					ResourceAttributes:   cloneMap(resAttrs),
				})
			}
		}
	}
	return out, nil
}
