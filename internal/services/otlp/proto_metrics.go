package otlp

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
)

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
