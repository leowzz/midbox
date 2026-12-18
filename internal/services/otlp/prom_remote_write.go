package otlp

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/klauspost/compress/snappy"
)

// Lightweight Prometheus Remote Write v1 (prompb.WriteRequest) ingestion.
// Supports Snappy block compression (standard Prometheus Remote Write), gzip,
// and uncompressed protobuf payloads on POST /api/v1/write and /prom/api/v1/write.

func (h *httpHandler) handlePromRemoteWrite(w http.ResponseWriter, r *http.Request) {
	metrics, err := readAndDecodePromRemoteWrite(r)
	if err != nil {
		h.recordIngestErr("prometheus", http.StatusBadRequest, err)
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(metrics) > 0 {
		h.store.AppendMetrics(metrics)
	}
	h.recordOp()
	w.WriteHeader(http.StatusNoContent)
}

func readAndDecodePromRemoteWrite(r *http.Request) ([]MetricRecord, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxOTLPBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read prometheus remote write body: %w", err)
	}
	if len(raw) > maxOTLPBodyBytes {
		return nil, fmt.Errorf("request body exceeds %d bytes", maxOTLPBodyBytes)
	}
	if len(raw) == 0 {
		return nil, nil
	}

	enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	switch {
	case strings.Contains(enc, "gzip"):
		decoded, err := gunzipBounded(raw, maxOTLPBodyBytes)
		if err != nil {
			return nil, fmt.Errorf("invalid gzip prometheus body: %w", err)
		}
		return decodePromWriteRequestProtobuf(decoded)
	case strings.Contains(enc, "snappy"):
		decoded, err := snappyDecodeBounded(raw, maxOTLPBodyBytes)
		if err != nil {
			return nil, fmt.Errorf("invalid snappy prometheus body: %w", err)
		}
		return decodePromWriteRequestProtobuf(decoded)
	case enc == "identity" || enc == "none":
		return decodePromWriteRequestProtobuf(raw)
	default:
		// No Content-Encoding header: accept uncompressed protobuf directly,
		// falling back to Snappy block decoding for senders that omit the header.
		metrics, pbErr := decodePromWriteRequestProtobuf(raw)
		if pbErr == nil && len(metrics) > 0 {
			return metrics, nil
		}
		if decoded, snErr := snappyDecodeBounded(raw, maxOTLPBodyBytes); snErr == nil {
			if snMetrics, snPBErr := decodePromWriteRequestProtobuf(decoded); snPBErr == nil && (len(snMetrics) > 0 || pbErr != nil) {
				return snMetrics, nil
			}
		}
		return metrics, pbErr
	}
}

func gunzipBounded(raw []byte, limit int) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	out, err := io.ReadAll(io.LimitReader(gz, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(out) > limit {
		return nil, fmt.Errorf("decompressed body exceeds %d bytes", limit)
	}
	return out, nil
}

func snappyDecodeBounded(raw []byte, limit int) ([]byte, error) {
	decLen, err := snappy.DecodedLen(raw)
	if err != nil {
		return nil, err
	}
	if decLen < 0 || decLen > limit {
		return nil, fmt.Errorf("decompressed snappy body (%d bytes) exceeds limit %d", decLen, limit)
	}
	return snappy.Decode(nil, raw)
}

// decodePromWriteRequestProtobuf decodes prompb.WriteRequest:
//
//	message WriteRequest {
//	  repeated TimeSeries timeseries = 1;
//	  repeated MetricMetadata metadata = 3; // skipped gracefully
//	}
func decodePromWriteRequestProtobuf(body []byte) ([]MetricRecord, error) {
	r := pbReader{b: body}
	now := time.Now().UnixNano()
	var out []MetricRecord
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid prometheus remote write protobuf: %w", err)
		}
		if num == 1 && wt == wireBytes {
			tsBytes, err := r.readBytes()
			if err != nil {
				return nil, fmt.Errorf("invalid prometheus timeseries: %w", err)
			}
			recs, err := decodePromTimeSeries(tsBytes, now)
			if err != nil {
				return nil, err
			}
			out = append(out, recs...)
		} else {
			if err := r.skip(wt); err != nil {
				return nil, fmt.Errorf("invalid prometheus field %d: %w", num, err)
			}
		}
	}
	return out, nil
}

type promSample struct {
	value       float64
	timestampMs int64
}

// decodePromTimeSeries decodes prompb.TimeSeries:
//
//	message TimeSeries {
//	  repeated Label labels = 1;
//	  repeated Sample samples = 2;
//	  // field 3 (exemplars), field 4 (histograms) skipped gracefully
//	}
func decodePromTimeSeries(data []byte, nowNs int64) ([]MetricRecord, error) {
	r := pbReader{b: data}
	var metricName string
	labels := make(map[string]string)
	var samples []promSample

	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return nil, fmt.Errorf("invalid prometheus timeseries tag: %w", err)
		}
		switch {
		case num == 1 && wt == wireBytes: // labels
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			k, v, err := decodePromLabel(b)
			if err != nil {
				return nil, err
			}
			if k == "__name__" {
				metricName = v
			} else if k != "" {
				labels[k] = v
			}
		case num == 2 && wt == wireBytes: // samples
			b, err := r.readBytes()
			if err != nil {
				return nil, err
			}
			s, err := decodePromSample(b)
			if err != nil {
				return nil, err
			}
			samples = append(samples, s)
		default:
			if err := r.skip(wt); err != nil {
				return nil, err
			}
		}
	}

	if metricName == "" || len(samples) == 0 {
		return nil, nil
	}

	svc, svcKey := resolveServiceLabel(labels, "prometheus", "service_name", "service.name", "service", "job")
	resAttrs := map[string]any{"service.name": svc}
	var attrs map[string]any
	if len(labels) > 0 {
		attrs = make(map[string]any, len(labels))
		for k, v := range labels {
			if k == svcKey {
				continue
			}
			attrs[k] = v
		}
		if len(attrs) == 0 {
			attrs = nil
		}
	}

	metricType := "gauge"
	if strings.HasSuffix(metricName, "_total") || strings.HasSuffix(metricName, "_count") {
		metricType = "sum"
	}

	out := make([]MetricRecord, 0, len(samples))
	for _, s := range samples {
		// Skip Prometheus staleness NaNs and Infs so JSON WAL / Inspector stay valid.
		if math.IsNaN(s.value) || math.IsInf(s.value, 0) {
			continue
		}
		tsNs := nowNs
		if s.timestampMs > 0 {
			tsNs = s.timestampMs * int64(time.Millisecond)
		}
		out = append(out, MetricRecord{
			Name:               metricName,
			Type:               metricType,
			Service:            svc,
			ScopeName:          "prometheus.remote_write",
			TimeUnixNano:       tsNs,
			Value:              s.value,
			Attributes:         cloneMap(attrs),
			ResourceAttributes: cloneMap(resAttrs),
		})
	}
	return out, nil
}

func decodePromLabel(data []byte) (string, string, error) {
	r := pbReader{b: data}
	var name, value string
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return "", "", err
		}
		switch {
		case num == 1 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return "", "", err
			}
			name = string(b)
		case num == 2 && wt == wireBytes:
			b, err := r.readBytes()
			if err != nil {
				return "", "", err
			}
			value = string(b)
		default:
			if err := r.skip(wt); err != nil {
				return "", "", err
			}
		}
	}
	return name, value, nil
}

func decodePromSample(data []byte) (promSample, error) {
	r := pbReader{b: data}
	var s promSample
	for !r.eof() {
		num, wt, err := r.readTag()
		if err != nil {
			return s, err
		}
		switch {
		case num == 1 && wt == wireFixed64: // double value
			v, err := r.readFixed64()
			if err != nil {
				return s, err
			}
			s.value = math.Float64frombits(v)
		case num == 2 && wt == wireVarint: // int64 timestamp (ms)
			v, err := r.readVarint()
			if err != nil {
				return s, err
			}
			s.timestampMs = int64(v)
		default:
			if err := r.skip(wt); err != nil {
				return s, err
			}
		}
	}
	return s, nil
}

func resolveServiceLabel(labels map[string]string, fallback string, keys ...string) (string, string) {
	for _, k := range keys {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return v, k
		}
	}
	return fallback, ""
}
