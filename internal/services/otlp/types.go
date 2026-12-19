package otlp

import (
	"fmt"
	"strings"

	"github.com/leo/midbox/internal/core"
)

// SpanEvent represents a timestamped annotation inside a span.
type SpanEvent struct {
	TimeUnixNano int64          `json:"time_unix_nano"`
	Name         string         `json:"name"`
	Attributes   map[string]any `json:"attributes,omitempty"`
}

// SpanRecord is the normalized persisted representation of an OTLP span.
type SpanRecord struct {
	TraceID            string         `json:"trace_id"`
	SpanID             string         `json:"span_id"`
	ParentSpanID       string         `json:"parent_span_id,omitempty"`
	Name               string         `json:"name"`
	Kind               string         `json:"kind,omitempty"`
	Service            string         `json:"service"`
	ScopeName          string         `json:"scope_name,omitempty"`
	StartTimeUnixNano  int64          `json:"start_time_unix_nano"`
	EndTimeUnixNano    int64          `json:"end_time_unix_nano"`
	DurationMs         float64        `json:"duration_ms"`
	StatusCode         string         `json:"status_code"` // UNSET | OK | ERROR
	StatusMessage      string         `json:"status_message,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
	ResourceAttributes map[string]any `json:"resource_attributes,omitempty"`
	Events             []SpanEvent    `json:"events,omitempty"`
}

// MetricRecord is the normalized persisted representation of an OTLP metric data point.
type MetricRecord struct {
	Name               string         `json:"name"`
	Description        string         `json:"description,omitempty"`
	Unit               string         `json:"unit,omitempty"`
	Type               string         `json:"type"` // gauge | sum | histogram
	Service            string         `json:"service"`
	ScopeName          string         `json:"scope_name,omitempty"`
	TimeUnixNano       int64          `json:"time_unix_nano"`
	Value              float64        `json:"value"`
	Count              uint64         `json:"count,omitempty"`
	Sum                float64        `json:"sum,omitempty"`
	BucketCounts       []uint64       `json:"bucket_counts,omitempty"`
	ExplicitBounds     []float64      `json:"explicit_bounds,omitempty"`
	Attributes         map[string]any `json:"attributes,omitempty"`
	ResourceAttributes map[string]any `json:"resource_attributes,omitempty"`
}

// LogRecord is the normalized persisted representation of an OTLP log entry.
type LogRecord struct {
	TimeUnixNano         int64          `json:"time_unix_nano"`
	ObservedTimeUnixNano int64          `json:"observed_time_unix_nano,omitempty"`
	SeverityNumber       int            `json:"severity_number"`
	SeverityText         string         `json:"severity_text"`
	Body                 string         `json:"body"`
	Service              string         `json:"service"`
	ScopeName            string         `json:"scope_name,omitempty"`
	TraceID              string         `json:"trace_id,omitempty"`
	SpanID               string         `json:"span_id,omitempty"`
	Attributes           map[string]any `json:"attributes,omitempty"`
	ResourceAttributes   map[string]any `json:"resource_attributes,omitempty"`
}

// SummaryResult is returned by the `summary` inspector action.
type SummaryResult struct {
	Spans             int      `json:"spans"`
	Traces            int      `json:"traces"`
	Metrics           int      `json:"metrics"`
	MetricSeries      int      `json:"metric_series"`
	Logs              int      `json:"logs"`
	ErrorSpans        int      `json:"error_spans"`
	Services          []string `json:"services"`
	SelfMonitor       bool     `json:"self_monitor"`
	ScrapeIntervalSec int      `json:"scrape_interval_sec"`
	RetentionHours    int      `json:"retention_hours"`
	Persist           bool     `json:"persist"`
	StorageBytes      int64    `json:"storage_bytes"`
	GRPCPort          int      `json:"grpc_port"`
	GRPCAddr          string   `json:"grpc_addr,omitempty"`
}

// TraceSummary represents a grouped trace row in the Traces list view.
type TraceSummary struct {
	TraceID           string   `json:"trace_id"`
	Service           string   `json:"service"`
	Services          []string `json:"services"`
	RootSpan          string   `json:"root_span"`
	StartTimeUnixNano int64    `json:"start_time_unix_nano"`
	EndTimeUnixNano   int64    `json:"end_time_unix_nano"`
	DurationMs        float64  `json:"duration_ms"`
	SpanCount         int      `json:"span_count"`
	ErrorCount        int      `json:"error_count"`
	HasError          bool     `json:"has_error"`
	Status            string   `json:"status"`
}

// TracesResult is returned by the `traces` inspector action.
type TracesResult struct {
	Total    int            `json:"total"`
	Services []string       `json:"services"`
	Traces   []TraceSummary `json:"traces"`
}

// WaterfallSpan augments SpanRecord with computed waterfall depth for UI rendering.
type WaterfallSpan struct {
	SpanRecord
	Depth int `json:"depth"`
}

// TraceDetail is returned by the `trace` inspector action.
type TraceDetail struct {
	TraceID           string          `json:"trace_id"`
	Service           string          `json:"service"`
	Services          []string        `json:"services"`
	RootSpan          string          `json:"root_span"`
	StartTimeUnixNano int64           `json:"start_time_unix_nano"`
	EndTimeUnixNano   int64           `json:"end_time_unix_nano"`
	DurationMs        float64         `json:"duration_ms"`
	SpanCount         int             `json:"span_count"`
	HasError          bool            `json:"has_error"`
	Spans             []WaterfallSpan `json:"spans"`
}

// MetricSeriesSummary describes an aggregated metric series in the catalog.
type MetricSeriesSummary struct {
	Name               string  `json:"name"`
	Service            string  `json:"service"`
	Type               string  `json:"type"`
	Unit               string  `json:"unit,omitempty"`
	Description        string  `json:"description,omitempty"`
	LatestValue        float64 `json:"latest_value"`
	LatestTimeUnixNano int64   `json:"latest_time_unix_nano"`
	MinValue           float64 `json:"min_value"`
	MaxValue           float64 `json:"max_value"`
	AvgValue           float64 `json:"avg_value"`
	PointCount         int     `json:"point_count"`
	SeriesCount        int     `json:"series_count,omitempty"`
	SelfMonitor        bool    `json:"self_monitor"`
}

// MetricsResult is returned by the `metrics` inspector action.
type MetricsResult struct {
	Total    int                   `json:"total"`
	Services []string              `json:"services"`
	Series   []MetricSeriesSummary `json:"series,omitempty"`
	Metric   *MetricSeriesSummary  `json:"metric,omitempty"`
	Points   []MetricRecord        `json:"points,omitempty"`
}

// LogsResult is returned by the `logs` inspector action.
type LogsResult struct {
	Total      int         `json:"total"`
	Services   []string    `json:"services"`
	Components []string    `json:"components"`
	Logs       []LogRecord `json:"logs"`
}

// SelfDashboardPoint is a compact timestamp/value sample for self-monitoring charts.
type SelfDashboardPoint struct {
	TimestampNs int64   `json:"timestamp_ns"`
	Value       float64 `json:"value"`
}

// SelfDashboardSeries summarizes a single time-series with stats and chronological points.
type SelfDashboardSeries struct {
	Name   string               `json:"name"`
	Unit   string               `json:"unit,omitempty"`
	Latest float64              `json:"latest"`
	Min    float64              `json:"min"`
	Max    float64              `json:"max"`
	Points []SelfDashboardPoint `json:"points"`
}

// SelfDashboardService aggregates latest values and time-series for one monitored middleware.
type SelfDashboardService struct {
	Service      string                          `json:"service"`
	Project      string                          `json:"project"`
	OpsPerSec    float64                         `json:"ops_per_sec"`
	OpsTotal     float64                         `json:"ops_total"`
	Connections  float64                         `json:"connections"`
	ErrorsTotal  float64                         `json:"errors_total"`
	StorageBytes float64                         `json:"storage_bytes"`
	Items        float64                         `json:"items"`
	MemoryBytes  float64                         `json:"memory_bytes,omitempty"`
	CPUPercent   float64                         `json:"cpu_percent,omitempty"`
	Processes    float64                         `json:"processes,omitempty"`
	LastSeenNs   int64                           `json:"last_seen_ns,omitempty"`
	Series       map[string][]SelfDashboardPoint `json:"series"`
}

// SelfDashboardTotals aggregates latest self-monitoring counters across monitored services.
type SelfDashboardTotals struct {
	RunningServices   int     `json:"running_services"`
	TotalOps          float64 `json:"total_ops"`
	TotalOpsPerSec    float64 `json:"total_ops_per_sec"`
	TotalConnections  float64 `json:"total_connections"`
	TotalErrors       float64 `json:"total_errors"`
	TotalStorageBytes float64 `json:"total_storage_bytes"`
	TotalItems        float64 `json:"total_items"`
	TotalMemoryBytes  float64 `json:"total_memory_bytes,omitempty"`
	TotalCPUPercent   float64 `json:"total_cpu_percent,omitempty"`
	TotalProcesses    float64 `json:"total_processes,omitempty"`
	MidboxTraces      int     `json:"midbox_traces"`
	MidboxLogs        int     `json:"midbox_logs"`
}

// SelfDashboardResult is returned by the `self_dashboard` inspector action.
type SelfDashboardResult struct {
	SelfMonitor       bool                           `json:"self_monitor"`
	ScrapeIntervalSec int                            `json:"scrape_interval_sec"`
	RetentionHours    int                            `json:"retention_hours"`
	Window            string                         `json:"window"`
	OtlpAddr          string                         `json:"otlp_addr"`
	GRPCAddr          string                         `json:"grpc_addr,omitempty"`
	Process           map[string]SelfDashboardSeries `json:"process"`
	Services          []SelfDashboardService         `json:"services"`
	RecentTraces      []TraceSummary                 `json:"recent_traces"`
	RecentLogs        []LogRecord                    `json:"recent_logs"`
	Totals            SelfDashboardTotals            `json:"totals"`
}

func serviceNameFromAttrs(attrs map[string]any) string {
	if attrs != nil {
		if v, ok := attrs["service.name"]; ok {
			if s := strings.TrimSpace(fmt.Sprint(v)); s != "" && s != "<nil>" {
				return s
			}
		}
	}
	return "unknown"
}

func normalizeStatusCode(code string) string {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "OK", "STATUS_CODE_OK", "1":
		return "OK"
	case "ERROR", "STATUS_CODE_ERROR", "2":
		return "ERROR"
	default:
		return "UNSET"
	}
}

func statusCodeFromInt(n int) string {
	switch n {
	case 1:
		return "OK"
	case 2:
		return "ERROR"
	default:
		return "UNSET"
	}
}

func spanKindFromInt(n int) string {
	switch n {
	case 1:
		return "INTERNAL"
	case 2:
		return "SERVER"
	case 3:
		return "CLIENT"
	case 4:
		return "PRODUCER"
	case 5:
		return "CONSUMER"
	default:
		return "UNSPECIFIED"
	}
}

func normalizeSpanKind(kind string) string {
	k := strings.ToUpper(strings.TrimSpace(kind))
	k = strings.TrimPrefix(k, "SPAN_KIND_")
	switch k {
	case "INTERNAL", "1":
		return "INTERNAL"
	case "SERVER", "2":
		return "SERVER"
	case "CLIENT", "3":
		return "CLIENT"
	case "PRODUCER", "4":
		return "PRODUCER"
	case "CONSUMER", "5":
		return "CONSUMER"
	default:
		return "UNSPECIFIED"
	}
}

func severityTextFromNumber(num int) string {
	switch {
	case num >= 21:
		return "FATAL"
	case num >= 17:
		return "ERROR"
	case num >= 13:
		return "WARN"
	case num >= 9:
		return "INFO"
	case num >= 5:
		return "DEBUG"
	case num >= 1:
		return "TRACE"
	default:
		return "INFO"
	}
}

func normalizeSeverity(num int, text string) (int, string) {
	t := strings.ToUpper(strings.TrimSpace(text))
	if t == "" {
		if num <= 0 {
			num = 9
		}
		return num, severityTextFromNumber(num)
	}
	switch {
	case strings.HasPrefix(t, "FATAL"):
		if num <= 0 {
			num = 21
		}
		return num, "FATAL"
	case strings.HasPrefix(t, "ERR"):
		if num <= 0 {
			num = 17
		}
		return num, "ERROR"
	case strings.HasPrefix(t, "WARN"):
		if num <= 0 {
			num = 13
		}
		return num, "WARN"
	case strings.HasPrefix(t, "INFO"):
		if num <= 0 {
			num = 9
		}
		return num, "INFO"
	case strings.HasPrefix(t, "DEBUG"):
		if num <= 0 {
			num = 5
		}
		return num, "DEBUG"
	case strings.HasPrefix(t, "TRACE"):
		if num <= 0 {
			num = 1
		}
		return num, "TRACE"
	default:
		if num <= 0 {
			num = 9
		}
		return num, t
	}
}

func spanFromInternal(s core.TelemetrySpan) SpanRecord {
	durMs := 0.0
	if s.EndTimeUnixNano >= s.StartTimeUnixNano && s.StartTimeUnixNano > 0 {
		durMs = float64(s.EndTimeUnixNano-s.StartTimeUnixNano) / 1e6
	}
	events := make([]SpanEvent, 0, len(s.Events))
	for _, ev := range s.Events {
		events = append(events, SpanEvent{
			TimeUnixNano: ev.TimeUnixNano,
			Name:         ev.Name,
			Attributes:   cloneMap(ev.Attributes),
		})
	}
	svc := s.Service
	if svc == "" {
		svc = serviceNameFromAttrs(s.ResourceAttributes)
	}
	return SpanRecord{
		TraceID:            strings.ToLower(s.TraceID),
		SpanID:             strings.ToLower(s.SpanID),
		ParentSpanID:       strings.ToLower(s.ParentSpanID),
		Name:               s.Name,
		Kind:               normalizeSpanKind(s.Kind),
		Service:            svc,
		StartTimeUnixNano:  s.StartTimeUnixNano,
		EndTimeUnixNano:    s.EndTimeUnixNano,
		DurationMs:         durMs,
		StatusCode:         normalizeStatusCode(s.StatusCode),
		StatusMessage:      s.StatusMessage,
		Attributes:         cloneMap(s.Attributes),
		ResourceAttributes: s.ResourceAttributes,
		Events:             events,
	}
}

func metricFromInternal(m core.TelemetryMetric) MetricRecord {
	svc := m.Service
	if svc == "" {
		svc = serviceNameFromAttrs(m.ResourceAttributes)
	}
	typ := strings.ToLower(strings.TrimSpace(m.Type))
	if typ == "" {
		typ = "gauge"
	}
	return MetricRecord{
		Name:               m.Name,
		Description:        m.Description,
		Unit:               m.Unit,
		Type:               typ,
		Service:            svc,
		TimeUnixNano:       m.TimeUnixNano,
		Value:              m.Value,
		Count:              m.Count,
		Sum:                m.Sum,
		BucketCounts:       append([]uint64(nil), m.BucketCounts...),
		ExplicitBounds:     append([]float64(nil), m.ExplicitBounds...),
		Attributes:         m.Attributes,
		ResourceAttributes: m.ResourceAttributes,
	}
}

func logFromInternal(l core.TelemetryLog) LogRecord {
	svc := l.Service
	if svc == "" {
		svc = serviceNameFromAttrs(l.ResourceAttributes)
	}
	sevNum, sevText := normalizeSeverity(l.SeverityNumber, l.SeverityText)
	return LogRecord{
		TimeUnixNano:         l.TimeUnixNano,
		ObservedTimeUnixNano: l.ObservedTimeUnixNano,
		SeverityNumber:       sevNum,
		SeverityText:         sevText,
		Body:                 l.Body,
		Service:              svc,
		TraceID:              strings.ToLower(l.TraceID),
		SpanID:               strings.ToLower(l.SpanID),
		Attributes:           cloneMap(l.Attributes),
		ResourceAttributes:   l.ResourceAttributes,
	}
}

func cloneMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
