package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"
)

// --- High-Frequency Shortcut: otlp ---

func cmdOTLP(args []string, streams ioStreams) error {
	if len(args) == 0 {
		return cmdOTLPSummary(nil, streams)
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printOTLPHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	if strings.HasPrefix(sub, "-") {
		return cmdOTLPSummary(args, streams)
	}
	switch sub {
	case "summary":
		return cmdOTLPSummary(rest, streams)
	case "traces":
		return cmdOTLPTraces(rest, streams)
	case "trace":
		return cmdOTLPTrace(rest, streams)
	case "metrics":
		return cmdOTLPMetrics(rest, streams)
	case "logs":
		return cmdOTLPLogs(rest, streams)
	case "clear":
		return cmdOTLPClear(rest, streams)
	default:
		return usageError("unknown otlp subcommand %q (expected: summary, traces, trace, metrics, logs, clear)", sub)
	}
}

func printOTLPHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox otlp [summary|traces|trace <id>|metrics|logs|clear] [flags]

Query OpenTelemetry traces, metrics, and logs stored in MidBox's embedded OTLP receiver.

Subcommands:
  summary                                                   Telemetry counts and service summary (default)
  traces [--service ...] [--status ok|error] [--q ...] [--window ...] [--limit N]
                                                            List grouped traces
  trace <trace_id>                                          Show ordered span waterfall for one trace
  metrics [--name ...] [--service ...] [--q ...] [--window ...] [--limit N]
                                                            List metric series or time-series points
  logs [--service ...] [--severity ...] [--trace-id ...] [--q ...] [--window ...] [--limit N]
                                                            Query structured log records
  clear [--signal all|traces|metrics|logs]                  Clear captured telemetry signals

Common flags: --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
}

func cmdOTLPSummary(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp summary", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "summary", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var sm struct {
		Spans        int      `json:"spans"`
		Traces       int      `json:"traces"`
		Metrics      int      `json:"metrics"`
		MetricSeries int      `json:"metric_series"`
		Logs         int      `json:"logs"`
		ErrorSpans   int      `json:"error_spans"`
		Services     []string `json:"services"`
		SelfMonitor  bool     `json:"self_monitor"`
	}
	if err := json.Unmarshal(raw, &sm); err != nil {
		return runtimeError("decode otlp summary: %v", err)
	}
	_, _ = fmt.Fprintf(streams.out, "traces=%d spans=%d (errors=%d) metrics=%d (series=%d) logs=%d self_monitor=%v\n",
		sm.Traces, sm.Spans, sm.ErrorSpans, sm.Metrics, sm.MetricSeries, sm.Logs, sm.SelfMonitor)
	if len(sm.Services) > 0 {
		_, _ = fmt.Fprintf(streams.out, "services: %s\n", strings.Join(sm.Services, ", "))
	}
	return nil
}

func cmdOTLPTraces(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp traces", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	serviceFlag := fs.String("service", "", "Filter by service name")
	statusFlag := fs.String("status", "", "Filter by status (ok | error)")
	qFlag := fs.String("q", "", "Free-text search across span names, attributes, and errors")
	windowFlag := fs.String("window", "", "Time window filter (e.g. 15m, 1h, 6h, 24h, 7d, all)")
	limitFlag := fs.Int("limit", 50, "Maximum traces to return")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "traces", map[string]any{
		"service": *serviceFlag,
		"status":  *statusFlag,
		"q":       *qFlag,
		"window":  *windowFlag,
		"limit":   *limitFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Traces []struct {
			TraceID    string  `json:"trace_id"`
			Service    string  `json:"service"`
			RootSpan   string  `json:"root_span"`
			DurationMs float64 `json:"duration_ms"`
			SpanCount  int     `json:"span_count"`
			Status     string  `json:"status"`
		} `json:"traces"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode otlp traces: %v", err)
	}
	if len(resp.Traces) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no traces)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "TRACE_ID\tSTATUS\tSERVICE\tSPANS\tDURATION_MS\tROOT_SPAN")
	for _, t := range resp.Traces {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%.2f\t%s\n", t.TraceID, t.Status, t.Service, t.SpanCount, t.DurationMs, t.RootSpan)
	}
	return tw.Flush()
}

func cmdOTLPTrace(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp trace", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox otlp trace <trace_id> [flags]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "trace", map[string]any{
		"trace_id": pos[0],
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var detail struct {
		TraceID    string  `json:"trace_id"`
		Service    string  `json:"service"`
		RootSpan   string  `json:"root_span"`
		DurationMs float64 `json:"duration_ms"`
		Spans      []struct {
			SpanID        string  `json:"span_id"`
			Service       string  `json:"service"`
			Name          string  `json:"name"`
			Kind          string  `json:"kind"`
			DurationMs    float64 `json:"duration_ms"`
			StatusCode    string  `json:"status_code"`
			StatusMessage string  `json:"status_message"`
			Depth         int     `json:"depth"`
		} `json:"spans"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil {
		return runtimeError("decode otlp trace: %v", err)
	}
	_, _ = fmt.Fprintf(streams.out, "trace=%s service=%s duration=%.2fms spans=%d\n",
		detail.TraceID, detail.Service, detail.DurationMs, len(detail.Spans))
	for _, sp := range detail.Spans {
		indent := strings.Repeat("  ", sp.Depth)
		msg := ""
		if sp.StatusMessage != "" {
			msg = " (" + sp.StatusMessage + ")"
		}
		_, _ = fmt.Fprintf(streams.out, "%s- [%s] %s %s %.2fms%s\n", indent, sp.StatusCode, sp.Service, sp.Name, sp.DurationMs, msg)
	}
	return nil
}

func cmdOTLPMetrics(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp metrics", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	nameFlag := fs.String("name", "", "Metric name to fetch time-series points (empty lists metric catalog)")
	serviceFlag := fs.String("service", "", "Filter by service name")
	qFlag := fs.String("q", "", "Search metric names")
	windowFlag := fs.String("window", "", "Time window filter (e.g. 15m, 1h, 6h, 24h, 7d, all)")
	limitFlag := fs.Int("limit", 100, "Maximum points/series to return")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "metrics", map[string]any{
		"name":    *nameFlag,
		"service": *serviceFlag,
		"q":       *qFlag,
		"window":  *windowFlag,
		"limit":   *limitFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Series []struct {
			Name        string  `json:"name"`
			Service     string  `json:"service"`
			Type        string  `json:"type"`
			Unit        string  `json:"unit"`
			LatestValue float64 `json:"latest_value"`
			PointCount  int     `json:"point_count"`
		} `json:"series"`
		Points []struct {
			Name         string  `json:"name"`
			Service      string  `json:"service"`
			TimeUnixNano int64   `json:"time_unix_nano"`
			Value        float64 `json:"value"`
		} `json:"points"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode otlp metrics: %v", err)
	}
	if len(resp.Points) > 0 {
		tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "TIME\tSERVICE\tNAME\tVALUE")
		for _, pt := range resp.Points {
			ts := time.Unix(0, pt.TimeUnixNano).UTC().Format(time.RFC3339)
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%g\n", ts, pt.Service, pt.Name, pt.Value)
		}
		return tw.Flush()
	}
	if len(resp.Series) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no metrics)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tSERVICE\tTYPE\tLATEST\tPOINTS\tUNIT")
	for _, s := range resp.Series {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%g\t%d\t%s\n", s.Name, s.Service, s.Type, s.LatestValue, s.PointCount, s.Unit)
	}
	return tw.Flush()
}

func cmdOTLPLogs(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp logs", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	serviceFlag := fs.String("service", "", "Filter by service name")
	severityFlag := fs.String("severity", "", "Filter by severity (INFO, WARN, ERROR, ...)")
	traceIDFlag := fs.String("trace-id", "", "Filter by trace_id")
	qFlag := fs.String("q", "", "Search log body and attributes")
	windowFlag := fs.String("window", "", "Time window filter (e.g. 15m, 1h, 6h, 24h, 7d, all)")
	limitFlag := fs.Int("limit", 100, "Maximum log records to return")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "logs", map[string]any{
		"service":  *serviceFlag,
		"severity": *severityFlag,
		"trace_id": *traceIDFlag,
		"q":        *qFlag,
		"window":   *windowFlag,
		"limit":    *limitFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Logs []struct {
			TimeUnixNano int64  `json:"time_unix_nano"`
			SeverityText string `json:"severity_text"`
			Service      string `json:"service"`
			TraceID      string `json:"trace_id"`
			Body         string `json:"body"`
		} `json:"logs"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode otlp logs: %v", err)
	}
	if len(resp.Logs) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no logs)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "TIME\tSEVERITY\tSERVICE\tTRACE_ID\tBODY")
	for _, l := range resp.Logs {
		ts := time.Unix(0, l.TimeUnixNano).UTC().Format("15:04:05")
		tid := l.TraceID
		if len(tid) > 12 {
			tid = tid[:12]
		}
		if tid == "" {
			tid = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", ts, l.SeverityText, l.Service, tid, l.Body)
	}
	return tw.Flush()
}

func cmdOTLPClear(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("otlp clear", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	signalFlag := fs.String("signal", "all", "Telemetry signal to clear: all | traces | metrics | logs")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printOTLPHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "otlp", "clear", map[string]any{
		"signal": *signalFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	_, _ = fmt.Fprintf(streams.out, "cleared otlp signal=%s\n", *signalFlag)
	return nil
}
