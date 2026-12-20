package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/leo/midbox/internal/home"
)

var homeCommands = []cliCommandDesc{
	{Name: "plan", Usage: "midbox home plan --config FILE [--json]", Summary: "Validate settings offline. Credentials, storage and external controls still need verification."},
	{Name: "serve", Usage: "midbox home serve --config FILE", Summary: "Start a foreground gauge receiver on separate loopback listeners, independent of development instances."},
	{Name: "status", Usage: "midbox home status --observer FILE [--json]", Summary: "Read aggregates and checkpoint status. Check storage and each series' last acceptance time separately."},
}

func homeStatusTool() scenarioTool {
	return scenarioTool{
		Name:        "midbox_home_status",
		Description: "Read the configured receiver's checkpoint status, counters and latest minute bucket per gauge. Check storageHealthy and each lastAcceptedAt (Unix seconds, zero if absent).",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false},
		Annotations: map[string]bool{"readOnlyHint": true, "destructiveHint": false, "openWorldHint": false},
	}
}

func describeHome(w io.Writer, asJSON bool) error {
	if asJSON {
		return writePrettyJSON(w, map[string]any{
			"commands": homeCommands, "configVersion": 1,
			"mcp":        map[string]any{"usage": "midbox mcp --home-observer FILE", "tool": homeStatusTool(), "enabledByDefault": false},
			"timestamps": "Unix seconds, zero if absent",
			"exitCodes":  map[string]string{"0": "Command completed. A successful read does not certify freshness or storage health.", "1": "Runtime failure", "2": "Invalid arguments or configuration"},
		})
	}
	for _, c := range homeCommands {
		if _, err := fmt.Fprintf(w, "%s\n  %s\n", c.Usage, c.Summary); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(w, "midbox mcp --home-observer FILE\n  Enable only read access to the configured receiver via midbox_home_status.")
	return err
}

func cmdHome(args []string, streams ioStreams) error {
	if len(args) == 0 {
		return usageError("usage: midbox home <plan|serve|status> (see midbox home --help)")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h" || args[0] == "help") {
		return describeHome(streams.out, false)
	}
	action := args[0]
	var usage string
	for _, c := range homeCommands {
		if action == c.Name {
			usage = c.Usage
		}
	}
	if usage == "" {
		return usageError("usage: midbox home <plan|serve|status> (see midbox home --help)")
	}
	fs := flag.NewFlagSet("home "+action, flag.ContinueOnError)
	var paths stringSliceFlag
	if action == "status" {
		fs.Var(&paths, "observer", "Read-only observer file")
	} else {
		fs.Var(&paths, "config", "Receiver configuration file")
	}
	var asJSON bool
	if action != "serve" {
		fs.BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	}
	pos, err := parseInterspersedFlags(fs, args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return describeHome(streams.out, false)
	}
	if err != nil || len(pos) != 0 || len(paths) != 1 || strings.TrimSpace(paths[0]) == "" {
		return usageError("usage: %s", usage)
	}

	if action == "status" {
		cfg, err := home.LoadObserver(paths[0])
		if err != nil {
			return usageError("invalid home observer: %v", err)
		}
		st, err := readHomeStatus(cfg)
		if err != nil {
			return runtimeError("home status: %v", err)
		}
		if asJSON {
			return writePrettyJSON(streams.out, st)
		}
		return printHomeStatus(streams.out, st)
	}
	cfg, err := home.LoadConfig(paths[0])
	if err != nil {
		return usageError("invalid home config: %v", err)
	}
	if action == "serve" {
		// This standalone receiver never joins the developer instance registry.
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := home.Serve(ctx, cfg); err != nil {
			return runtimeError("home serve: %v", err)
		}
		return nil
	}
	plan, err := home.PlanFor(cfg)
	if err != nil {
		return usageError("invalid home config: %v", err)
	}
	if asJSON {
		return writePrettyJSON(streams.out, plan)
	}
	return printHomePlan(streams.out, plan)
}

func printHomePlan(w io.Writer, p home.Plan) error {
	var lines strings.Builder
	fmt.Fprintf(&lines, "Target %s (owner %s, source %s)\nIngest %s | Read %s\n", p.Target, p.Owner, p.Source, p.IngestAddr, p.ReadAddr)
	for _, m := range p.Metrics {
		fmt.Fprintf(&lines, "  Gauge %s [%s]\n", m.Name, m.Unit)
	}
	fmt.Fprintf(&lines, "Limits: %d bytes and %d points per request, %d requests/s, %d in flight\n", p.MaxBodyBytes, p.MaxBatchPoints, p.RequestsPerSecond, p.MaxInflight)
	fmt.Fprintf(&lines, "Retention: %d min, %d buckets, checkpoint every %ds (max %d bytes)\n", p.RetentionMinutes, p.MaxBuckets, p.CheckpointSeconds, p.MaxStateBytes)
	fmt.Fprintf(&lines, "Data loss: %s\nRecovery: %s\nOffline plan only. Verify separately:\n", p.DataLoss, p.Recovery)
	for _, check := range p.ExternalChecks {
		fmt.Fprintf(&lines, "  - %s\n", check)
	}
	_, err := io.WriteString(w, lines.String())
	return err
}

func readHomeStatus(cfg home.ObserverConfig) (home.Status, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return home.Observe(ctx, cfg)
}

// Keep potentially long history out of the model context. The CLI retains it.
func latestHomeStatus(st home.Status) home.Status {
	st.Series = append([]home.Series{}, st.Series...)
	for i, s := range st.Series {
		if n := len(s.Buckets); n > 1 {
			st.Series[i].Buckets = s.Buckets[n-1:]
		}
	}
	return st
}

func printHomeStatus(w io.Writer, st home.Status) error {
	stamp := func(ts int64) string {
		if ts == 0 {
			return "none"
		}
		return time.Unix(ts, 0).UTC().Format(time.RFC3339)
	}
	var lines strings.Builder
	fmt.Fprintf(&lines, "Target %s (owner %s, source %s) sampled %s\n", st.Target, st.Owner, st.Source, stamp(st.SampledAt))
	fmt.Fprintf(&lines, "Storage ready: %t | Checkpoint %s (%d bytes, %d failures) | Restored: %t\n", st.StorageHealthy, stamp(st.CheckpointAt), st.CheckpointBytes, st.CheckpointFailures, st.Restored)
	fmt.Fprintf(&lines, "Accepted: %d requests, %d points since %s | Expired: %d points\n", st.AcceptedRequests, st.AcceptedPoints, stamp(st.StartedAt), st.ExpiredPoints)
	fmt.Fprintf(&lines, "Rejected requests: %v\n", st.RejectedRequests)
	for _, s := range st.Series {
		fmt.Fprintf(&lines, "  %s [%s] last accepted %s", s.Name, s.Unit, stamp(s.LastAcceptedAt))
		if n := len(s.Buckets); n > 0 {
			fmt.Fprintf(&lines, ", last value %g", s.Buckets[n-1].Last)
		}
		lines.WriteByte('\n')
	}
	_, err := io.WriteString(w, lines.String())
	return err
}
