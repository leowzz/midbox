package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/snapshot"
)

func cmdBundle(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printBundleHelp(streams.out)
		return nil
	}
	if args[0] != "export" {
		return usageError("unknown bundle subcommand %q (expected: export)", args[0])
	}
	return cmdBundleExport(args[1:], streams)
}

func printBundleHelp(w interface{ Write([]byte) (int, error) }) {
	_, _ = fmt.Fprint(w, `Usage: midbox bundle export --out <forensic.tar.gz> [flags]

Export a forensic debug bundle containing control-plane overview, service states,
OTLP traces/logs, captured webhook requests, optional state diff, canary scan results,
and an optional portable world snapshot archive.

Flags:
  --out <path>                Output .tar.gz path (required)
  --baseline <world-snap>     Include structured diff from baseline snapshot to active state
  --canaries <c1,c2,...>      Include cross-store canary scan report
  --include-snapshot <name>   Embed an exported world snapshot archive
  --trace-limit <N>           Maximum OTLP traces/logs to include (default 100)
  --ns, --project <name>      Target namespace
  --addr, -i, --pid, --config, --timeout, --json
`)
}

func cmdBundleExport(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("bundle export", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	outFlag := fs.String("out", "", "Output .tar.gz forensic bundle path")
	baselineFlag := fs.String("baseline", "", "Optional world snapshot name to diff against active")
	canariesFlag := fs.String("canaries", "", "Optional comma-separated canary tokens to scan")
	includeSnapFlag := fs.String("include-snapshot", "", "Optional world snapshot name to embed")
	traceLimit := fs.Int("trace-limit", 100, "Maximum OTLP traces and logs entries")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printBundleHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}
	if strings.TrimSpace(*outFlag) == "" {
		return usageError("missing required --out <forensic.tar.gz> flag")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()
	ctx := context.Background()

	staging, err := os.MkdirTemp("", "midbox-bundle-*")
	if err != nil {
		return runtimeError("create bundle staging dir: %v", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()

	var artifacts []string
	writeJSONFile := func(name string, val any) error {
		b, err := json.MarshalIndent(val, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(staging, name), b, 0o644); err != nil {
			return err
		}
		artifacts = append(artifacts, name)
		return nil
	}

	if ov, err := api.Overview(ctx); err == nil {
		_ = writeJSONFile("overview.json", ov)
		if ns == "" {
			ns = ov.ActiveProject
		}
	}
	if svcs, err := api.ListServices(ctx, ns); err == nil {
		_ = writeJSONFile("services.json", svcs)
	}

	// Best-effort telemetry and webhook snapshots.
	if raw, err := api.Inspect(ctx, ns, "otlp", "summary", nil); err == nil {
		_ = os.WriteFile(filepath.Join(staging, "otlp_summary.json"), raw, 0o644)
		artifacts = append(artifacts, "otlp_summary.json")
	}
	if raw, err := api.Inspect(ctx, ns, "otlp", "traces", map[string]any{"limit": *traceLimit}); err == nil {
		_ = os.WriteFile(filepath.Join(staging, "otlp_traces.json"), raw, 0o644)
		artifacts = append(artifacts, "otlp_traces.json")
	}
	if raw, err := api.Inspect(ctx, ns, "otlp", "logs", map[string]any{"limit": *traceLimit}); err == nil {
		_ = os.WriteFile(filepath.Join(staging, "otlp_logs.json"), raw, 0o644)
		artifacts = append(artifacts, "otlp_logs.json")
	}
	if raw, err := api.Inspect(ctx, ns, "webhook", "requests", map[string]any{"limit": *traceLimit}); err == nil {
		_ = os.WriteFile(filepath.Join(staging, "webhook_requests.json"), raw, 0o644)
		artifacts = append(artifacts, "webhook_requests.json")
	}

	if base := strings.TrimSpace(*baselineFlag); base != "" {
		diff, err := api.DiffWorldState(ctx, ns, base, "active")
		if err != nil {
			return runtimeError("bundle diff failed: %v", err)
		}
		_ = writeJSONFile("diff.json", diff)
	}
	if cList := splitCSV(*canariesFlag); len(cList) > 0 {
		scan, err := api.ScanWorldCanaries(ctx, ns, cList, 200)
		if err != nil {
			return runtimeError("bundle canary scan failed: %v", err)
		}
		_ = writeJSONFile("canaries.json", scan)
	}
	if snapName := strings.TrimSpace(*includeSnapFlag); snapName != "" {
		snapOut := filepath.Join(staging, "world_snapshot.tar.gz")
		if _, err := api.ExportWorldSnapshot(ctx, ns, snapName, snapOut); err != nil {
			return runtimeError("bundle export snapshot failed: %v", err)
		}
		artifacts = append(artifacts, "world_snapshot.tar.gz")
	}

	manifest := map[string]any{
		"midbox_version": version,
		"namespace":      ns,
		"exported_at":    time.Now().UTC().Format(time.RFC3339),
		"artifacts":      artifacts,
	}
	manifestBytes, _ := json.MarshalIndent(manifest, "", "  ")
	absOut, err := filepath.Abs(*outFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	sha, sz, err := snapshot.PackDirToTarGZ(ctx, staging, absOut, map[string][]byte{
		"bundle_manifest.json": manifestBytes,
	})
	if err != nil {
		return runtimeError("pack forensic bundle: %v", err)
	}

	result := map[string]any{
		"bundle_path": absOut,
		"namespace":   ns,
		"artifacts":   append(artifacts, "bundle_manifest.json"),
		"size_bytes":  sz,
		"sha256":      sha,
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, result)
	}
	_, _ = fmt.Fprintf(streams.out, "exported forensic bundle -> %s (%d artifacts, size=%s, sha256=%s)\n",
		absOut, len(artifacts)+1, formatHumanBytes(sz), sha)
	return nil
}
