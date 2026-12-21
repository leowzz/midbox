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

// --- Snapshot Management (CoW / Fast Rollback) ---

func cmdSnapshot(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printSnapshotHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdSnapshotList(rest, streams)
	case "create":
		return cmdSnapshotCreate(rest, streams)
	case "apply", "rollback", "restore":
		return cmdSnapshotApply(rest, streams)
	case "delete", "rm":
		return cmdSnapshotDelete(rest, streams)
	case "export":
		return cmdSnapshotExport(rest, streams)
	case "import":
		return cmdSnapshotImport(rest, streams)
	default:
		return usageError("unknown snapshot subcommand %q (expected: list, create, apply, delete, export, import)", sub)
	}
}

func cmdSnapshotExport(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot export", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	outFlag := fs.String("out", "", "Output .tar.gz archive path")
	_ = fs.Bool("world", true, "Export a world snapshot archive")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	_, name, err := resolveSnapshotTarget(pos, "usage: midbox snapshot export [world] <name> --out <archive.tar.gz> [flags]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*outFlag) == "" {
		return usageError("missing required --out <archive.tar.gz> flag")
	}
	return runWorldSnapshotExport(cf, name, *outFlag, streams)
}

func cmdSnapshotImport(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot import", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	fromFlag := fs.String("from", "", "Source .tar.gz archive path")
	nameFlag := fs.String("name", "", "Optional target snapshot name (defaults to archive snapshot name)")
	overwrite := fs.Bool("overwrite", false, "Overwrite an existing snapshot with the same name")
	_ = fs.Bool("world", true, "Import a world snapshot archive")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 || (len(pos) == 1 && !strings.EqualFold(pos[0], "world")) {
		return usageError("usage: midbox snapshot import [world] --from <archive.tar.gz> [--name <name>] [--overwrite] [flags]")
	}
	if strings.TrimSpace(*fromFlag) == "" {
		return usageError("missing required --from <archive.tar.gz> flag")
	}
	return runWorldSnapshotImport(cf, *fromFlag, *nameFlag, *overwrite, streams)
}

func printSnapshotHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox snapshot <list|create|apply|delete> [service|world] [name] [flags]

Manage instant CoW data snapshots and fast rollback for snapshot-capable middlewares (default service: postgres)
or coordinated namespace-wide world snapshots (target 'world' or pass --world).

Subcommands:
  list [service|world] [--world]                  List snapshots and show active baseline
  create [service|world] <name> [--world] [--desc "..."] [--overwrite]
                                                  Capture a named snapshot (or full world snapshot)
  apply [service|world] <name> [--world]          Roll back data to a snapshot (auto-backs up _last)
  delete [service|world] <name> [--world]         Delete a stored snapshot
  export [world] <name> --out <file.tar.gz>       Export a portable world snapshot archive
  import [world] --from <file.tar.gz> [--name ..] Import a portable world snapshot archive

Examples:
  midbox snapshot list postgres
  midbox snapshot create world memory-seeded --desc "PG + Redis + data_root"
  midbox snapshot apply --world memory-seeded
  midbox snapshot delete world memory-seeded

Common flags: --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
}

type snapshotMetaView struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Engine      string    `json:"engine,omitempty"`
	Version     string    `json:"version,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	SizeBytes   int64     `json:"size_bytes"`
	CloneMode   string    `json:"clone_mode"`
	System      bool      `json:"system,omitempty"`
	Active      bool      `json:"active,omitempty"`
}

func resolveSnapshotTarget(pos []string, usage string) (svc, name string, err error) {
	switch len(pos) {
	case 1:
		return "postgres", strings.TrimSpace(pos[0]), nil
	case 2:
		return strings.TrimSpace(pos[0]), strings.TrimSpace(pos[1]), nil
	default:
		return "", "", usageError("%s", usage)
	}
}

func cmdSnapshotList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	worldFlag := fs.Bool("world", false, "List namespace-wide world snapshots")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 {
		return usageError("usage: midbox snapshot list [service|world] [flags]")
	}
	svc := "postgres"
	if len(pos) == 1 && strings.TrimSpace(pos[0]) != "" {
		svc = strings.TrimSpace(pos[0])
	}
	if *worldFlag || strings.EqualFold(svc, "world") {
		return runWorldSnapshotList(cf, streams)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), svc, "snapshots.list", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		ActiveSnapshot string             `json:"active_snapshot"`
		Snapshots      []snapshotMetaView `json:"snapshots"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode snapshot list: %v", err)
	}
	if len(resp.Snapshots) == 0 {
		_, _ = fmt.Fprintf(streams.out, "(no snapshots for %s)\n", svc)
		return nil
	}

	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tACTIVE\tMODE\tSIZE\tCREATED\tDESCRIPTION")
	for _, s := range resp.Snapshots {
		active := "-"
		if s.Active || (resp.ActiveSnapshot != "" && s.Name == resp.ActiveSnapshot) {
			active = "*"
		}
		mode := s.CloneMode
		if mode == "" {
			mode = "-"
		}
		created := "-"
		if !s.CreatedAt.IsZero() {
			created = s.CreatedAt.UTC().Format(time.RFC3339)
		}
		desc := s.Description
		if desc == "" {
			desc = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			s.Name, active, mode, formatHumanBytes(s.SizeBytes), created, desc)
	}
	return tw.Flush()
}

func cmdSnapshotCreate(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot create", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	var desc string
	fs.StringVar(&desc, "desc", "", "Snapshot description")
	fs.StringVar(&desc, "description", "", "Alias for --desc")
	overwrite := fs.Bool("overwrite", false, "Overwrite an existing snapshot with the same name")
	worldFlag := fs.Bool("world", false, "Create a namespace-wide world snapshot")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	svc, name, err := resolveSnapshotTarget(pos, "usage: midbox snapshot create [service|world] <name> [--desc \"...\"] [--overwrite] [flags]")
	if err != nil {
		return err
	}
	if svc == "" || name == "" {
		return usageError("usage: midbox snapshot create [service|world] <name> [--desc \"...\"] [--overwrite] [flags]")
	}
	if *worldFlag || strings.EqualFold(svc, "world") {
		return runWorldSnapshotCreate(cf, name, desc, *overwrite, streams)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	params := map[string]any{
		"name":        name,
		"description": desc,
		"overwrite":   *overwrite,
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), svc, "snapshots.create", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Snapshot   snapshotMetaView `json:"snapshot"`
		DurationMs float64          `json:"duration_ms"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode snapshot create response: %v", err)
	}
	mode := resp.Snapshot.CloneMode
	if mode == "" {
		mode = "copy"
	}
	_, _ = fmt.Fprintf(streams.out, "created snapshot %s for %s (mode=%s, size=%s, %.2fms)\n",
		resp.Snapshot.Name, svc, mode, formatHumanBytes(resp.Snapshot.SizeBytes), resp.DurationMs)
	return nil
}

func cmdSnapshotApply(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot apply", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	worldFlag := fs.Bool("world", false, "Apply a namespace-wide world snapshot")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	svc, name, err := resolveSnapshotTarget(pos, "usage: midbox snapshot apply [service|world] <name> [flags]")
	if err != nil {
		return err
	}
	if svc == "" || name == "" {
		return usageError("usage: midbox snapshot apply [service|world] <name> [flags]")
	}
	if *worldFlag || strings.EqualFold(svc, "world") {
		return runWorldSnapshotApply(cf, name, streams)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), svc, "snapshots.apply", map[string]any{
		"name": name,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		ActiveSnapshot string  `json:"active_snapshot"`
		DurationMs     float64 `json:"duration_ms"`
		BackupName     string  `json:"backup_name"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode snapshot apply response: %v", err)
	}
	if resp.BackupName != "" {
		_, _ = fmt.Fprintf(streams.out, "applied snapshot %s to %s (backup=%s, %.2fms)\n",
			name, svc, resp.BackupName, resp.DurationMs)
		return nil
	}
	_, _ = fmt.Fprintf(streams.out, "applied snapshot %s to %s (%.2fms)\n", name, svc, resp.DurationMs)
	return nil
}

func cmdSnapshotDelete(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("snapshot delete", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	worldFlag := fs.Bool("world", false, "Delete a namespace-wide world snapshot")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printSnapshotHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	svc, name, err := resolveSnapshotTarget(pos, "usage: midbox snapshot delete [service|world] <name> [flags]")
	if err != nil {
		return err
	}
	if svc == "" || name == "" {
		return usageError("usage: midbox snapshot delete [service|world] <name> [flags]")
	}
	if *worldFlag || strings.EqualFold(svc, "world") {
		return runWorldSnapshotDelete(cf, name, streams)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), svc, "snapshots.delete", map[string]any{
		"name": name,
	})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	_, _ = fmt.Fprintf(streams.out, "deleted snapshot %s from %s\n", name, svc)
	return nil
}

func formatHumanBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case n >= gib:
		return fmt.Sprintf("%.2f GiB", float64(n)/float64(gib))
	case n >= mib:
		return fmt.Sprintf("%.1f MiB", float64(n)/float64(mib))
	case n >= kib:
		return fmt.Sprintf("%.1f KiB", float64(n)/float64(kib))
	default:
		return fmt.Sprintf("%d B", n)
	}
}
