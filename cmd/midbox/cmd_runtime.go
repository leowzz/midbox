package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	pgRuntime "github.com/leo/midbox/internal/runtime"
)

// --- Local Native Runtime Management (Offline / No Daemon Required) ---

func cmdRuntime(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printRuntimeHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdRuntimeList(rest, streams)
	case "status":
		return cmdRuntimeStatus(rest, streams)
	case "install":
		return cmdRuntimeInstall(rest, streams)
	case "import":
		return cmdRuntimeImport(rest, streams)
	case "remove", "rm":
		return cmdRuntimeRemove(rest, streams)
	case "compact":
		return cmdRuntimeCompact(rest, streams)
	case "ext", "extension", "extensions":
		return cmdRuntimeExt(rest, streams)
	default:
		return usageError("unknown runtime subcommand %q (expected: list, status, install, import, remove, compact, ext)", sub)
	}
}

func printRuntimeHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox runtime <list|status|install|import|remove|compact|ext> [engine] [flags]

Manage local managed native runtimes (e.g. PostgreSQL 18/17/16, MySQL 8.4/8.0/5.7, LiveKit 1) directly on disk.
Operates locally without requiring a running MidBox daemon (env: MIDBOX_RUNTIME_DIR, MIDBOX_RUNTIME_BASE_URL, MIDBOX_MYSQL_BASE_URL, MIDBOX_LIVEKIT_BASE_URL).

Subcommands:
  list [engine] [--cache-dir <dir>] [--json]
                                    List installed runtimes in the local cache
  status [engine] [--version <ver>] [--cache-dir <dir>] [--json]
                                    Check whether a runtime is available in cache or system PATH
  install [engine] [--version <ver>] [--cache-dir <dir>] [--json]
                                    Download and cache a managed native runtime (postgres | mysql | livekit)
  import [engine] --from <archive|dir> [--version <ver>] [--cache-dir <dir>] [--json]
                                    Import a local .tar.gz/.tar.xz/.zip/.jar archive or bin directory
  remove [engine] --version <ver> [--cache-dir <dir>] [--json]
                                    Remove a cached runtime version from disk
  compact [engine] [--cache-dir <dir>] [--json]
                                    Deduplicate shared libraries and strip unused architectures in cache
  ext <list|import|install|remove> [postgres] [flags]
                                    Manage runtime extensions via the local overlay directory

Examples:
  midbox runtime list
  midbox runtime status postgres --version 18 --json
  midbox runtime install mysql --version 8.4
  midbox runtime install livekit
  midbox runtime install postgres --version 18
  midbox runtime import postgres --version 17 --from ~/Downloads/postgresql-17.12.0-aarch64-apple-darwin.tar.gz
  midbox runtime remove mysql --version 5.7
  midbox runtime compact
`)
}

func resolveRuntimeEngineArg(pos []string, defaultEngine, usage string) (string, error) {
	if len(pos) > 1 {
		return "", usageError("%s", usage)
	}
	if len(pos) == 0 {
		return defaultEngine, nil
	}
	eng := strings.ToLower(strings.TrimSpace(pos[0]))
	if eng == "" {
		return defaultEngine, nil
	}
	return eng, nil
}

func cmdRuntimeList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime list", flag.ContinueOnError)
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory (default: MIDBOX_RUNTIME_DIR or ~/.midbox/runtimes)")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, "", "usage: midbox runtime list [engine] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	installed, err := mgr.ListInstalled(engine)
	if err != nil {
		return runtimeError("%v", err)
	}
	if installed == nil {
		installed = []pgRuntime.Resolved{}
	}

	if *jsonOut {
		supported := make(map[string][]string)
		if engine != "" {
			supported[engine] = pgRuntime.SupportedVersions(engine)
		} else {
			for _, eng := range pgRuntime.SupportedEngines() {
				supported[eng] = pgRuntime.SupportedVersions(eng)
			}
		}
		return writePrettyJSON(streams.out, map[string]any{
			"cache_dir": mgr.CacheDir(),
			"supported": supported,
			"installed": installed,
		})
	}

	_, _ = fmt.Fprintf(streams.out, "cache_dir: %s\n", mgr.CacheDir())
	if len(installed) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no cached runtimes installed; run 'midbox runtime install postgres --version 18')")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ENGINE\tVERSION\tSOURCE\tBIN_DIR\tINSTALLED_AT")
	for _, r := range installed {
		ts := "-"
		if !r.InstalledAt.IsZero() {
			ts = r.InstalledAt.UTC().Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", r.Engine, r.Version, r.Source, r.BinDir, ts)
	}
	return tw.Flush()
}

func cmdRuntimeStatus(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime status", flag.ContinueOnError)
	versionFlag := fs.String("version", "", "Target major version (e.g. 18, 17, 16)")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime status [postgres] [--version 18] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	resolved, err := mgr.Status(engine, *versionFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	installed, err := mgr.ListInstalled(engine)
	if err != nil {
		return runtimeError("%v", err)
	}
	if installed == nil {
		installed = []pgRuntime.Resolved{}
	}
	supported := pgRuntime.SupportedVersions(engine)
	reqVer := strings.TrimSpace(*versionFlag)
	if reqVer == "" && len(supported) > 0 {
		reqVer = supported[0]
	}

	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"engine":             engine,
			"version":            reqVer,
			"resolved":           resolved,
			"installed":          installed,
			"supported_versions": supported,
			"cache_dir":          mgr.CacheDir(),
		})
	}

	_, _ = fmt.Fprintf(streams.out, "engine:    %s\n", engine)
	_, _ = fmt.Fprintf(streams.out, "version:   %s (supported: %s)\n", reqVer, strings.Join(supported, ", "))
	_, _ = fmt.Fprintf(streams.out, "cache_dir: %s\n", mgr.CacheDir())
	if resolved != nil {
		_, _ = fmt.Fprintf(streams.out, "status:    ready (source=%s, version=%s, bin_dir=%s)\n", resolved.Source, resolved.Version, resolved.BinDir)
	} else {
		_, _ = fmt.Fprintln(streams.out, "status:    not installed")
	}
	_, _ = fmt.Fprintf(streams.out, "cached:    %d version(s)\n", len(installed))
	return nil
}

func cmdRuntimeInstall(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime install", flag.ContinueOnError)
	versionFlag := fs.String("version", "", "Major version to install (default: latest supported for engine)")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime install [postgres|livekit] [--version <ver>] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	targetVer := strings.TrimSpace(*versionFlag)
	if targetVer == "" {
		if vers := pgRuntime.SupportedVersions(engine); len(vers) > 0 {
			targetVer = vers[0]
		}
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	var progressFn func(downloaded, total int64)
	if !*jsonOut {
		lastReport := time.Time{}
		progressFn = func(downloaded, total int64) {
			now := time.Now()
			if !lastReport.IsZero() && now.Sub(lastReport) < 500*time.Millisecond && (total <= 0 || downloaded < total) {
				return
			}
			lastReport = now
			if total > 0 {
				pct := float64(downloaded) * 100 / float64(total)
				_, _ = fmt.Fprintf(streams.err, "downloading %s %s: %s / %s (%.0f%%)\n",
					engine, targetVer, formatHumanBytes(downloaded), formatHumanBytes(total), pct)
			} else {
				_, _ = fmt.Fprintf(streams.err, "downloading %s %s: %s\n",
					engine, targetVer, formatHumanBytes(downloaded))
			}
		}
	}

	resolved, err := mgr.Install(context.Background(), engine, targetVer, progressFn)
	if err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, resolved)
	}
	_, _ = fmt.Fprintf(streams.out, "installed %s %s (source=%s, bin_dir=%s)\n",
		resolved.Engine, resolved.Version, resolved.Source, resolved.BinDir)
	return nil
}

func cmdRuntimeImport(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime import", flag.ContinueOnError)
	versionFlag := fs.String("version", "", "Major version label for imported runtime (default: latest supported for engine)")
	fromFlag := fs.String("from", "", "Path to local archive (.jar/.zip/.tar.xz/.txz/.tar.gz/.tgz) or extracted directory")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime import [postgres|livekit] --from <archive> [--version <ver>] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	archivePath := strings.TrimSpace(*fromFlag)
	if archivePath == "" {
		return usageError("missing required --from <archive|dir> flag")
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	resolved, err := mgr.ImportArchive(context.Background(), engine, *versionFlag, archivePath)
	if err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, resolved)
	}
	_, _ = fmt.Fprintf(streams.out, "imported %s %s into %s\n", resolved.Engine, resolved.Version, resolved.BinDir)
	return nil
}

func cmdRuntimeRemove(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime remove", flag.ContinueOnError)
	versionFlag := fs.String("version", "", "Major version to remove (e.g. 18, 17, 16)")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime remove [postgres] --version <ver> [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	ver := strings.TrimSpace(*versionFlag)
	if ver == "" {
		return usageError("missing required --version <ver> flag (e.g. --version 18)")
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	if err := mgr.Remove(engine, ver); err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"status":    "removed",
			"engine":    engine,
			"version":   ver,
			"cache_dir": mgr.CacheDir(),
		})
	}
	_, _ = fmt.Fprintf(streams.out, "removed %s %s from %s\n", engine, ver, mgr.CacheDir())
	return nil
}

func cmdRuntimeCompact(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime compact", flag.ContinueOnError)
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, "", "usage: midbox runtime compact [engine] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	stats, err := mgr.Compact(engine)
	if err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"cache_dir":          mgr.CacheDir(),
			"directories":        stats.Directories,
			"files_deduplicated": stats.FilesDeduplicated,
			"files_thinned":      stats.FilesThinned,
			"bytes_saved":        stats.BytesSaved,
		})
	}
	if stats.Directories == 0 {
		_, _ = fmt.Fprintf(streams.out, "no cached runtimes found in %s\n", mgr.CacheDir())
		return nil
	}
	_, _ = fmt.Fprintf(streams.out, "compacted %d runtime(s) in %s: deduplicated %d file(s), thinned %d fat binary(ies), saved %.1f MB\n",
		stats.Directories, mgr.CacheDir(), stats.FilesDeduplicated, stats.FilesThinned, float64(stats.BytesSaved)/(1024*1024))
	return nil
}
