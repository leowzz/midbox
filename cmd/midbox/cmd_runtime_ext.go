package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	pgRuntime "github.com/leo/midbox/internal/runtime"
)

func cmdRuntimeExt(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printRuntimeExtHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdRuntimeExtList(rest, streams)
	case "import":
		return cmdRuntimeExtImport(rest, streams)
	case "install":
		return cmdRuntimeExtInstall(rest, streams)
	case "remove", "rm":
		return cmdRuntimeExtRemove(rest, streams)
	default:
		return usageError("unknown runtime ext subcommand %q (expected: list, import, install, remove)", sub)
	}
}

func printRuntimeExtHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox runtime ext <list|import|install|remove> [postgres] [flags]

Manage PostgreSQL runtime extensions (e.g. pgvector / vector, pg_trgm) via the local overlay directory.
Operates locally without requiring a running MidBox daemon (env: MIDBOX_RUNTIME_DIR, MIDBOX_RUNTIME_EXT_BASE_URL).

Subcommands:
  list [postgres] [--version 18] [--bin-dir <dir>] [--cache-dir <dir>] [--json]
                                    List built-in and overlay extensions
  import [postgres] --from <archive|dir> [--name <ext>] [--version 18] [--cache-dir <dir>] [--json]
                                    Import an extension archive (.tar.gz/.tar.xz/.zip) or directory into overlay
  install [postgres] --name <ext> [--url <url>] [--version 18] [--cache-dir <dir>] [--json]
                                    Download and install an extension archive into overlay
  remove [postgres] --name <ext> [--version 18] [--cache-dir <dir>] [--json]
                                    Remove an extension from overlay and synced cached runtimes

Examples:
  midbox runtime ext list postgres --version 18
  midbox runtime ext import postgres --version 18 --name vector --from ./pgvector-pg18-darwin-arm64.tar.gz
  midbox runtime ext install postgres --version 18 --name vector --url https://example.com/pgvector.tar.gz
  midbox runtime ext remove postgres --version 18 --name vector
`)
}

func cmdRuntimeExtList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime ext list", flag.ContinueOnError)
	versionFlag := fs.String("version", "18", "Target major version (e.g. 18, 17, 16)")
	binDirFlag := fs.String("bin-dir", "", "Optional explicit runtime bin directory to scan built-in extensions")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeExtHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime ext list [postgres] [--version 18] [--bin-dir <dir>] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	exts, err := mgr.ListExtensions(context.Background(), engine, *versionFlag, *binDirFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if exts == nil {
		exts = []pgRuntime.ExtensionInfo{}
	}
	ovShare, ovLib, _ := mgr.OverlayDirs(engine, *versionFlag)

	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"engine":            engine,
			"version":           *versionFlag,
			"overlay_share_dir": ovShare,
			"overlay_lib_dir":   ovLib,
			"extensions":        exts,
		})
	}

	_, _ = fmt.Fprintf(streams.out, "overlay_share_dir: %s\n", ovShare)
	_, _ = fmt.Fprintf(streams.out, "overlay_lib_dir:   %s\n", ovLib)
	if len(exts) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no extensions found)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tVERSION\tSOURCE\tCONTROL")
	for _, ext := range exts {
		ver := ext.Version
		if ver == "" {
			ver = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", ext.Name, ver, ext.Source, ext.ControlPath)
	}
	return tw.Flush()
}

func cmdRuntimeExtImport(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime ext import", flag.ContinueOnError)
	versionFlag := fs.String("version", "18", "Target major version (e.g. 18, 17, 16)")
	nameFlag := fs.String("name", "", "Optional extension name (inferred from .control filename if omitted)")
	fromFlag := fs.String("from", "", "Path to extension archive (.tar.gz/.tgz/.tar.xz/.txz/.zip) or directory")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeExtHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime ext import [postgres] --from <archive|dir> [--name <ext>] [--version 18] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*fromFlag) == "" {
		return usageError("missing required --from <archive|dir> flag")
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	info, err := mgr.ImportExtension(context.Background(), engine, *versionFlag, *nameFlag, *fromFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, info)
	}
	_, _ = fmt.Fprintf(streams.out, "imported extension %s (version=%s, source=%s) for %s %s\n",
		info.Name, info.Version, info.Source, engine, *versionFlag)
	return nil
}

func cmdRuntimeExtInstall(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime ext install", flag.ContinueOnError)
	versionFlag := fs.String("version", "18", "Target major version (e.g. 18, 17, 16)")
	nameFlag := fs.String("name", "", "Extension name to install (e.g. vector, pg_trgm)")
	urlFlag := fs.String("url", "", "Direct extension archive URL or mirror base URL (env: MIDBOX_RUNTIME_EXT_BASE_URL)")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeExtHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime ext install [postgres] --name <ext> [--url <url>] [--version 18] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*nameFlag) == "" {
		return usageError("missing required --name <ext> flag")
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	info, err := mgr.InstallExtension(context.Background(), engine, *versionFlag, *nameFlag, *urlFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, info)
	}
	_, _ = fmt.Fprintf(streams.out, "installed extension %s (version=%s, source=%s) for %s %s\n",
		info.Name, info.Version, info.Source, engine, *versionFlag)
	return nil
}

func cmdRuntimeExtRemove(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("runtime ext remove", flag.ContinueOnError)
	versionFlag := fs.String("version", "18", "Target major version (e.g. 18, 17, 16)")
	nameFlag := fs.String("name", "", "Extension name to remove")
	cacheDir := fs.String("cache-dir", "", "Override runtime cache directory")
	jsonOut := fs.Bool("json", false, "Emit machine-readable JSON")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printRuntimeExtHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	engine, err := resolveRuntimeEngineArg(pos, pgRuntime.EnginePostgres, "usage: midbox runtime ext remove [postgres] --name <ext> [--version 18] [--cache-dir <dir>] [--json]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*nameFlag) == "" {
		return usageError("missing required --name <ext> flag")
	}

	mgr := pgRuntime.NewManager(*cacheDir)
	if err := mgr.RemoveExtension(engine, *versionFlag, *nameFlag); err != nil {
		return runtimeError("%v", err)
	}
	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"status":  "removed",
			"engine":  engine,
			"version": *versionFlag,
			"name":    pgRuntime.NormalizeExtensionName(*nameFlag),
		})
	}
	_, _ = fmt.Fprintf(streams.out, "removed extension %s from %s %s overlay\n",
		pgRuntime.NormalizeExtensionName(*nameFlag), engine, *versionFlag)
	return nil
}
