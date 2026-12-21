package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
)

// --- Namespaces / Projects ---

func cmdNS(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printNSHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "list", "ls":
		return cmdNSList(rest, streams)
	case "create", "new":
		return cmdNSCreate(rest, streams)
	case "use", "activate":
		return cmdNSUse(rest, streams)
	case "fork", "clone":
		return cmdNSFork(rest, streams)
	case "mount":
		return cmdNSMount(rest, streams)
	case "unmount":
		return cmdNSUnmount(rest, streams)
	case "mounts":
		return cmdNSMounts(rest, streams)
	case "delete", "rm":
		return cmdNSDelete(rest, streams)
	default:
		return usageError("unknown ns subcommand %q (expected: list, create, use, fork, mount, unmount, mounts, delete)", sub)
	}
}

func printNSHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox ns <list|create|use|fork|mount|unmount|mounts|delete> [args] [flags]   (alias: project)

Manage isolated MidBox namespaces (projects).

Subcommands:
  list                                                              List all namespaces
  create <name> [--desc ...] [--enable a,b] [--start] [--activate]  Create a new namespace
  use <name>                                                        Switch active namespace and start its enabled services
  fork <src>[@<snapshot>] <dst> [--desc ...] [--no-start] [--activate]
                                                                    CoW-fork a namespace (or world/native snapshot) into a new isolated slot
  mount <alias> <dir> [--ns <name>]                                 Mount an external host dir into world snapshots and forks
  unmount <alias> [--ns <name>]                                     Remove a mounted dir registration (keeps files on disk)
  mounts [--ns <name>]                                              List registered mounted dirs in a namespace
  delete <name> [--purge]                                           Delete a non-default namespace (--purge removes data dir)

Common flags: --instance, -i, --pid, --addr, --config, --timeout, --json
`)
}

func cmdNSList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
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
	resp, err := api.ListProjects(context.Background())
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, resp)
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tACTIVE\tRUNNING\tENABLED\tDESCRIPTION")
	for _, p := range resp.Projects {
		active := ""
		if p.Active {
			active = "*"
		}
		enabled := strings.Join(p.EnabledServices, ",")
		if enabled == "" {
			enabled = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d/%d\t%s\t%s\n", p.Name, active, p.RunningCount, p.TotalCount, enabled, p.Description)
	}
	return tw.Flush()
}

func cmdNSCreate(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns create", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	descFlag := fs.String("desc", "", "Namespace description")
	enableFlag := fs.String("enable", "", "Comma-separated services to mark enabled in this namespace")
	activateFlag := fs.Bool("activate", false, "Activate the namespace immediately after creation")
	startFlag := fs.Bool("start", false, "Start enabled services immediately without switching active namespace")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox ns create <name> [--desc ...] [--enable a,b] [--start] [--activate]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	var res map[string]any
	if *startFlag && !*activateFlag {
		res, err = api.CreateProjectWithOptions(context.Background(), pos[0], *descFlag, splitCSV(*enableFlag), false, true)
	} else {
		res, err = api.CreateProject(context.Background(), pos[0], *descFlag, splitCSV(*enableFlag), *activateFlag)
	}
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "created namespace %s (activated=%v, started=%v)\n", pos[0], *activateFlag, *startFlag || *activateFlag)
	return nil
}

func cmdNSFork(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns fork", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	descFlag := fs.String("desc", "", "Target namespace description")
	startFlag := fs.Bool("start", true, "Start enabled services in the forked namespace")
	noStartFlag := fs.Bool("no-start", false, "Do not start services after forking")
	activateFlag := fs.Bool("activate", false, "Switch active namespace to the forked namespace")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 2 {
		return usageError("usage: midbox ns fork <src>[@<snapshot>] <dst> [--desc ...] [--no-start] [--activate] [--json]")
	}

	srcSpec := strings.TrimSpace(pos[0])
	dst := strings.TrimSpace(pos[1])
	src := srcSpec
	snapName := ""
	if atIdx := strings.IndexByte(srcSpec, '@'); atIdx >= 0 {
		src = strings.TrimSpace(srcSpec[:atIdx])
		snapName = strings.TrimSpace(srcSpec[atIdx+1:])
	}
	if src == "" || dst == "" {
		return usageError("usage: midbox ns fork <src>[@<snapshot>] <dst> [--desc ...] [--no-start] [--activate] [--json]")
	}
	shouldStart := *startFlag && !*noStartFlag

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ForkProject(context.Background(), src, dst, snapName, *descFlag, shouldStart, *activateFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	label := src
	if snapName != "" {
		label = src + "@" + snapName
	}
	_, _ = fmt.Fprintf(streams.out, "forked %s -> %s (started=%v, %.2fms)\n", label, dst, res["started"], res["duration_ms"])
	return nil
}

func cmdNSUse(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns use", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox ns use <name>")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.ActivateProject(context.Background(), pos[0])
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "active namespace: %s\n", pos[0])
	return nil
}

func cmdNSDelete(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns delete", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	purgeFlag := fs.Bool("purge", false, "Also delete the namespace data directory on disk")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox ns delete <name> [--purge]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.DeleteProject(context.Background(), pos[0], *purgeFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "deleted namespace %s\n", pos[0])
	return nil
}

func cmdNSMount(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns mount", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 2 {
		return usageError("usage: midbox ns mount <alias> <dir> [--ns <name>] [--json]")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.SetProjectMount(context.Background(), cf.resolveNS(), pos[0], pos[1])
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "mounted %s -> %s (ns=%s)\n", pos[0], res["path"], res["project"])
	return nil
}

func cmdNSUnmount(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns unmount", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox ns unmount <alias> [--ns <name>] [--json]")
	}
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.DeleteProjectMount(context.Background(), cf.resolveNS(), pos[0])
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "unmounted %s (ns=%s)\n", pos[0], res["project"])
	return nil
}

func cmdNSMounts(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("ns mounts", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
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
	res, err := api.ListProjectMounts(context.Background(), cf.resolveNS())
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	mounts, _ := res["mounted_dirs"].(map[string]any)
	if len(mounts) == 0 {
		_, _ = fmt.Fprintf(streams.out, "(no mounted dirs in namespace %v)\n", res["project"])
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ALIAS\tPATH")
	for k, v := range mounts {
		_, _ = fmt.Fprintf(tw, "%s\t%v\n", k, v)
	}
	return tw.Flush()
}
