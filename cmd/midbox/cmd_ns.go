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
	case "delete", "rm":
		return cmdNSDelete(rest, streams)
	default:
		return usageError("unknown ns subcommand %q (expected: list, create, use, delete)", sub)
	}
}

func printNSHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox ns <list|create|use|delete> [args] [flags]   (alias: project)

Manage isolated MidBox namespaces (projects).

Subcommands:
  list                                                    List all namespaces
  create <name> [--desc ...] [--enable a,b] [--activate]  Create a new namespace
  use <name>                                              Switch active namespace and start its enabled services
  delete <name> [--purge]                                 Delete a non-default namespace (--purge removes data dir)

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

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printNSHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox ns create <name> [--desc ...] [--enable a,b] [--activate]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	res, err := api.CreateProject(context.Background(), pos[0], *descFlag, splitCSV(*enableFlag), *activateFlag)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, res)
	}
	_, _ = fmt.Fprintf(streams.out, "created namespace %s (activated=%v)\n", pos[0], *activateFlag)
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
