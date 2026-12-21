package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/leo/midbox/internal/core"
)

// --- Lifecycle (start / stop / restart) ---

func cmdLifecycle(action string, args []string, streams ioStreams) error {
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	var enabledOnly bool
	if action == "start" {
		fs.BoolVar(&enabledOnly, "enabled", false, "Start only services marked enabled in the target namespace")
	}

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		extraUsage := ""
		extraFlag := ""
		if action == "start" {
			extraUsage = "|--enabled"
			extraFlag = "  --enabled               Start only services marked enabled in the target namespace\n"
		}
		_, _ = fmt.Fprintf(streams.out, `Usage: midbox %s <service|all%s> [service2 ...] [flags]

%s one or more middleware services (or 'all') in the target namespace.

Flags:
%s  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit JSON output
`, action, extraUsage, strings.ToUpper(action[:1])+action[1:], extraFlag)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if enabledOnly && len(pos) > 0 {
		return usageError("cannot combine --enabled with explicit service arguments")
	}
	if !enabledOnly && len(pos) == 0 {
		if action == "start" {
			return usageError("usage: midbox start <service|all|--enabled> [service2 ...]")
		}
		return usageError("usage: midbox %s <service|all> [service2 ...]", action)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()
	ctx := context.Background()

	if enabledOnly {
		res, err := api.StartEnabled(ctx, ns)
		if err != nil {
			return runtimeError("%v", err)
		}
		if errs, ok := res["errors"].(map[string]any); ok && len(errs) > 0 {
			return runtimeError("some enabled services failed to start: %v", errs)
		}
		if cf.jsonOut {
			return writePrettyJSON(streams.out, res)
		}
		_, _ = fmt.Fprintf(streams.out, "started enabled services (project=%v, started=%v)\n", res["project"], res["started"])
		return nil
	}

	if len(pos) == 1 && pos[0] == "all" {
		switch action {
		case "start":
			res, err := api.StartAll(ctx, ns)
			if err != nil {
				return runtimeError("%v", err)
			}
			if errs, ok := res["errors"].(map[string]any); ok && len(errs) > 0 {
				return runtimeError("some services failed to start: %v", errs)
			}
			if cf.jsonOut {
				return writePrettyJSON(streams.out, res)
			}
			_, _ = fmt.Fprintf(streams.out, "started all services (project=%v, started=%v)\n", res["project"], res["started"])
			return nil
		case "stop":
			res, err := api.StopAll(ctx, ns)
			if err != nil {
				return runtimeError("%v", err)
			}
			if errs, ok := res["errors"].(map[string]any); ok && len(errs) > 0 {
				return runtimeError("some services failed to stop: %v", errs)
			}
			if cf.jsonOut {
				return writePrettyJSON(streams.out, res)
			}
			_, _ = fmt.Fprintf(streams.out, "stopped all services (project=%v, stopped=%v)\n", res["project"], res["stopped"])
			return nil
		case "restart":
			list, err := api.ListServices(ctx, ns)
			if err != nil {
				return runtimeError("%v", err)
			}
			var running []string
			for _, s := range list.Services {
				if s.State == core.StateRunning {
					running = append(running, s.Meta.Type)
				}
			}
			if len(running) == 0 {
				if cf.jsonOut {
					return writePrettyJSON(streams.out, map[string]any{
						"status":    "ok",
						"project":   list.Project,
						"restarted": []string{},
					})
				}
				_, _ = fmt.Fprintf(streams.out, "no running services to restart in namespace %s\n", list.Project)
				return nil
			}
			pos = running
		}
	}

	var results []map[string]any
	var errMsgs []string
	for _, svc := range pos {
		var res map[string]any
		var callErr error
		switch action {
		case "start":
			res, callErr = api.StartService(ctx, ns, svc)
		case "stop":
			res, callErr = api.StopService(ctx, ns, svc)
		case "restart":
			res, callErr = api.RestartService(ctx, ns, svc)
		}
		if callErr != nil {
			errMsgs = append(errMsgs, fmt.Sprintf("%s: %v", svc, callErr))
			results = append(results, map[string]any{"service": svc, "error": callErr.Error()})
			continue
		}
		results = append(results, res)
	}

	if len(errMsgs) > 0 {
		return runtimeError("%s failed: %s", action, strings.Join(errMsgs, "; "))
	}

	if cf.jsonOut {
		if len(results) == 1 {
			return writePrettyJSON(streams.out, results[0])
		}
		return writePrettyJSON(streams.out, map[string]any{
			"status":  "ok",
			"action":  action,
			"results": results,
		})
	}
	for _, r := range results {
		_, _ = fmt.Fprintf(streams.out, "%s: %v (ns=%v)\n", r["service"], r["status"], r["project"])
	}
	return nil
}

// --- Service Configuration ---

func cmdConfig(args []string, streams ioStreams) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printConfigHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "get":
		return cmdConfigGet(rest, streams)
	case "set":
		return cmdConfigSet(rest, streams)
	default:
		return usageError("unknown config subcommand %q (expected: get, set)", sub)
	}
}

func printConfigHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox config <get|set> <service> [flags]

Inspect or update middleware configuration (host, port, options, enabled state).

Subcommands:
  get <service>           Show current config and option schema for a service
  set <service> [flags]   Update host, port, options (--set k=v), or --enable/--disable

Flags (config set):
  --host <host>           Bind host
  --port <port>           Bind port
  --set <k=v>             Set option value (repeatable; auto-coerced by option type)
  --enable                Start and mark service enabled
  --disable               Stop and mark service disabled
  --instance, -i, --pid, --addr, --ns, --json, --timeout
`)
}

func findServiceSnapshot(svcs []core.ServiceSnapshot, svcType string) (core.ServiceSnapshot, bool) {
	for _, s := range svcs {
		if s.Meta.Type == svcType {
			return s, true
		}
	}
	return core.ServiceSnapshot{}, false
}

func cmdConfigGet(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("config get", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printConfigHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox config get <service> [flags]")
	}

	svcType := pos[0]
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	resp, err := api.ListServices(context.Background(), cf.resolveNS())
	if err != nil {
		return runtimeError("%v", err)
	}
	snap, ok := findServiceSnapshot(resp.Services, svcType)
	if !ok {
		return runtimeError("unknown service %q", svcType)
	}

	payload := map[string]any{
		"project":      resp.Project,
		"service":      snap.Meta.Type,
		"enabled":      snap.Enabled,
		"state":        snap.State,
		"host":         snap.Host,
		"port":         snap.Port,
		"data_dir":     snap.DataDir,
		"options":      snap.Options,
		"option_specs": snap.Meta.Options,
	}
	if cf.jsonOut {
		return writePrettyJSON(streams.out, payload)
	}
	_, _ = fmt.Fprintf(streams.out, "service: %s (ns=%s, state=%s, enabled=%v)\n", snap.Meta.Type, resp.Project, snap.State, snap.Enabled)
	_, _ = fmt.Fprintf(streams.out, "addr:    %s:%d\n", snap.Host, snap.Port)
	_, _ = fmt.Fprintf(streams.out, "data:    %s\n", snap.DataDir)
	if len(snap.Options) > 0 {
		keys := make([]string, 0, len(snap.Options))
		for k := range snap.Options {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		_, _ = fmt.Fprintln(streams.out, "options:")
		for _, k := range keys {
			_, _ = fmt.Fprintf(streams.out, "  %s = %v\n", k, snap.Options[k])
		}
	}
	return nil
}

func cmdConfigSet(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("config set", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	hostFlag := fs.String("host", "", "Bind host")
	portFlag := fs.Int("port", 0, "Bind port")
	var setPairs stringSliceFlag
	fs.Var(&setPairs, "set", "Option assignment key=value (repeatable)")
	enableFlag := fs.Bool("enable", false, "Start and persist enabled=true")
	disableFlag := fs.Bool("disable", false, "Stop and persist enabled=false")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printConfigHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox config set <service> [--host ...] [--port ...] [--set k=v ...] [--enable|--disable]")
	}
	if *enableFlag && *disableFlag {
		return usageError("cannot specify both --enable and --disable")
	}
	hasConfigMutation := *hostFlag != "" || *portFlag != 0 || len(setPairs) > 0
	if !hasConfigMutation && !*enableFlag && !*disableFlag {
		return usageError("specify at least one of --host, --port, --set, --enable, or --disable")
	}

	svcType := pos[0]
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()
	ctx := context.Background()

	resp, err := api.ListServices(ctx, ns)
	if err != nil {
		return runtimeError("%v", err)
	}
	snap, ok := findServiceSnapshot(resp.Services, svcType)
	if !ok {
		return runtimeError("unknown service %q", svcType)
	}

	host := snap.Host
	if *hostFlag != "" {
		host = *hostFlag
	}
	port := snap.Port
	if *portFlag != 0 {
		if *portFlag < 1 || *portFlag > 65535 {
			return usageError("invalid --port %d (must be 1-65535)", *portFlag)
		}
		port = *portFlag
	}

	mergedOpts := make(map[string]any, len(snap.Options)+len(setPairs))
	for k, v := range snap.Options {
		mergedOpts[k] = v
	}
	specByKey := make(map[string]core.OptionSpec, len(snap.Meta.Options))
	for _, spec := range snap.Meta.Options {
		specByKey[spec.Key] = spec
	}
	for _, pair := range setPairs {
		eq := strings.IndexByte(pair, '=')
		if eq <= 0 {
			return usageError("invalid --set %q (expected key=value)", pair)
		}
		k := strings.TrimSpace(pair[:eq])
		rawVal := pair[eq+1:]
		coerced, err := coerceOptionValue(k, rawVal, specByKey)
		if err != nil {
			return usageError("%v", err)
		}
		mergedOpts[k] = coerced
	}

	// If disabling a running service alongside config changes, stop and disable first to avoid an unnecessary restart.
	if *disableFlag {
		if _, err := api.DisableService(ctx, ns, svcType); err != nil {
			return runtimeError("disable %s: %v", svcType, err)
		}
	}
	if hasConfigMutation {
		if _, err := api.UpdateServiceConfig(ctx, ns, svcType, host, port, mergedOpts); err != nil {
			return runtimeError("update config for %s: %v", svcType, err)
		}
	}
	if *enableFlag {
		if _, err := api.StartService(ctx, ns, svcType); err != nil {
			return runtimeError("enable %s: %v", svcType, err)
		}
	}

	updatedResp, err := api.ListServices(ctx, ns)
	if err != nil {
		return runtimeError("%v", err)
	}
	updated, _ := findServiceSnapshot(updatedResp.Services, svcType)
	if cf.jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"status":  "updated",
			"project": updatedResp.Project,
			"service": updated.Meta.Type,
			"enabled": updated.Enabled,
			"state":   updated.State,
			"host":    updated.Host,
			"port":    updated.Port,
			"options": updated.Options,
		})
	}
	_, _ = fmt.Fprintf(streams.out, "updated %s (ns=%s, addr=%s:%d, state=%s, enabled=%v)\n",
		updated.Meta.Type, updatedResp.Project, updated.Host, updated.Port, updated.State, updated.Enabled)
	return nil
}

func coerceOptionValue(key, raw string, specs map[string]core.OptionSpec) (any, error) {
	spec, known := specs[key]
	if !known {
		return parseParamValue(raw), nil
	}
	switch spec.Type {
	case "bool":
		b, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("option %q expects bool, got %q", key, raw)
		}
		return b, nil
	case "int":
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("option %q expects int, got %q", key, raw)
		}
		return n, nil
	case "select":
		val := strings.TrimSpace(raw)
		if len(spec.Choices) > 0 {
			valid := false
			for _, c := range spec.Choices {
				if c == val {
					valid = true
					break
				}
			}
			if !valid {
				return nil, fmt.Errorf("option %q must be one of [%s], got %q", key, strings.Join(spec.Choices, ", "), raw)
			}
		}
		return val, nil
	default:
		return raw, nil
	}
}
