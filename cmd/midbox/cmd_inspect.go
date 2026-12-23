package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/leo/midbox/internal/core"
)

// --- Universal Inspect & Seed ---

func cmdInspect(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	var paramPairs stringSliceFlag
	fs.Var(&paramPairs, "param", "Action parameter k=v (repeatable; JSON literals auto-parsed)")
	fs.Var(&paramPairs, "p", "Alias for --param")
	dataFlag := fs.String("data", "", "JSON object base for action params (use '-' to read from stdin)")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox inspect <service> <action> [flags]

Invoke any middleware Inspector action directly and print pretty-printed JSON.
Run 'midbox describe <service>' to see available actions for a service.

Flags:
  --param, -p <k=v>       Action parameter (repeatable; true/false/null/numbers/JSON auto-parsed)
  --data <json|->         JSON object base for params ('-' reads from stdin)
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit JSON output (default for inspect)
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 2 {
		return usageError("usage: midbox inspect <service> <action> [--param k=v ...] [--data '<json>']")
	}

	params := make(map[string]any)
	if strings.TrimSpace(*dataFlag) != "" {
		var rawBytes []byte
		if strings.TrimSpace(*dataFlag) == "-" {
			rawBytes, err = io.ReadAll(streams.in)
			if err != nil {
				return runtimeError("read --data from stdin: %v", err)
			}
		} else {
			rawBytes = []byte(*dataFlag)
		}
		if err := json.Unmarshal(rawBytes, &params); err != nil {
			return usageError("invalid --data JSON object: %v", err)
		}
	}

	for _, pair := range paramPairs {
		eq := strings.IndexByte(pair, '=')
		if eq <= 0 {
			return usageError("invalid --param %q (expected key=value)", pair)
		}
		k := strings.TrimSpace(pair[:eq])
		params[k] = parseParamValue(pair[eq+1:])
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), pos[0], pos[1], params)
	if err != nil {
		return runtimeError("%v", err)
	}

	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		_, _ = streams.out.Write(raw)
		_, _ = fmt.Fprintln(streams.out)
		return nil
	}
	return writePrettyJSON(streams.out, decoded)
}

func seedActionForService(svc string) string {
	switch svc {
	case "redis":
		return "demo"
	case "postgres", "mysql":
		return "seed"
	default:
		return "seed_demo"
	}
}

func cmdSeed(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox seed <service|all> [service2 ...] [flags]

Populate realistic demo data for one or more running middlewares (maps redis->demo, postgres->seed, others->seed_demo).

Flags:
  --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) == 0 {
		return usageError("usage: midbox seed <service|all> [service2 ...]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()
	ctx := context.Background()

	targets := pos
	if len(pos) == 1 && pos[0] == "all" {
		resp, err := api.ListServices(ctx, ns)
		if err != nil {
			return runtimeError("%v", err)
		}
		targets = nil
		for _, s := range resp.Services {
			if s.State == core.StateRunning && s.Inspectable {
				targets = append(targets, s.Meta.Type)
			}
		}
		if len(targets) == 0 {
			if cf.jsonOut {
				return writePrettyJSON(streams.out, map[string]any{"status": "ok", "seeded": map[string]any{}})
			}
			_, _ = fmt.Fprintln(streams.out, "no running services to seed")
			return nil
		}
	}

	seeded := make(map[string]any, len(targets))
	var errMsgs []string
	for _, svc := range targets {
		raw, err := api.Inspect(ctx, ns, svc, seedActionForService(svc), nil)
		if err != nil {
			errMsgs = append(errMsgs, fmt.Sprintf("%s: %v", svc, err))
			continue
		}
		var val any
		_ = json.Unmarshal(raw, &val)
		seeded[svc] = val
	}

	if len(errMsgs) > 0 {
		return runtimeError("seed failed: %s", strings.Join(errMsgs, "; "))
	}
	if cf.jsonOut {
		if len(targets) == 1 {
			return writePrettyJSON(streams.out, map[string]any{
				"service": targets[0],
				"result":  seeded[targets[0]],
			})
		}
		return writePrettyJSON(streams.out, map[string]any{
			"status": "ok",
			"seeded": seeded,
		})
	}
	for _, svc := range targets {
		_, _ = fmt.Fprintf(streams.out, "seeded %s\n", svc)
	}
	return nil
}
