package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/leo/midbox/internal/core"
)

// --- Discovery & Observability ---

func cmdList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	jsonOut := fs.Bool("json", false, "Emit full []core.ServiceMeta JSON")
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox list [--json]

List all compiled-in middleware engines (offline, no running server required).

Flags:
  --json  Emit full []ServiceMeta JSON including configurable options
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	reg := buildRegistry()
	metas := reg.List()
	if *jsonOut {
		return writePrettyJSON(streams.out, metas)
	}
	for _, m := range metas {
		_, _ = fmt.Fprintf(streams.out, "%-12s port=%-5d protocol=%-10s engine=%s\n", m.Type, m.DefaultPort, m.Protocol, m.Engine)
	}
	return nil
}

func cmdStatus(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	var allFlag bool
	fs.BoolVar(&allFlag, "all", false, "Discover and list all MidBox instances running on this machine")
	fs.BoolVar(&allFlag, "a", false, "Alias for --all")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox status [target] [flags]   (alias: ps)

Show MidBox control plane overview and middleware service status.
Pass an optional target (<pid|dir|name|addr>) to inspect another instance without -i,
or use -a / --all to discover all MidBox instances running on this machine.

Examples:
  midbox ps -a
  midbox ps 28390
  midbox status other-repo --json

Flags:
  --all, -a                 List all discovered MidBox instances with PID and working directory
  --instance, -i <selector> Target another running MidBox by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>               Target another running MidBox by PID
  --addr <host:port|url>    Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>    Target namespace (env: MIDBOX_NS)
  --config <path>           Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>      HTTP timeout (default 15s)
  --json                    Emit JSON ({overview, project, services} or {count, instances} with -a)
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 1 {
		return usageError("expected at most 1 instance target, got %d: %s", len(pos), strings.Join(pos, " "))
	}
	if len(pos) == 1 && allFlag {
		return usageError("cannot combine positional target with --all")
	}
	if err := cf.applyPositionalTarget(pos); err != nil {
		return err
	}

	if allFlag {
		addrSet, instanceSet, pidSet := cf.visitedTargetFlags()
		if pidSet && cf.pid <= 0 {
			return usageError("invalid --pid %d (must be positive)", cf.pid)
		}
		if instanceSet && strings.TrimSpace(cf.instance) == "" {
			return usageError("invalid empty --instance selector")
		}
		if pidSet || instanceSet || addrSet {
			return usageError("cannot combine --all with --instance/--pid/--addr")
		}
		return cmdStatusAll(streams, cf.jsonOut)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ctx := context.Background()
	ov, err := api.Overview(ctx)
	if err != nil {
		return runtimeError("%v", err)
	}
	svcs, err := api.ListServices(ctx, cf.resolveNS())
	if err != nil {
		return runtimeError("%v", err)
	}

	if cf.jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"overview": ov,
			"project":  svcs.Project,
			"services": svcs.Services,
		})
	}

	_, _ = fmt.Fprintf(streams.out, "midbox v%s  console=%s  ns=%s  running=%d/%d  mem=%.1fMB  uptime=%ds\n",
		ov.Version, api.baseURL, svcs.Project, ov.RunningCount, ov.TotalServices, ov.MemoryMB, ov.UptimeSeconds)

	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "SERVICE\tSTATE\tADDR\tOPS\tITEMS\tERROR")
	for _, s := range svcs.Services {
		addr := net.JoinHostPort(s.Host, strconv.Itoa(s.Port))
		errStr := s.LastError
		if errStr == "" {
			errStr = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%s\n",
			s.Meta.Type, s.State, addr, s.Metrics.TotalOps, s.Metrics.ItemCount, errStr)
	}
	return tw.Flush()
}

func cmdStatusAll(streams ioStreams, jsonOut bool) error {
	instances := discoverGlobalInstances(context.Background())
	if instances == nil {
		instances = []discoveredInstance{}
	}
	if jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"count":     len(instances),
			"instances": instances,
		})
	}
	if len(instances) == 0 {
		_, _ = fmt.Fprintln(streams.out, "No running MidBox instances found.")
		return nil
	}

	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "PID\tSTATUS\tADDR\tNS\tSERVICES\tUPTIME\tWORKDIR")
	for _, inst := range instances {
		ns := inst.ActiveProject
		if ns == "" {
			ns = "-"
		}
		svcs := "-"
		uptime := "-"
		if inst.Healthy {
			svcs = fmt.Sprintf("%d/%d", inst.RunningCount, inst.TotalServices)
			uptime = formatUptime(inst.UptimeSeconds)
		}
		wd := inst.WorkDir
		if wd == "" {
			wd = "-"
		}
		if inst.Current {
			wd += " (current)"
		}
		addr := inst.Addr
		if addr == "" {
			addr = "-"
		}
		_, _ = fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\n",
			inst.PID, inst.Status, addr, ns, svcs, uptime, wd)
	}
	return tw.Flush()
}

func cmdHealth(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	waitDur := fs.Duration("wait", 0, "Wait up to duration for control plane and requested services to be ready")
	servicesFlag := fs.String("services", "", "Comma-separated service names that must be in running state")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox health [target] [flags]

Check control plane health and optionally wait until listed middlewares are running.
Pass an optional target (<pid|dir|name|addr>) to check another instance without -i.
Exits 0 when ready, 1 on unhealthy/timeout.

Examples:
  midbox health --wait 10s --services redis,smtp
  midbox health 28390 --services redis

Flags:
  --wait <duration>       Poll until healthy or timeout (default 0, single check)
  --services <a,b,...>    Require all listed services to be in running state
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    Per-request HTTP timeout (default 15s)
  --json                  Emit JSON output
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if err := cf.applyPositionalTarget(pos); err != nil {
		return err
	}

	requiredSvcs := splitCSV(*servicesFlag)
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()

	checkOnce := func() (string, map[string]string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), cf.timeout)
		defer cancel()
		if err := api.Health(ctx); err != nil {
			return "", nil, err
		}
		if len(requiredSvcs) == 0 {
			return ns, nil, nil
		}
		resp, err := api.ListServices(ctx, ns)
		if err != nil {
			return "", nil, err
		}
		byType := make(map[string]core.ServiceSnapshot, len(resp.Services))
		for _, s := range resp.Services {
			byType[s.Meta.Type] = s
		}
		states := make(map[string]string, len(requiredSvcs))
		var notReady []string
		for _, name := range requiredSvcs {
			snap, ok := byType[name]
			if !ok {
				states[name] = "unknown"
				notReady = append(notReady, fmt.Sprintf("%s=unknown", name))
				continue
			}
			states[name] = string(snap.State)
			if snap.State != core.StateRunning {
				if snap.LastError != "" {
					notReady = append(notReady, fmt.Sprintf("%s=%s(%s)", name, snap.State, snap.LastError))
				} else {
					notReady = append(notReady, fmt.Sprintf("%s=%s", name, snap.State))
				}
			}
		}
		if len(notReady) > 0 {
			return resp.Project, states, fmt.Errorf("services not ready: %s", strings.Join(notReady, ", "))
		}
		return resp.Project, states, nil
	}

	deadline := time.Now().Add(*waitDur)
	var lastErr error
	for {
		proj, states, err := checkOnce()
		if err == nil {
			if cf.jsonOut {
				out := map[string]any{
					"status": "ok",
					"addr":   api.displayAddr,
				}
				if proj != "" {
					out["project"] = proj
				}
				if len(states) > 0 {
					out["services"] = states
				}
				return writePrettyJSON(streams.out, out)
			}
			if len(states) == 0 {
				_, _ = fmt.Fprintf(streams.out, "ok (%s)\n", api.baseURL)
			} else {
				parts := make([]string, 0, len(requiredSvcs))
				for _, name := range requiredSvcs {
					parts = append(parts, fmt.Sprintf("%s=%s", name, states[name]))
				}
				_, _ = fmt.Fprintf(streams.out, "ok (%s, ns=%s: %s)\n", api.baseURL, proj, strings.Join(parts, ", "))
			}
			return nil
		}
		lastErr = err
		if *waitDur <= 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	return runtimeError("unhealthy: %v", lastErr)
}

// --- Connection Strings / Env ---

type envEntry struct {
	Key   string
	Value string
}

func cmdEnv(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("env", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	servicesFlag := fs.String("services", "", "Filter to comma-separated middleware names")
	formatFlag := fs.String("format", "dotenv", "Output format: dotenv | export | json")
	allFlag := fs.Bool("all", false, "Include all configured services, not only running ones")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox env [target] [flags]

Emit ready-to-use environment variables / connection strings for running middlewares.
Pass an optional target (<pid|dir|name|addr>) to export from another instance without -i.
Use with: eval "$(midbox env --format export)" or eval "$(midbox env 28390 --format export)"

Flags:
  --format <fmt>          Output format: dotenv (default), export, json
  --services <a,b,...>    Emit only specified middlewares
  --all                   Include stopped configured middlewares too
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Shorthand for --format json
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if err := cf.applyPositionalTarget(pos); err != nil {
		return err
	}

	format := strings.ToLower(strings.TrimSpace(*formatFlag))
	if cf.jsonOut {
		format = "json"
	}
	switch format {
	case "dotenv", "export", "json":
	default:
		return usageError("unsupported --format %q (use dotenv, export, or json)", format)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	resp, err := api.ListServices(context.Background(), cf.resolveNS())
	if err != nil {
		return runtimeError("%v", err)
	}

	filterList := splitCSV(*servicesFlag)
	filterSet := make(map[string]bool, len(filterList))
	for _, s := range filterList {
		filterSet[s] = true
	}

	entries := buildEnvEntries(api.baseURL, resp.Services, filterSet, *allFlag)

	switch format {
	case "json":
		m := make(map[string]string, len(entries))
		for _, e := range entries {
			m[e.Key] = e.Value
		}
		return writePrettyJSON(streams.out, m)
	case "export":
		for _, e := range entries {
			_, _ = fmt.Fprintf(streams.out, "export %s=%s\n", e.Key, shellSingleQuote(e.Value))
		}
		return nil
	default:
		for _, e := range entries {
			_, _ = fmt.Fprintf(streams.out, "%s=%s\n", e.Key, formatDotenvValue(e.Value))
		}
		return nil
	}
}

func buildEnvEntries(consoleURL string, services []core.ServiceSnapshot, filter map[string]bool, includeAll bool) []envEntry {
	entries := []envEntry{
		{Key: "MIDBOX_CONSOLE_URL", Value: consoleURL},
	}

	ordered := append([]core.ServiceSnapshot(nil), services...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].Meta.Type < ordered[j].Meta.Type
	})

	for _, svc := range ordered {
		if !includeAll && svc.State != core.StateRunning {
			continue
		}
		if len(filter) > 0 && !filter[svc.Meta.Type] {
			continue
		}
		entries = append(entries, buildServiceEnvVars(svc)...)
	}
	return entries
}

func connectHost(host string) string {
	h := strings.TrimSpace(host)
	if h == "" || h == "0.0.0.0" || h == "::" {
		return "127.0.0.1"
	}
	return h
}

func optStr(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	s, ok := v.(string)
	if !ok {
		return fmt.Sprint(v)
	}
	return s
}

func buildURLWithAuth(scheme, user, pass, host string, port int, path string) string {
	u := url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   path,
	}
	if user != "" && pass != "" {
		u.User = url.UserPassword(user, pass)
	} else if user != "" {
		u.User = url.User(user)
	} else if pass != "" {
		u.User = url.UserPassword("", pass)
	}
	return u.String()
}

func buildServiceEnvVars(svc core.ServiceSnapshot) []envEntry {
	host := connectHost(svc.Host)
	port := svc.Port
	if port <= 0 {
		port = svc.Meta.DefaultPort
	}
	portStr := strconv.Itoa(port)
	hostPort := net.JoinHostPort(host, portStr)

	switch svc.Meta.Type {
	case "redis":
		pass := optStr(svc.Options, "password", "")
		redisURL := buildURLWithAuth("redis", "", pass, host, port, "/0")
		return []envEntry{
			{Key: "REDIS_URL", Value: redisURL},
			{Key: "REDIS_HOST", Value: host},
			{Key: "REDIS_PORT", Value: portStr},
		}
	case "s3":
		endpoint := "http://" + hostPort
		accessKey := optStr(svc.Options, "access_key", "midbox")
		secretKey := optStr(svc.Options, "secret_key", "midboxsecret")
		region := optStr(svc.Options, "region", "us-east-1")
		return []envEntry{
			{Key: "S3_ENDPOINT", Value: endpoint},
			{Key: "AWS_ENDPOINT_URL", Value: endpoint},
			{Key: "AWS_ACCESS_KEY_ID", Value: accessKey},
			{Key: "AWS_SECRET_ACCESS_KEY", Value: secretKey},
			{Key: "AWS_REGION", Value: region},
		}
	case "kafka":
		return []envEntry{
			{Key: "KAFKA_BROKERS", Value: hostPort},
		}
	case "es":
		return []envEntry{
			{Key: "ELASTICSEARCH_URL", Value: "http://" + hostPort},
		}
	case "mongo":
		db := strings.TrimSpace(optStr(svc.Options, "default_db", "test"))
		uri := "mongodb://" + hostPort
		if db != "" {
			uri += "/" + url.PathEscape(db)
		}
		return []envEntry{
			{Key: "MONGODB_URI", Value: uri},
		}
	case "mqtt":
		user := optStr(svc.Options, "username", "")
		pass := optStr(svc.Options, "password", "")
		return []envEntry{
			{Key: "MQTT_URL", Value: buildURLWithAuth("mqtt", user, pass, host, port, "")},
			{Key: "MQTT_WS_URL", Value: buildURLWithAuth("ws", user, pass, host, port, "/mqtt")},
		}
	case "smtp":
		user := optStr(svc.Options, "username", "")
		pass := optStr(svc.Options, "password", "")
		return []envEntry{
			{Key: "SMTP_HOST", Value: host},
			{Key: "SMTP_PORT", Value: portStr},
			{Key: "SMTP_URL", Value: buildURLWithAuth("smtp", user, pass, host, port, "")},
		}
	case "rabbitmq":
		user := optStr(svc.Options, "username", "guest")
		pass := optStr(svc.Options, "password", "guest")
		vhost := strings.TrimSpace(optStr(svc.Options, "vhost", "/"))
		u := url.URL{
			Scheme: "amqp",
			Host:   hostPort,
			Path:   "/",
		}
		if user != "" && pass != "" {
			u.User = url.UserPassword(user, pass)
		} else if user != "" {
			u.User = url.User(user)
		} else if pass != "" {
			u.User = url.UserPassword("", pass)
		}
		if vhost != "" && vhost != "/" {
			u.Path = "/" + vhost
			u.RawPath = "/" + url.PathEscape(vhost)
		}
		amqpURL := u.String()
		return []envEntry{
			{Key: "AMQP_URL", Value: amqpURL},
			{Key: "RABBITMQ_URL", Value: amqpURL},
		}
	case "nats":
		token := optStr(svc.Options, "auth_token", "")
		user := optStr(svc.Options, "username", "")
		pass := optStr(svc.Options, "password", "")
		var natsURL string
		if token != "" {
			natsURL = buildURLWithAuth("nats", token, "", host, port, "")
		} else {
			natsURL = buildURLWithAuth("nats", user, pass, host, port, "")
		}
		return []envEntry{
			{Key: "NATS_URL", Value: natsURL},
		}
	case "otlp":
		return []envEntry{
			{Key: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: "http://" + hostPort},
			{Key: "OTEL_EXPORTER_OTLP_PROTOCOL", Value: "http/protobuf"},
		}
	default:
		return nil
	}
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func formatDotenvValue(s string) string {
	if s == "" || strings.ContainsAny(s, " \t\r\n#\"'") {
		return strconv.Quote(s)
	}
	return s
}

// --- Lifecycle (start / stop / restart) ---

func cmdLifecycle(action string, args []string, streams ioStreams) error {
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintf(streams.out, `Usage: midbox %s <service|all> [service2 ...] [flags]

%s one or more middleware services (or 'all') in the target namespace.

Flags:
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit JSON output
`, action, strings.ToUpper(action[:1])+action[1:])
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) == 0 {
		return usageError("usage: midbox %s <service|all> [service2 ...]", action)
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	ns := cf.resolveNS()
	ctx := context.Background()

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

	// If disabling a running service alongside config changes, stop first to avoid an unnecessary restart.
	if *disableFlag {
		if _, err := api.StopService(ctx, ns, svcType); err != nil {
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
	if svc == "redis" {
		return "demo"
	}
	return "seed_demo"
}

func cmdSeed(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox seed <service|all> [service2 ...] [flags]

Populate realistic demo data for one or more running middlewares (maps redis->demo, others->seed_demo).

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

// --- High-Frequency Shortcuts: redis, mail, otlp ---

func formatRedisInline(args []string) string {
	parts := make([]string, 0, len(args))
	for _, a := range args {
		if a == "" {
			parts = append(parts, `""`)
			continue
		}
		if strings.ContainsAny(a, " \t\r\n\"'\\") {
			var sb strings.Builder
			sb.WriteByte('"')
			for i := 0; i < len(a); i++ {
				switch a[i] {
				case '\\':
					sb.WriteString(`\\`)
				case '"':
					sb.WriteString(`\"`)
				case '\n':
					sb.WriteString(`\n`)
				case '\r':
					sb.WriteString(`\r`)
				case '\t':
					sb.WriteString(`\t`)
				default:
					sb.WriteByte(a[i])
				}
			}
			sb.WriteByte('"')
			parts = append(parts, sb.String())
		} else {
			parts = append(parts, a)
		}
	}
	return strings.Join(parts, " ")
}

func cmdRedis(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("redis", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var cf commonClientFlags
	cf.register(fs)
	dbFlag := fs.Int("db", 0, "Logical Redis database index (0..N-1)")

	// Strict leading-flag parsing so Redis arguments like `-1` in `ZRANGE key 0 -1` are preserved untouched.
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox redis [flags] [--] <CMD> [ARGS...]

Run a Redis command via the MidBox Inspector API (e.g. midbox redis SET k v, midbox redis ZRANGE lb 0 -1).
MidBox flags must come before the Redis command so negative numbers like -1 pass through safely.

Flags:
  --db <N>                Redis logical DB index (default 0)
  --instance, -i <sel>    Target MidBox instance by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>             Target MidBox instance by PID
  --addr <host:port|url>  Control plane address (env: MIDBOX_ADDR)
  --ns, --project <name>  Target namespace (env: MIDBOX_NS)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>    HTTP timeout (default 15s)
  --json                  Emit raw inspector JSON {command, reply, type, elapsed_us}
`)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	cmdArgs := fs.Args()
	if len(cmdArgs) == 0 {
		return usageError("usage: midbox redis [--db N] [--ns ...] [--json] <CMD> [ARGS...]")
	}

	cmdLine := formatRedisInline(cmdArgs)
	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "redis", "exec", map[string]any{
		"db":      *dbFlag,
		"command": cmdLine,
	})
	if err != nil {
		return runtimeError("%v", err)
	}

	var resp struct {
		Reply any    `json:"reply"`
		Type  string `json:"type"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		if cf.jsonOut {
			return runtimeError("decode redis response: %v", err)
		}
		_, _ = streams.out.Write(raw)
		_, _ = fmt.Fprintln(streams.out)
		return nil
	}
	if resp.Type == "-" {
		return runtimeError("%v", resp.Reply)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	printRedisReply(streams.out, resp.Reply, "")
	return nil
}

func printRedisReply(w io.Writer, val any, indent string) {
	switch v := val.(type) {
	case nil:
		_, _ = fmt.Fprintf(w, "%s(nil)\n", indent)
	case string:
		_, _ = fmt.Fprintf(w, "%s%s\n", indent, v)
	case float64:
		if v == float64(int64(v)) {
			_, _ = fmt.Fprintf(w, "%s%d\n", indent, int64(v))
		} else {
			_, _ = fmt.Fprintf(w, "%s%g\n", indent, v)
		}
	case []any:
		if len(v) == 0 {
			_, _ = fmt.Fprintf(w, "%s(empty array)\n", indent)
			return
		}
		for i, item := range v {
			if sub, ok := item.([]any); ok {
				_, _ = fmt.Fprintf(w, "%s%d)\n", indent, i+1)
				printRedisReply(w, sub, indent+"   ")
			} else if item == nil {
				_, _ = fmt.Fprintf(w, "%s%d) (nil)\n", indent, i+1)
			} else {
				_, _ = fmt.Fprintf(w, "%s%d) %v\n", indent, i+1, item)
			}
		}
	default:
		_, _ = fmt.Fprintf(w, "%s%v\n", indent, v)
	}
}

func cmdMail(args []string, streams ioStreams) error {
	if len(args) == 0 {
		return cmdMailList(nil, streams)
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printMailHelp(streams.out)
		return nil
	}
	sub := args[0]
	rest := args[1:]
	if strings.HasPrefix(sub, "-") {
		// Allow `midbox mail --json` or `midbox mail --q otp` as shorthand for `mail list`.
		return cmdMailList(args, streams)
	}
	switch sub {
	case "list", "ls":
		return cmdMailList(rest, streams)
	case "get", "show":
		return cmdMailGet(rest, streams)
	case "otp":
		return cmdMailOTP(rest, streams)
	case "send":
		return cmdMailSend(rest, streams)
	case "clear":
		return cmdMailClear(rest, streams)
	default:
		return usageError("unknown mail subcommand %q (expected: list, get, otp, send, clear)", sub)
	}
}

func printMailHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox mail [list|get <id>|otp|send|clear] [flags]

Ergonomic SMTP Mail Catcher shortcut for inspecting inbox emails and extracting OTP codes.

Subcommands:
  list [--q ...] [--limit N] [--offset N]   List caught emails (default)
  get <id>                                  Read full email headers, text/HTML body, and OTP codes
  otp [--q ...] [--to ...] [--limit N]      Extract and print the latest OTP code across recent emails
  send [--from ...] [--to ...] [--subject ...] [--text ...] [--html ...]
                                            Send a test email directly into the SMTP catcher inbox
  clear                                     Delete all caught emails

Common flags: --instance, -i, --pid, --addr, --ns, --project, --config, --timeout, --json
`)
}

type mailMessageSummary struct {
	ID         string    `json:"id"`
	From       string    `json:"from"`
	To         []string  `json:"to"`
	EnvelopeTo []string  `json:"envelope_to"`
	Subject    string    `json:"subject"`
	OTPCode    string    `json:"otp_code"`
	OTPCodes   []string  `json:"otp_codes"`
	ReceivedAt time.Time `json:"received_at"`
}

func cmdMailList(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail list", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	qFlag := fs.String("q", "", "Search query across subject, sender, recipient, body, or OTP")
	limitFlag := fs.Int("limit", 25, "Maximum emails to return")
	offsetFlag := fs.Int("offset", 0, "Pagination offset")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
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
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "messages", map[string]any{
		"q":      *qFlag,
		"limit":  *limitFlag,
		"offset": *offsetFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}

	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var resp struct {
		Messages []mailMessageSummary `json:"messages"`
		Total    int                  `json:"total"`
		Matched  int                  `json:"matched"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode mail list: %v", err)
	}
	if len(resp.Messages) == 0 {
		_, _ = fmt.Fprintln(streams.out, "(no messages)")
		return nil
	}
	tw := tabwriter.NewWriter(streams.out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tFROM\tTO\tOTP\tSUBJECT")
	for _, m := range resp.Messages {
		otp := m.OTPCode
		if otp == "" {
			otp = "-"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", m.ID, m.From, strings.Join(m.To, ","), otp, m.Subject)
	}
	return tw.Flush()
}

func cmdMailGet(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail get", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) != 1 {
		return usageError("usage: midbox mail get <id> [flags]")
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "get", map[string]any{"id": pos[0]})
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}

	var detail struct {
		ID         string    `json:"id"`
		From       string    `json:"from"`
		To         []string  `json:"to"`
		Subject    string    `json:"subject"`
		ReceivedAt time.Time `json:"received_at"`
		OTPCode    string    `json:"otp_code"`
		TextBody   string    `json:"text_body"`
		HTMLBody   string    `json:"html_body"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil {
		return runtimeError("decode mail detail: %v", err)
	}
	_, _ = fmt.Fprintf(streams.out, "ID:      %s\n", detail.ID)
	_, _ = fmt.Fprintf(streams.out, "From:    %s\n", detail.From)
	_, _ = fmt.Fprintf(streams.out, "To:      %s\n", strings.Join(detail.To, ", "))
	_, _ = fmt.Fprintf(streams.out, "Subject: %s\n", detail.Subject)
	_, _ = fmt.Fprintf(streams.out, "Time:    %s\n", detail.ReceivedAt.Format(time.RFC3339))
	if detail.OTPCode != "" {
		_, _ = fmt.Fprintf(streams.out, "OTP:     %s\n", detail.OTPCode)
	}
	_, _ = fmt.Fprintln(streams.out)
	if strings.TrimSpace(detail.TextBody) != "" {
		_, _ = fmt.Fprintln(streams.out, detail.TextBody)
	} else if strings.TrimSpace(detail.HTMLBody) != "" {
		_, _ = fmt.Fprintln(streams.out, detail.HTMLBody)
	}
	return nil
}

func cmdMailOTP(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail otp", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	qFlag := fs.String("q", "", "Filter emails by search query")
	toFlag := fs.String("to", "", "Filter emails by recipient address substring")
	limitFlag := fs.Int("limit", 25, "How many recent emails to scan")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	query := strings.TrimSpace(*qFlag)
	toFilter := strings.ToLower(strings.TrimSpace(*toFlag))
	if query == "" && toFilter != "" {
		query = toFilter
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "messages", map[string]any{
		"q":     query,
		"limit": *limitFlag,
	})
	if err != nil {
		return runtimeError("%v", err)
	}

	var resp struct {
		Messages []mailMessageSummary `json:"messages"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return runtimeError("decode mail list: %v", err)
	}

	for _, m := range resp.Messages {
		if toFilter != "" && !matchesRecipient(m, toFilter) {
			continue
		}
		code := m.OTPCode
		if code == "" && len(m.OTPCodes) > 0 {
			code = m.OTPCodes[0]
		}
		if code == "" {
			continue
		}
		if cf.jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"otp":         code,
				"otp_codes":   m.OTPCodes,
				"message_id":  m.ID,
				"from":        m.From,
				"to":          m.To,
				"subject":     m.Subject,
				"received_at": m.ReceivedAt,
			})
		}
		_, _ = fmt.Fprintln(streams.out, code)
		return nil
	}
	return runtimeError("no OTP code found in recent emails")
}

func matchesRecipient(m mailMessageSummary, needle string) bool {
	for _, addr := range m.To {
		if strings.Contains(strings.ToLower(addr), needle) {
			return true
		}
	}
	for _, addr := range m.EnvelopeTo {
		if strings.Contains(strings.ToLower(addr), needle) {
			return true
		}
	}
	return false
}

func cmdMailSend(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail send", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)
	fromFlag := fs.String("from", "noreply@midbox.local", "Sender email address")
	toFlag := fs.String("to", "dev@midbox.local", "Recipient email address(es), comma-separated")
	subjectFlag := fs.String("subject", "Test Email from MidBox", "Email subject")
	textFlag := fs.String("text", "", "Plain text body")
	htmlFlag := fs.String("html", "", "HTML body")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	params := map[string]any{
		"from":    *fromFlag,
		"to":      splitCSV(*toFlag),
		"subject": *subjectFlag,
	}
	if *textFlag != "" {
		params["text"] = *textFlag
	}
	if *htmlFlag != "" {
		params["html"] = *htmlFlag
	}

	api, err := cf.newClient()
	if err != nil {
		return err
	}
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "send_test", params)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &resp)
	_, _ = fmt.Fprintf(streams.out, "sent %s to=%s subject=%q\n", resp.ID, *toFlag, *subjectFlag)
	return nil
}

func cmdMailClear(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("mail clear", flag.ContinueOnError)
	var cf commonClientFlags
	cf.register(fs)

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printMailHelp(streams.out)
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
	raw, err := api.Inspect(context.Background(), cf.resolveNS(), "smtp", "clear", nil)
	if err != nil {
		return runtimeError("%v", err)
	}
	if cf.jsonOut {
		return writeRawPrettyJSON(streams.out, raw)
	}
	var resp struct {
		Deleted int `json:"deleted"`
	}
	_ = json.Unmarshal(raw, &resp)
	_, _ = fmt.Fprintf(streams.out, "cleared %d messages\n", resp.Deleted)
	return nil
}

// --- OTLP Shortcut ---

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
  traces [--service ...] [--status ok|error] [--q ...] [--limit N]
                                                            List grouped traces
  trace <trace_id>                                          Show ordered span waterfall for one trace
  metrics [--name ...] [--service ...] [--q ...] [--limit N]
                                                            List metric series or time-series points
  logs [--service ...] [--severity ...] [--trace-id ...] [--q ...] [--limit N]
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

func writeRawPrettyJSON(w io.Writer, raw json.RawMessage) error {
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return runtimeError("decode inspector JSON response: %v", err)
	}
	return writePrettyJSON(w, decoded)
}
