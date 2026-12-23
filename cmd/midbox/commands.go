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
	renderFlag := fs.String("render", "", "Render a template file using ${VAR}, ${VAR:-default}, or Go {{.VAR}} syntax")
	outFlag := fs.String("out", "", "Output path for --render (defaults to stdout)")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprint(streams.out, `Usage: midbox env [target] [flags]

Emit ready-to-use environment variables / connection strings for running middlewares,
or render a project config template using --render.
Pass an optional target (<pid|dir|name|addr>) to export from another instance without -i.
Use with: eval "$(midbox env --format export)" or eval "$(midbox env 28390 --format export)"

Flags:
  --format <fmt>          Output format: dotenv (default), export, json
  --services <a,b,...>    Emit only specified middlewares
  --all                   Include stopped configured middlewares too
  --render <template>     Render template with ${VAR} / ${VAR:-default} / {{.VAR}}
  --out <path>            Write rendered template atomically to file (defaults to stdout)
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
	entries = appendMountEnvEntries(entries, resp.MountedDirs)

	if strings.TrimSpace(*renderFlag) != "" {
		return runEnvRender(*renderFlag, *outFlag, resp.Project, entries, streams)
	}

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

func intFromAny(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(x))
		if err == nil {
			return n, true
		}
	}
	return 0, false
}

// livePortFromMetricsOrOpt prefers the actual runtime-bound port reported in
// Metrics.Extra (when the service is running and auto-shifted on conflict),
// falling back to configured Options and then defaultPort.
func livePortFromMetricsOrOpt(svc core.ServiceSnapshot, metricKey, optKey string, defaultPort int) int {
	if svc.State == core.StateRunning && svc.Metrics.Extra != nil {
		if raw, ok := svc.Metrics.Extra[metricKey]; ok && raw != nil {
			if n, valid := intFromAny(raw); valid {
				return n
			}
		}
	}
	if svc.Options != nil {
		if raw, ok := svc.Options[optKey]; ok && raw != nil {
			if n, valid := intFromAny(raw); valid {
				return n
			}
		}
	}
	return defaultPort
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
		return []envEntry{
			{Key: "REDIS_URL", Value: "redis://" + hostPort + "/0"},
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
		return []envEntry{
			{Key: "MQTT_URL", Value: "mqtt://" + hostPort},
			{Key: "MQTT_WS_URL", Value: "ws://" + hostPort + "/mqtt"},
		}
	case "smtp":
		return []envEntry{
			{Key: "SMTP_HOST", Value: host},
			{Key: "SMTP_PORT", Value: portStr},
			{Key: "SMTP_URL", Value: "smtp://" + hostPort},
		}
	case "webhook":
		return []envEntry{
			{Key: "WEBHOOK_HOST", Value: host},
			{Key: "WEBHOOK_PORT", Value: portStr},
			{Key: "WEBHOOK_URL", Value: "http://" + hostPort},
		}
	case "llmproxy":
		base := "http://" + hostPort
		return []envEntry{
			{Key: "LLMPROXY_HOST", Value: host},
			{Key: "LLMPROXY_PORT", Value: portStr},
			{Key: "LLMPROXY_URL", Value: base},
			{Key: "LLMPROXY_OPENAI_BASE_URL", Value: base + "/v1"},
		}
	case "livekit":
		apiKey := strings.TrimSpace(optStr(svc.Options, "api_key", "devkey"))
		if apiKey == "" {
			apiKey = "devkey"
		}
		apiSecret := strings.TrimSpace(optStr(svc.Options, "api_secret", "secret"))
		if apiSecret == "" {
			apiSecret = "secret"
		}
		entries := []envEntry{
			{Key: "LIVEKIT_HOST", Value: host},
			{Key: "LIVEKIT_PORT", Value: portStr},
			{Key: "LIVEKIT_URL", Value: "ws://" + hostPort},
			{Key: "LIVEKIT_HTTP_URL", Value: "http://" + hostPort},
			{Key: "LIVEKIT_API_KEY", Value: apiKey},
			{Key: "LIVEKIT_API_SECRET", Value: apiSecret},
		}
		if tcpPort := livePortFromMetricsOrOpt(svc, "rtc_tcp_port", "rtc_tcp_port", 7881); tcpPort > 0 {
			entries = append(entries, envEntry{Key: "LIVEKIT_RTC_TCP_PORT", Value: strconv.Itoa(tcpPort)})
		}
		if udpPort := livePortFromMetricsOrOpt(svc, "rtc_udp_port", "rtc_udp_port", 7882); udpPort > 0 {
			entries = append(entries, envEntry{Key: "LIVEKIT_RTC_UDP_PORT", Value: strconv.Itoa(udpPort)})
		}
		return entries
	case "rabbitmq":
		vhost := strings.TrimSpace(optStr(svc.Options, "vhost", "/"))
		u := url.URL{
			Scheme: "amqp",
			Host:   hostPort,
			Path:   "/",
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
		return []envEntry{
			{Key: "NATS_URL", Value: "nats://" + hostPort},
		}
	case "nacos":
		entries := []envEntry{
			{Key: "NACOS_HOST", Value: host},
			{Key: "NACOS_PORT", Value: portStr},
			{Key: "NACOS_SERVER_ADDR", Value: hostPort},
			{Key: "NACOS_URL", Value: "http://" + hostPort},
			{Key: "NACOS_NAMESPACE", Value: "public"},
		}
		grpcPort := livePortFromMetricsOrOpt(svc, "grpc_port", "grpc_port", 0)
		if grpcPort == 0 && port > 0 && port+1000 <= 65535 {
			grpcPort = port + 1000
		}
		if grpcPort > 0 {
			entries = append(entries, envEntry{Key: "NACOS_GRPC_PORT", Value: strconv.Itoa(grpcPort)})
		}
		return entries
	case "otlp":
		return []envEntry{
			{Key: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: "http://" + hostPort},
			{Key: "OTEL_EXPORTER_OTLP_PROTOCOL", Value: "http/protobuf"},
		}
	case "postgres":
		user := strings.TrimSpace(optStr(svc.Options, "username", "postgres"))
		if user == "" {
			user = "postgres"
		}
		db := strings.TrimSpace(optStr(svc.Options, "database", "midbox"))
		if db == "" {
			db = "midbox"
		}
		password := optStr(svc.Options, "password", "")
		u := url.URL{
			Scheme: "postgresql",
			User:   url.User(user),
			Host:   hostPort,
			Path:   "/" + db,
		}
		if password != "" {
			u.User = url.UserPassword(user, password)
		}
		pgURL := u.String()
		pgAsyncURL := "postgresql+asyncpg://" + strings.TrimPrefix(pgURL, "postgresql://")
		return []envEntry{
			{Key: "POSTGRES_HOST", Value: host},
			{Key: "POSTGRES_PORT", Value: portStr},
			{Key: "POSTGRES_USER", Value: user},
			{Key: "POSTGRES_PASSWORD", Value: password},
			{Key: "POSTGRES_DB", Value: db},
			{Key: "POSTGRES_URL", Value: pgURL},
			{Key: "POSTGRES_ASYNC_URL", Value: pgAsyncURL},
			{Key: "DATABASE_URL", Value: pgURL},
		}
	case "mysql":
		user := strings.TrimSpace(optStr(svc.Options, "username", "root"))
		if user == "" {
			user = "root"
		}
		db := strings.TrimSpace(optStr(svc.Options, "database", "midbox"))
		if db == "" {
			db = "midbox"
		}
		password := optStr(svc.Options, "password", "")
		u := url.URL{
			Scheme: "mysql",
			User:   url.User(user),
			Host:   hostPort,
			Path:   "/" + db,
		}
		if password != "" {
			u.User = url.UserPassword(user, password)
		}
		mysqlURL := u.String()
		dsnAuth := user
		if password != "" {
			dsnAuth += ":" + password
		}
		mysqlDSN := fmt.Sprintf("%s@tcp(%s)/%s?parseTime=true", dsnAuth, hostPort, db)
		return []envEntry{
			{Key: "MYSQL_HOST", Value: host},
			{Key: "MYSQL_PORT", Value: portStr},
			{Key: "MYSQL_USER", Value: user},
			{Key: "MYSQL_PASSWORD", Value: password},
			{Key: "MYSQL_DATABASE", Value: db},
			{Key: "MYSQL_URL", Value: mysqlURL},
			{Key: "MYSQL_DSN", Value: mysqlDSN},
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

func writeRawPrettyJSON(w io.Writer, raw json.RawMessage) error {
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return runtimeError("decode inspector JSON response: %v", err)
	}
	return writePrettyJSON(w, decoded)
}
