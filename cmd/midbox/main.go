package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/console"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/services/es"
	"github.com/leo/midbox/internal/services/kafka"
	"github.com/leo/midbox/internal/services/mongo"
	"github.com/leo/midbox/internal/services/mqtt"
	"github.com/leo/midbox/internal/services/nats"
	"github.com/leo/midbox/internal/services/otlp"
	"github.com/leo/midbox/internal/services/postgres"
	"github.com/leo/midbox/internal/services/rabbitmq"
	"github.com/leo/midbox/internal/services/redis"
	"github.com/leo/midbox/internal/services/s3"
	"github.com/leo/midbox/internal/services/smtp"
	"github.com/leo/midbox/internal/services/webhook"
)

var version = "0.1.7"
var commit = ""
var buildTime = ""

type versionInfo struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildTime string `json:"build_time"`
	GoVersion string `json:"go_version"`
	Platform  string `json:"platform"`
}

func currentVersionInfo() versionInfo {
	bi, _ := debug.ReadBuildInfo()
	return resolveVersionInfo(version, commit, buildTime, bi)
}

func resolveVersionInfo(ver, cmt, built string, bi *debug.BuildInfo) versionInfo {
	v := strings.TrimSpace(ver)
	c := strings.TrimSpace(cmt)
	bt := strings.TrimSpace(built)
	goVer := runtime.Version()

	if bi != nil {
		if bi.GoVersion != "" {
			goVer = bi.GoVersion
		}
		var vcsRev, vcsTime string
		var vcsModified bool
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				vcsRev = strings.TrimSpace(s.Value)
			case "vcs.time":
				vcsTime = strings.TrimSpace(s.Value)
			case "vcs.modified":
				vcsModified = s.Value == "true"
			}
		}
		if c == "" && vcsRev != "" {
			if len(vcsRev) > 7 {
				vcsRev = vcsRev[:7]
			}
			if vcsModified {
				vcsRev += "-dirty"
			}
			c = vcsRev
		}
		if bt == "" && vcsTime != "" {
			bt = vcsTime
		}
	}

	if c == "" {
		c = "unknown"
	}
	if bt == "" {
		bt = "unknown"
	}
	return versionInfo{
		Version:   v,
		Commit:    c,
		BuildTime: bt,
		GoVersion: goVer,
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
}

func (v versionInfo) String() string {
	return fmt.Sprintf("midbox v%s (commit: %s, built: %s, %s %s)",
		v.Version, v.Commit, v.BuildTime, v.GoVersion, v.Platform)
}

func cmdVersion(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	jsonOut := fs.Bool("json", false, "Emit version and build metadata as JSON")
	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printVersionHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	info := currentVersionInfo()
	if *jsonOut {
		return writePrettyJSON(streams.out, info)
	}
	_, _ = fmt.Fprintln(streams.out, info.String())
	return nil
}

func printVersionHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox version [--json]

Print MidBox version and build metadata (commit, build time, Go runtime, platform).

Flags:
  --json  Emit version and build metadata as JSON
`)
}

func main() {
	code := runCLI(os.Args[1:], ioStreams{
		in:  os.Stdin,
		out: os.Stdout,
		err: os.Stderr,
	})
	os.Exit(code)
}

func runCLI(args []string, streams ioStreams) int {
	if len(args) == 0 {
		printRootHelp(streams.out)
		return exitOK
	}

	first := args[0]
	rest := args[1:]

	switch first {
	case "help":
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			switch rest[0] {
			case "help":
				printRootHelp(streams.out)
				return exitOK
			case "version":
				printVersionHelp(streams.out)
				return exitOK
			default:
				if err := dispatchCommand(rest[0], []string{"--help"}, streams); err != nil {
					writeErrorOutput(streams.err, false, err)
					return exitCodeForError(err)
				}
				return exitOK
			}
		}
		printRootHelp(streams.out)
		return exitOK
	case "-h", "--help":
		printRootHelp(streams.out)
		return exitOK
	case "version", "--version", "-v":
		if err := cmdVersion(rest, streams); err != nil {
			writeErrorOutput(streams.err, wantsJSON("version", rest), err)
			return exitCodeForError(err)
		}
		return exitOK
	}

	// Preserve backwards-compatibility for `midbox --addr ... --enable ...`,
	// while hoisting leading global client flags before known subcommands
	// (e.g. `midbox --addr 127.0.0.1:20489 pg "SELECT 1"`).
	if strings.HasPrefix(first, "-") {
		if hoistedCmd, hoistedArgs, ok := hoistLeadingGlobalFlags(args); ok {
			if err := dispatchCommand(hoistedCmd, hoistedArgs, streams); err != nil {
				writeErrorOutput(streams.err, wantsJSON(hoistedCmd, hoistedArgs), err)
				return exitCodeForError(err)
			}
			return exitOK
		}
		if err := cmdServe(args, streams); err != nil {
			writeErrorOutput(streams.err, wantsJSON("serve", args), err)
			return exitCodeForError(err)
		}
		return exitOK
	}

	// Leading PID syntax: `midbox <pid> <command> [args...]` targets that instance without `-i`.
	if isAllDigits(first) {
		if _, ok := isPositiveIntString(first); !ok {
			err := usageError("invalid instance PID %q (must be positive)", first)
			writeErrorOutput(streams.err, wantsJSONLeadingPID(rest), err)
			return exitCodeForError(err)
		}
		if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
			err := usageError("expected subcommand after instance PID %s (e.g. midbox %s status | down | start redis)", first, first)
			writeErrorOutput(streams.err, wantsJSONLeadingPID(rest), err)
			return exitCodeForError(err)
		}
		sub := rest[0]
		subArgs := rest[1:]
		switch sub {
		case "serve", "up", "list", "describe", "runtime", "version", "help":
			err := usageError("command %q does not accept a target instance PID", sub)
			writeErrorOutput(streams.err, wantsJSON(sub, subArgs), err)
			return exitCodeForError(err)
		case "status", "ps", "health", "env", "start", "stop", "restart", "config", "ns", "project", "inspect", "seed", "redis", "pg", "snapshot", "apply", "mail", "webhook", "otlp", "down":
			injected := injectLeadingPID(sub, first, subArgs)
			if err := dispatchCommand(sub, injected, streams); err != nil {
				writeErrorOutput(streams.err, wantsJSON(sub, injected), err)
				return exitCodeForError(err)
			}
			return exitOK
		default:
			err := usageError("unknown command %q (run 'midbox --help' for available commands)", sub)
			writeErrorOutput(streams.err, wantsJSON(sub, subArgs), err)
			return exitCodeForError(err)
		}
	}

	if err := dispatchCommand(first, rest, streams); err != nil {
		writeErrorOutput(streams.err, wantsJSON(first, rest), err)
		return exitCodeForError(err)
	}
	return exitOK
}

func dispatchCommand(cmd string, args []string, streams ioStreams) error {
	switch cmd {
	case "serve":
		return cmdServe(args, streams)
	case "up":
		return cmdUp(args, streams)
	case "down":
		return cmdDown(args, streams)
	case "list":
		return cmdList(args, streams)
	case "describe":
		return cmdDescribe(args, streams)
	case "status", "ps":
		return cmdStatus(args, streams)
	case "health":
		return cmdHealth(args, streams)
	case "env":
		return cmdEnv(args, streams)
	case "start", "stop", "restart":
		return cmdLifecycle(cmd, args, streams)
	case "config":
		return cmdConfig(args, streams)
	case "ns", "project":
		return cmdNS(args, streams)
	case "inspect":
		return cmdInspect(args, streams)
	case "seed":
		return cmdSeed(args, streams)
	case "redis":
		return cmdRedis(args, streams)
	case "pg":
		return cmdPG(args, streams)
	case "snapshot":
		return cmdSnapshot(args, streams)
	case "apply":
		return cmdApply(args, streams)
	case "runtime":
		return cmdRuntime(args, streams)
	case "mail":
		return cmdMail(args, streams)
	case "webhook":
		return cmdWebhook(args, streams)
	case "otlp":
		return cmdOTLP(args, streams)
	default:
		return usageError("unknown command %q (run 'midbox --help' for available commands)", cmd)
	}
}

func wantsJSONLeadingPID(rest []string) bool {
	if len(rest) == 0 {
		return false
	}
	if strings.HasPrefix(rest[0], "-") {
		return wantsJSON("", rest)
	}
	return wantsJSON(rest[0], rest[1:])
}

func injectLeadingPID(sub, pidStr string, subArgs []string) []string {
	switch sub {
	case "config", "ns", "project", "snapshot":
		if len(subArgs) == 0 {
			return subArgs
		}
		if subArgs[0] == "-h" || subArgs[0] == "--help" || subArgs[0] == "help" || strings.HasPrefix(subArgs[0], "-") {
			return subArgs
		}
		out := make([]string, 0, len(subArgs)+2)
		out = append(out, subArgs[0], "--pid", pidStr)
		out = append(out, subArgs[1:]...)
		return out
	case "mail", "webhook", "otlp":
		if len(subArgs) > 0 && (subArgs[0] == "-h" || subArgs[0] == "--help" || subArgs[0] == "help") {
			return subArgs
		}
		if len(subArgs) > 0 && !strings.HasPrefix(subArgs[0], "-") {
			out := make([]string, 0, len(subArgs)+2)
			out = append(out, subArgs[0], "--pid", pidStr)
			out = append(out, subArgs[1:]...)
			return out
		}
		out := make([]string, 0, len(subArgs)+2)
		out = append(out, "--pid", pidStr)
		out = append(out, subArgs...)
		return out
	default:
		out := make([]string, 0, len(subArgs)+2)
		out = append(out, "--pid", pidStr)
		out = append(out, subArgs...)
		return out
	}
}

func printRootHelp(w io.Writer) {
	_, _ = fmt.Fprintf(w, `Usage:  midbox <command> [args...] [flags]
        midbox <pid> <command> [args...] [flags]

MidBox v%s — Single-binary embedded middleware stack & Agent-friendly CLI

Common Commands:
  serve        Run control plane & Web UI in the foreground
  up           Start detached background daemon and wait until healthy
  down         Gracefully stop daemon (local, <target...>, -i, or --all)
  ps, status   Show middleware status ([target] or -a for all instances)
  start        Start middleware(s) or 'all'
  stop         Stop middleware(s) or 'all'
  restart      Restart middleware(s) or 'all' running
  env          Emit connection strings (dotenv | export | json)
  health       Check or wait for control plane and middleware readiness

Management Commands:
  config       Get or set middleware host, port, options, and enabled state
  ns, project  Manage isolated namespaces (list | create | use | delete)
  snapshot     Manage instant CoW snapshots (list | create | apply | delete)
  runtime      Manage local native runtimes offline (list | status | install | import | remove)
  list         List compiled-in middleware catalog (offline)
  describe     Self-discovery of CLI commands, services, options, and actions

Service Shortcuts:
  redis        Run a Redis command (e.g. midbox redis SET k v)
  pg           Run SQL against PostgreSQL (e.g. midbox pg "SELECT 1")
  mail         Inspect caught SMTP emails & extract OTP (midbox mail otp)
  webhook      Inspect HTTP webhooks, wait for callbacks, replay & rules
  otlp         Query OpenTelemetry traces, metrics, and logs
  inspect      Invoke any middleware Inspector action (returns JSON)
  seed         Seed realistic demo data into running middlewares

Global Flags:
  --addr <host:port|url>     Control plane URL (env: MIDBOX_ADDR, default: 127.0.0.1:20480)
  -i, --instance <selector>  Target another instance by PID, dir, name, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>                Target another instance by PID
  --ns, --project <name>     Target namespace (env: MIDBOX_NS, default: active)
  --config <path>            Path to midbox.json (env: MIDBOX_CONFIG, default: ./.midbox/midbox.json)
  --timeout <duration>       HTTP request timeout (default: 15s)
  --json                     Machine-readable JSON output
  -v, --version              Print MidBox version
  -h, --help                 Show this help

Examples:
  midbox serve                                Start foreground server & Web UI
  midbox up --enable redis,postgres,smtp      Start background daemon with selected services
  eval "$(midbox env --format export)"        Export connection strings to current shell
  midbox ps -a                                List all running MidBox instances
  midbox 28390 mail otp                       Target a specific instance by leading PID

Run 'midbox <command> --help' for more information on a command.
`, version)
}

func cmdServe(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", defaultConfigPath(), "Path to midbox JSON configuration file")
	namespaceFlag := fs.String("ns", "", "Activate a specific namespace (creates it if missing) on startup")
	projectFlag := fs.String("project", "", "Alias for --ns")
	consoleAddr := fs.String("addr", "", "Override web console listen address (e.g. 127.0.0.1:20480)")
	dataDir := fs.String("data", "", "Override root data directory")
	enableOnly := fs.String("enable", "", "Optional comma-separated middlewares to start immediately (e.g. redis,postgres,s3,kafka,es,mongo,mqtt,smtp,webhook,rabbitmq,nats,otlp)")
	noAutoStart := fs.Bool("no-autostart", false, "Start only the console without auto-starting configured middlewares")
	webDir := fs.String("web-dir", "", "Serve console web assets from a local directory instead of embedded files (dev mode)")
	pidFileFlag := fs.String("pid-file", "", "Optional PID metadata file path (default: <data_dir>/midbox.pid)")
	ownerPIDFlag := fs.Int("owner-pid", 0, "Optional parent PID to watch; shuts down cleanly when owner exits")
	cleanupDirFlag := fs.String("cleanup-dir", "", "Optional ephemeral temp directory (midbox-ephemeral-*) to delete on shutdown")
	tokenFlag := fs.String("token", "", "Optional Bearer/X-Midbox-Token required by console /api/* endpoints (env: MIDBOX_CONSOLE_TOKEN)")
	debug := fs.Bool("debug", false, "Enable debug level logging")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printServeHelp(streams.out)
			return nil
		}
		return usageError("%v", err)
	}

	logLevel := slog.LevelInfo
	if *debug {
		logLevel = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(streams.out, &slog.HandlerOptions{Level: logLevel}))

	_, cfgStatErr := os.Stat(*configPath)
	isFreshConfig := errors.Is(cfgStatErr, os.ErrNotExist)
	cfgMgr, err := config.Load(*configPath)
	if err != nil {
		return runtimeError("failed to load config: %v", err)
	}
	if *dataDir != "" {
		absData, err := filepath.Abs(*dataDir)
		if err != nil {
			return runtimeError("invalid data dir: %v", err)
		}
		_ = cfgMgr.Update(func(c *config.Config) error {
			c.DataDir = absData
			return nil
		})
	}

	cfg := cfgMgr.Snapshot()
	addr := cfg.ConsoleAddr
	if *consoleAddr != "" {
		addr = *consoleAddr
	}

	wd := currentWorkDir()
	_, displayAddr := normalizeBaseURL(addr)
	startedAt := time.Now().UTC()

	pidFile := strings.TrimSpace(*pidFileFlag)
	if pidFile == "" {
		pidFile = filepath.Join(cfg.DataDir, "midbox.pid")
	} else if absPID, err := filepath.Abs(pidFile); err == nil {
		pidFile = absPID
	}
	cleanupPID, ownsPIDFile, effectiveLogFile := registerServePIDFile(pidFile, pidMetadata{
		Addr:       displayAddr,
		WorkDir:    wd,
		ConfigPath: cfgMgr.Path(),
		DataDir:    cfg.DataDir,
		LogFile:    strings.TrimSpace(os.Getenv("MIDBOX_LOG_FILE")),
		StartedAt:  startedAt,
	})
	defer cleanupPID()

	recordedPIDFile := ""
	if ownsPIDFile {
		recordedPIDFile = pidFile
	}
	cleanupInstance := registerGlobalInstance(instanceRecord{
		PID:        os.Getpid(),
		Addr:       displayAddr,
		WorkDir:    wd,
		ConfigPath: cfgMgr.Path(),
		DataDir:    cfg.DataDir,
		LogFile:    effectiveLogFile,
		PIDFile:    recordedPIDFile,
		Exe:        currentExecutablePath(),
		StartedAt:  startedAt,
	}, logger)
	defer cleanupInstance()

	registry := buildRegistry()
	supervisor := core.NewSupervisor(cfgMgr, registry, logger, version)
	logger = core.WrapLoggerWithTelemetry(logger, supervisor)

	ns := strings.TrimSpace(*namespaceFlag)
	if ns == "" {
		ns = strings.TrimSpace(*projectFlag)
	}
	if ns != "" {
		if _, exists := cfg.Projects[ns]; !exists {
			if err := supervisor.CreateProject(ns, ""); err != nil {
				return runtimeError("failed to create requested namespace %q: %v", ns, err)
			}
		}
		if err := supervisor.SetActiveProject(ns); err != nil {
			return runtimeError("failed to activate requested namespace %q: %v", ns, err)
		}
		cfg = cfgMgr.Snapshot()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stopWatchdog := startOwnerPIDWatchdog(*ownerPIDFlag, stop, logger)
	defer stopWatchdog()

	if cleanupDir := strings.TrimSpace(*cleanupDirFlag); cleanupDir != "" && isSafeEphemeralCleanupDir(cleanupDir) {
		defer func() {
			_ = os.RemoveAll(cleanupDir)
		}()
	}

	if *enableOnly != "" {
		active := cfg.ActiveProject
		enabledList := splitCSV(*enableOnly)
		if isFreshConfig && *noAutoStart {
			// On a brand-new ephemeral/explicit config, persist only the requested services as enabled
			// so subsequent `ns fork` calls do not silently start default unrelated services.
			_ = supervisor.UpdateProject(ctx, active, nil, &enabledList, false)
		}
		for _, svc := range enabledList {
			if err := supervisor.StartService(ctx, active, svc); err != nil {
				logger.Warn("failed to start requested service", "service", svc, "err", err)
			}
		}
	}

	var srvOpts []console.ServerOption
	if *webDir != "" {
		absWeb, err := filepath.Abs(*webDir)
		if err != nil {
			return runtimeError("invalid web dir: %v", err)
		}
		info, err := os.Stat(absWeb)
		if err != nil || !info.IsDir() {
			return runtimeError("web dir does not exist or is not a directory: %s", absWeb)
		}
		srvOpts = append(srvOpts, console.WithWebDir(absWeb))
		logger.Info("console dev mode: serving web assets from disk", "web_dir", absWeb)
	}
	if tok := strings.TrimSpace(*tokenFlag); tok != "" {
		srvOpts = append(srvOpts, console.WithAuthToken(tok))
	} else if envTok := strings.TrimSpace(os.Getenv("MIDBOX_CONSOLE_TOKEN")); envTok != "" {
		srvOpts = append(srvOpts, console.WithAuthToken(envTok))
	}
	if originsEnv := strings.TrimSpace(os.Getenv("MIDBOX_CONSOLE_ALLOWED_ORIGINS")); originsEnv != "" {
		srvOpts = append(srvOpts, console.WithAllowedOrigins(splitCSV(originsEnv)))
	}

	srv := console.NewServer(addr, supervisor, srvOpts...)
	errCh := make(chan error, 1)
	go func() {
		logger.Info("midbox control plane ready",
			"version", version,
			"console", "http://"+addr,
			"config", cfgMgr.Path(),
			"namespaces", cfgMgr.NamespacesDir(),
			"active_ns", cfgMgr.Snapshot().ActiveProject,
			"data", cfgMgr.Snapshot().DataDir,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	if *enableOnly == "" && !*noAutoStart {
		// Auto-start remembered services asynchronously after the control plane HTTP server
		// begins listening so slow startups (e.g. downloading a PostgreSQL runtime) never
		// block /api/health, the Web UI, or `make dev`.
		go supervisor.StartEnabled(ctx)
	}

	select {
	case <-ctx.Done():
		logger.Info("shutting down midbox...")
	case err := <-errCh:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		supervisor.Shutdown(shutdownCtx)
		return runtimeError("console server failed: %v", err)
	}

	httpShutdownCtx, httpCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_ = srv.Shutdown(httpShutdownCtx)
	httpCancel()

	supShutdownCtx, supCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer supCancel()
	supervisor.Shutdown(supShutdownCtx)
	logger.Info("midbox stopped cleanly")
	return nil
}

func printServeHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox serve [flags]

Run the MidBox control plane and embedded middlewares in the foreground.

Flags:
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG / MIDBOX_HOME, default: ./.midbox/midbox.json)
  --addr <host:port>      Override web console listen address (default: 127.0.0.1:20480)
  --data <dir>            Override root data directory
  --ns, --project <name>  Activate (or create) namespace on startup
  --enable <a,b,...>      Comma-separated middlewares to start immediately
  --no-autostart          Start only the console without auto-starting configured middlewares
  --web-dir <dir>         Serve console web assets from a local directory (dev mode)
  --pid-file <path>       Override PID file location (default: <data_dir>/midbox.pid)
  --owner-pid <pid>       Shut down cleanly when the specified owner process exits
  --cleanup-dir <dir>     Remove an ephemeral workspace dir (midbox-ephemeral-*) after shutdown
  --token <secret>        Require Bearer/X-Midbox-Token for console /api/* (env: MIDBOX_CONSOLE_TOKEN)
  --debug                 Enable debug level logging
`)
}

// buildRegistry registers every compiled-in optional middleware plugin.
// Add future middlewares (mysql, postgres, vector...) here.
func buildRegistry() *core.Registry {
	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	reg.MustRegister(s3.New)
	reg.MustRegister(kafka.New)
	reg.MustRegister(mqtt.New)
	reg.MustRegister(es.New)
	reg.MustRegister(mongo.New)
	reg.MustRegister(smtp.New)
	reg.MustRegister(rabbitmq.New)
	reg.MustRegister(nats.New)
	reg.MustRegister(otlp.New)
	reg.MustRegister(postgres.New)
	reg.MustRegister(webhook.New)
	return reg
}
