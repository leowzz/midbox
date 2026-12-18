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

var version = "0.1.0"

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
		if err := cmdServe(nil, streams); err != nil {
			writeErrorOutput(streams.err, false, err)
			return exitCodeForError(err)
		}
		return exitOK
	}

	first := args[0]
	rest := args[1:]

	switch first {
	case "help", "-h", "--help":
		printRootHelp(streams.out)
		return exitOK
	case "version", "--version", "-v":
		_, _ = fmt.Fprintf(streams.out, "midbox v%s\n", version)
		return exitOK
	}

	// Preserve backwards-compatibility: `midbox --addr ... --enable ...` runs `serve`.
	if strings.HasPrefix(first, "-") {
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
		case "status", "ps", "health", "env", "start", "stop", "restart", "config", "ns", "project", "inspect", "seed", "redis", "pg", "snapshot", "mail", "webhook", "otlp", "down":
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
	_, _ = fmt.Fprintf(w, `MidBox v%s — Single-binary embedded middleware stack & Agent-friendly CLI

Usage:
  midbox [serve flags]                        Start control plane in foreground (default)
  midbox <command> [arguments] [flags]
  midbox <pid> <command> [arguments] [flags]  Target another running MidBox by PID without -i

Daemon & Server:
  serve       Run control plane in the foreground
  up          Start detached background daemon and wait until healthy
  down        Gracefully stop background daemon (local, <target...>, -i <instance>, or --all)

Discovery & Environment:
  status, ps  Show control plane overview and middleware status ([target] or -a for all instances)
  health      Check or wait for control plane and middleware readiness ([target])
  env         Emit connection strings ([target], dotenv | export | json)
  list        List compiled-in middleware catalog (offline)
  describe    Self-discovery of CLI commands, services, options, and actions

Lifecycle, Config & Namespaces:
  start       Start middleware(s) or 'all'
  stop        Stop middleware(s) or 'all'
  restart     Restart middleware(s) or 'all' running
  config      Get or set middleware host, port, options, and enabled state
  ns, project Manage isolated namespaces (list | create | use | delete)

Inspection & Agent Shortcuts:
  inspect     Invoke any middleware Inspector action (returns JSON)
  seed        Seed realistic demo data into running middlewares
  redis       Run a Redis command (e.g. midbox redis SET k v)
  pg          Run SQL against PostgreSQL (e.g. midbox pg "SELECT 1")
  snapshot    Manage CoW data snapshots (list | create | apply | delete)
  runtime     Manage local native runtimes offline (list | status | install | import | remove)
  mail        Inspect caught SMTP emails & extract OTP (midbox mail otp)
  webhook     Inspect HTTP webhooks, wait for callbacks, replay & manage rules
  otlp        Query OpenTelemetry traces, metrics, and logs

Other:
  version     Print MidBox version (-v, --version)
  help        Show this help (-h, --help)

Global Client Flags (control-plane commands):
  --addr <host:port|url>    Control plane URL (env: MIDBOX_ADDR, default: 127.0.0.1:20480)
  --instance, -i <selector> Target another running MidBox by PID, workdir, basename, or addr (env: MIDBOX_INSTANCE)
  --pid <pid>               Target another running MidBox by PID
  --ns, --project <name>    Target namespace (env: MIDBOX_NS, default: active namespace)
  --config <path>           Path to midbox.json (env: MIDBOX_CONFIG)
  --timeout <duration>      HTTP request timeout (default 15s)
  --json                    Machine-readable JSON output (errors go to stderr as {"error":"..."})

Cross-Instance Shortcuts (no -i needed):
  midbox ps 28390                         Inspect another instance by PID, dir, basename, or addr
  midbox env 28390 --format export        Export connection strings for another instance
  midbox health 28390 --services redis    Check readiness of another instance
  midbox down 28390 [29104 ...]           Stop one or more instances directly
  midbox 28390 start redis                Prefix any control-plane command with a PID
  midbox 28390 mail otp                   Run shortcuts against a specific PID

Run 'midbox <command> --help' for command-specific flags and examples.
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

	if *enableOnly != "" {
		active := cfg.ActiveProject
		for _, svc := range splitCSV(*enableOnly) {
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
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		supervisor.Shutdown(shutdownCtx)
		return runtimeError("console server failed: %v", err)
	}

	httpShutdownCtx, httpCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_ = srv.Shutdown(httpShutdownCtx)
	httpCancel()

	supShutdownCtx, supCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer supCancel()
	supervisor.Shutdown(supShutdownCtx)
	logger.Info("midbox stopped cleanly")
	return nil
}

func printServeHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox serve [flags]

Run the MidBox control plane and embedded middlewares in the foreground.

Flags:
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG, default: ./midbox.json)
  --addr <host:port>      Override web console listen address (default: 127.0.0.1:20480)
  --data <dir>            Override root data directory
  --ns, --project <name>  Activate (or create) namespace on startup
  --enable <a,b,...>      Comma-separated middlewares to start immediately
  --no-autostart          Start only the console without auto-starting configured middlewares
  --web-dir <dir>         Serve console web assets from a local directory (dev mode)
  --pid-file <path>       Override PID file location (default: <data_dir>/midbox.pid)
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
