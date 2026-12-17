package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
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
	"github.com/leo/midbox/internal/services/rabbitmq"
	"github.com/leo/midbox/internal/services/redis"
	"github.com/leo/midbox/internal/services/s3"
	"github.com/leo/midbox/internal/services/smtp"
)

var version = "0.1.0"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version", "--version", "-v":
			fmt.Printf("midbox v%s\n", version)
			return
		case "list":
			reg := buildRegistry()
			for _, m := range reg.List() {
				fmt.Printf("%-12s port=%-5d protocol=%-10s engine=%s\n", m.Type, m.DefaultPort, m.Protocol, m.Engine)
			}
			return
		case "serve":
			os.Args = append(os.Args[:1], os.Args[2:]...)
		}
	}

	fs := flag.NewFlagSet("midbox", flag.ExitOnError)
	configPath := fs.String("config", defaultConfigPath(), "Path to midbox JSON configuration file")
	namespaceFlag := fs.String("ns", "", "Activate a specific namespace (creates it if missing) on startup")
	consoleAddr := fs.String("addr", "", "Override web console listen address (e.g. 127.0.0.1:8080)")
	dataDir := fs.String("data", "", "Override root data directory")
	enableOnly := fs.String("enable", "", "Optional comma-separated middlewares to start immediately (e.g. redis,s3,kafka,es,mongo,mqtt,smtp,rabbitmq,nats,otlp)")
	noAutoStart := fs.Bool("no-autostart", false, "Start only the console without auto-starting configured middlewares")
	webDir := fs.String("web-dir", "", "Serve console web assets from a local directory instead of embedded files (dev mode)")
	debug := fs.Bool("debug", false, "Enable debug level logging")
	_ = fs.Parse(os.Args[1:])

	logLevel := slog.LevelInfo
	if *debug {
		logLevel = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))

	cfgMgr, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load config", "err", err)
		os.Exit(1)
	}
	if *dataDir != "" {
		absData, err := filepath.Abs(*dataDir)
		if err != nil {
			logger.Error("invalid data dir", "err", err)
			os.Exit(1)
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

	registry := buildRegistry()
	supervisor := core.NewSupervisor(cfgMgr, registry, logger, version)
	logger = core.WrapLoggerWithTelemetry(logger, supervisor)

	if ns := strings.TrimSpace(*namespaceFlag); ns != "" {
		if _, exists := cfg.Projects[ns]; !exists {
			if err := supervisor.CreateProject(ns, ""); err != nil {
				logger.Error("failed to create requested namespace", "ns", ns, "err", err)
				os.Exit(1)
			}
		}
		if err := supervisor.SetActiveProject(ns); err != nil {
			logger.Error("failed to activate requested namespace", "ns", ns, "err", err)
			os.Exit(1)
		}
		cfg = cfgMgr.Snapshot()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *enableOnly != "" {
		active := cfg.ActiveProject
		for _, item := range strings.Split(*enableOnly, ",") {
			svc := strings.TrimSpace(item)
			if svc == "" {
				continue
			}
			if err := supervisor.StartService(ctx, active, svc); err != nil {
				logger.Warn("failed to start requested service", "service", svc, "err", err)
			}
		}
	} else if !*noAutoStart {
		supervisor.StartEnabled(ctx)
	}

	var srvOpts []console.ServerOption
	if *webDir != "" {
		absWeb, err := filepath.Abs(*webDir)
		if err != nil {
			logger.Error("invalid web dir", "err", err)
			os.Exit(1)
		}
		info, err := os.Stat(absWeb)
		if err != nil || !info.IsDir() {
			logger.Error("web dir does not exist or is not a directory", "path", absWeb)
			os.Exit(1)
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

	select {
	case <-ctx.Done():
		logger.Info("shutting down midbox...")
	case err := <-errCh:
		logger.Error("console server failed", "err", err)
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	supervisor.Shutdown(shutdownCtx)
	logger.Info("midbox stopped cleanly")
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
	return reg
}

func defaultConfigPath() string {
	wd, err := os.Getwd()
	if err != nil {
		return "midbox.json"
	}
	return filepath.Join(wd, "midbox.json")
}
