package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/fsutil"
)

type pidMetadata struct {
	PID        int       `json:"pid"`
	Addr       string    `json:"addr"`
	WorkDir    string    `json:"workdir,omitempty"`
	Exe        string    `json:"exe,omitempty"`
	ConfigPath string    `json:"config_path,omitempty"`
	DataDir    string    `json:"data_dir,omitempty"`
	LogFile    string    `json:"log_file,omitempty"`
	StartedAt  time.Time `json:"started_at"`
}

func currentExecutablePath() string {
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		return resolved
	}
	return exe
}

func resolveDataDir(dataFlag, configFlag string) string {
	if strings.TrimSpace(dataFlag) != "" {
		abs, err := filepath.Abs(dataFlag)
		if err == nil {
			return abs
		}
		return dataFlag
	}
	cfgPath := strings.TrimSpace(configFlag)
	if cfgPath == "" {
		cfgPath = defaultConfigPath()
	}
	absCfg, err := filepath.Abs(cfgPath)
	if err == nil {
		cfgPath = absCfg
	}
	if meta, ok := readRootConfig(cfgPath); ok && strings.TrimSpace(meta.DataDir) != "" {
		dir := strings.TrimSpace(meta.DataDir)
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(filepath.Dir(cfgPath), dir)
		}
		return filepath.Clean(dir)
	}
	return filepath.Join(filepath.Dir(cfgPath), "data")
}

func resolvePIDFile(pidFlag, dataFlag, configFlag string) string {
	if strings.TrimSpace(pidFlag) != "" {
		abs, err := filepath.Abs(pidFlag)
		if err == nil {
			return abs
		}
		return pidFlag
	}
	return filepath.Join(resolveDataDir(dataFlag, configFlag), "midbox.pid")
}

func writePIDFileAtomic(path string, meta pidMetadata) error {
	return fsutil.WriteJSONAtomic(path, meta, 0o644)
}

func readPIDFile(path string) (pidMetadata, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return pidMetadata{}, err
	}
	var meta pidMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		return pidMetadata{}, fmt.Errorf("parse pid file %s: %w", path, err)
	}
	return meta, nil
}

func removePIDFileIfMatches(path string, pid int) {
	meta, err := readPIDFile(path)
	if err != nil {
		return
	}
	if meta.PID == pid {
		_ = os.Remove(path)
	}
}

// registerServePIDFile records the running `midbox serve` PID unless another live MidBox process owns the file.
// Returns (cleanupFn, ownsPIDFile, effectiveLogFile). The cleanup removes the PID file on graceful exit
// if it still belongs to this process.
func registerServePIDFile(pidFile string, meta pidMetadata) (func(), bool, string) {
	if strings.TrimSpace(pidFile) == "" {
		return func() {}, false, meta.LogFile
	}
	selfPID := os.Getpid()
	meta.PID = selfPID
	if meta.Exe == "" {
		meta.Exe = currentExecutablePath()
	}
	if meta.WorkDir == "" {
		meta.WorkDir = currentWorkDir()
	}
	if meta.StartedAt.IsZero() {
		meta.StartedAt = time.Now().UTC()
	}
	if existing, err := readPIDFile(pidFile); err == nil {
		if existing.PID > 0 && existing.PID != selfPID && processAlive(existing.PID) && processIsMidbox(existing.PID, existing) {
			return func() {}, false, meta.LogFile
		}
		if existing.PID == selfPID && meta.LogFile == "" && existing.LogFile != "" {
			meta.LogFile = existing.LogFile
		}
	}
	if err := writePIDFileAtomic(pidFile, meta); err != nil {
		return func() {}, false, meta.LogFile
	}
	return func() {
		removePIDFileIfMatches(pidFile, selfPID)
	}, true, meta.LogFile
}

func tailFile(path string, maxLines int) string {
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 {
		return ""
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n")
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	return strings.Join(lines, "\n")
}

func cmdUp(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	configPath := fs.String("config", defaultConfigPath(), "Path to midbox JSON configuration file")
	nsFlag := fs.String("ns", "", "Activate/create namespace on startup")
	projectFlag := fs.String("project", "", "Alias for --ns")
	addrFlag := fs.String("addr", "", "Override web console listen address (e.g. 127.0.0.1:20480)")
	dataDir := fs.String("data", "", "Override root data directory")
	enableOnly := fs.String("enable", "", "Comma-separated middlewares to start immediately")
	noAutoStart := fs.Bool("no-autostart", false, "Start only the control plane without auto-starting configured middlewares")
	webDir := fs.String("web-dir", "", "Serve console web assets from a local directory")
	debug := fs.Bool("debug", false, "Enable debug level logging")
	waitDur := fs.Duration("wait", 10*time.Second, "Maximum duration to wait for health readiness")
	logFileFlag := fs.String("log-file", "", "Daemon log file path (default: <data_dir>/midbox.log)")
	pidFileFlag := fs.String("pid-file", "", "PID metadata file path (default: <data_dir>/midbox.pid)")
	ephemeralFlag := fs.Bool("ephemeral", false, "Run in an isolated temp workspace that auto-cleans on shutdown")
	ownerPIDFlag := fs.Int("owner-pid", 0, "Shut down cleanly when the specified owner process exits")
	manifestFlag := fs.String("manifest", "", "Optional path to midbox.yaml profile manifest to apply after startup")
	profileFlag := fs.String("profile", "", "Profile name to apply from --manifest")
	skipInitFlag := fs.Bool("skip-init", false, "Skip init commands and snapshot capture when applying --profile/--manifest")
	jsonOut := fs.Bool("json", false, "Emit JSON output")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printUpHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}
	if len(pos) > 0 {
		return usageError("unexpected arguments: %s", strings.Join(pos, " "))
	}

	var configSet, dataSet, pidFileSet, addrSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "config":
			configSet = true
		case "data":
			dataSet = true
		case "pid-file":
			pidFileSet = true
		case "addr":
			addrSet = true
		}
	})
	if *ownerPIDFlag < 0 {
		return usageError("invalid --owner-pid %d (must be >= 0)", *ownerPIDFlag)
	}
	if *ephemeralFlag && (configSet || dataSet || pidFileSet) {
		return usageError("cannot combine --ephemeral with --config, --data, or --pid-file")
	}

	resolvedManifestPath := ""
	if strings.TrimSpace(*manifestFlag) != "" || strings.TrimSpace(*profileFlag) != "" {
		resolvedManifestPath = strings.TrimSpace(*manifestFlag)
		if resolvedManifestPath == "" {
			resolvedManifestPath = discoverDefaultManifestPath()
		}
		if resolvedManifestPath == "" {
			return usageError("no manifest found for --profile %q (pass --manifest <path>)", *profileFlag)
		}
	}

	targetNS := strings.TrimSpace(*nsFlag)
	if targetNS == "" {
		targetNS = strings.TrimSpace(*projectFlag)
	}

	var (
		absConfig       string
		resolvedData    string
		pidFile         string
		logFile         string
		effectiveAddr   string
		cleanupDir      string
		effectiveNoAuto = *noAutoStart
	)
	if *ephemeralFlag {
		ws, err := prepareEphemeralWorkspace(*addrFlag)
		if err != nil {
			return runtimeError("%v", err)
		}
		absConfig = ws.ConfigPath
		resolvedData = ws.DataDir
		pidFile = ws.PIDFile
		logFile = ws.LogFile
		if strings.TrimSpace(*logFileFlag) != "" {
			if absLog, err := filepath.Abs(*logFileFlag); err == nil {
				logFile = absLog
			} else {
				logFile = *logFileFlag
			}
		}
		effectiveAddr = ws.Addr
		cleanupDir = ws.RootDir
		effectiveNoAuto = true
	} else {
		absConfig, err = filepath.Abs(*configPath)
		if err != nil {
			return runtimeError("resolve config path: %v", err)
		}
		resolvedData = resolveDataDir(*dataDir, absConfig)
		pidFile = resolvePIDFile(*pidFileFlag, *dataDir, absConfig)
		logFile = strings.TrimSpace(*logFileFlag)
		if logFile == "" {
			logFile = filepath.Join(resolvedData, "midbox.log")
		} else if absLog, err := filepath.Abs(logFile); err == nil {
			logFile = absLog
		}
		if addrSet {
			effectiveAddr = *addrFlag
		}
	}

	var (
		cleanupEphemeralOnErr = *ephemeralFlag && isSafeEphemeralCleanupDir(cleanupDir)
		spawnedPID            int
		spawnedMeta           pidMetadata
		spawnedPIDFile        string
	)
	defer func() {
		if !cleanupEphemeralOnErr {
			return
		}
		if spawnedPID > 0 {
			_, _ = stopMidboxProcess(spawnedPID, spawnedMeta, spawnedPIDFile, 5*time.Second, true)
		}
		if isSafeEphemeralCleanupDir(cleanupDir) {
			_ = os.RemoveAll(cleanupDir)
		}
	}()

	baseURL, displayAddr := resolveConsoleAddr(effectiveAddr, absConfig)
	probeClient := newAPIClient(baseURL, displayAddr, 2*time.Second)

	// 1. Reuse already-running healthy MidBox on target addr instead of failing with address-in-use.
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	alreadyHealthy := !*ephemeralFlag && probeClient.Health(probeCtx) == nil
	cancelProbe()

	if alreadyHealthy {
		api := newAPIClient(baseURL, displayAddr, 15*time.Second)
		ctx := context.Background()
		enableSvcs := splitCSV(*enableOnly)

		if targetNS != "" {
			projs, err := api.ListProjects(ctx)
			if err != nil {
				return runtimeError("list namespaces on running midbox: %v", err)
			}
			exists := false
			for _, p := range projs.Projects {
				if p.Name == targetNS {
					exists = true
					break
				}
			}
			if !exists {
				if _, err := api.CreateProject(ctx, targetNS, "", enableSvcs, true); err != nil {
					return runtimeError("create namespace %q: %v", targetNS, err)
				}
			} else {
				if _, err := api.ActivateProject(ctx, targetNS); err != nil {
					return runtimeError("activate namespace %q: %v", targetNS, err)
				}
			}
		}

		for _, svc := range enableSvcs {
			if _, err := api.StartService(ctx, targetNS, svc); err != nil {
				return runtimeError("start service %q: %v", svc, err)
			}
		}

		pid := 0
		reportedLog := ""
		reportedPIDFile := ""
		if meta, err := readPIDFile(pidFile); err == nil && processAlive(meta.PID) && processIsMidbox(meta.PID, meta) {
			_, metaDisp := normalizeBaseURL(meta.Addr)
			if metaDisp == displayAddr {
				pid = meta.PID
				reportedPIDFile = pidFile
				if meta.LogFile != "" {
					reportedLog = meta.LogFile
				}
			}
		}
		return printUpResult(ctx, api, streams, *jsonOut, pid, displayAddr, baseURL, reportedLog, reportedPIDFile, true, targetNS)
	}

	// 2. Check existing PID file ownership before spawning:
	//    - If another live MidBox owns pidFile, do not clobber it.
	//    - If stale (dead or recycled unrelated PID), clean it up before spawn to avoid races.
	ownsPIDFile := true
	if existing, err := readPIDFile(pidFile); err == nil {
		if processAlive(existing.PID) && processIsMidbox(existing.PID, existing) {
			ownsPIDFile = false
		} else {
			removePIDFileIfMatches(pidFile, existing.PID)
		}
	}

	// 3. Spawn detached `midbox serve` child process.
	exe, err := os.Executable()
	if err != nil {
		return runtimeError("locate midbox binary: %v", err)
	}
	resolvedExe := currentExecutablePath()
	if resolvedExe == "" {
		resolvedExe = exe
	}
	if err := os.MkdirAll(filepath.Dir(logFile), 0o755); err != nil {
		return runtimeError("create log dir: %v", err)
	}
	if ownsPIDFile {
		if err := os.MkdirAll(filepath.Dir(pidFile), 0o755); err != nil {
			return runtimeError("create pid dir: %v", err)
		}
	}

	logF, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return runtimeError("open log file %s: %v", logFile, err)
	}

	serveArgs := []string{"serve", "--config", absConfig}
	if ownsPIDFile {
		serveArgs = append(serveArgs, "--pid-file", pidFile)
	}
	listenAddr := strings.TrimSpace(effectiveAddr)
	if listenAddr == "" {
		listenAddr = strings.TrimSpace(os.Getenv("MIDBOX_ADDR"))
	}
	if listenAddr != "" {
		serveArgs = append(serveArgs, "--addr", stripURLScheme(listenAddr))
	}
	if *dataDir != "" || *ephemeralFlag {
		serveArgs = append(serveArgs, "--data", resolvedData)
	}
	if targetNS != "" {
		serveArgs = append(serveArgs, "--ns", targetNS)
	}
	if *enableOnly != "" {
		serveArgs = append(serveArgs, "--enable", *enableOnly)
	}
	if effectiveNoAuto {
		serveArgs = append(serveArgs, "--no-autostart")
	}
	if *ownerPIDFlag > 0 {
		serveArgs = append(serveArgs, "--owner-pid", fmt.Sprintf("%d", *ownerPIDFlag))
	}
	if cleanupDir != "" {
		serveArgs = append(serveArgs, "--cleanup-dir", cleanupDir)
	}
	if *webDir != "" {
		serveArgs = append(serveArgs, "--web-dir", *webDir)
	}
	if *debug {
		serveArgs = append(serveArgs, "--debug")
	}

	cmd := exec.Command(exe, serveArgs...)
	cmd.Stdout = logF
	cmd.Stderr = logF
	cmd.Stdin = nil
	cmd.Env = append(os.Environ(), "MIDBOX_LOG_FILE="+logFile)
	configureDetachedCmd(cmd)

	if err := cmd.Start(); err != nil {
		_ = logF.Close()
		return runtimeError("spawn midbox daemon: %v", err)
	}
	_ = logF.Close()

	childPID := cmd.Process.Pid
	reportedPIDFile := ""
	spawnedMeta = pidMetadata{
		PID:        childPID,
		Addr:       displayAddr,
		WorkDir:    currentWorkDir(),
		Exe:        resolvedExe,
		ConfigPath: absConfig,
		DataDir:    resolvedData,
		LogFile:    logFile,
		StartedAt:  time.Now().UTC(),
	}
	spawnedPID = childPID
	if ownsPIDFile {
		reportedPIDFile = pidFile
		spawnedPIDFile = pidFile
		_ = writePIDFileAtomic(pidFile, spawnedMeta)
	}

	exitCh := make(chan error, 1)
	go func() {
		exitCh <- cmd.Wait()
	}()

	waitLimit := *waitDur
	if waitLimit <= 0 {
		waitLimit = 10 * time.Second
	}
	deadline := time.Now().Add(waitLimit)
	ticker := time.NewTicker(80 * time.Millisecond)
	defer ticker.Stop()

	for {
		checkCtx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		err := probeClient.Health(checkCtx)
		cancel()
		if err == nil {
			// Detach from child wait goroutine; child lives independently.
			api := newAPIClient(baseURL, displayAddr, 15*time.Second)
			if resolvedManifestPath != "" {
				if _, err := applyProfile(context.Background(), api, resolvedManifestPath, *profileFlag, targetNS, waitLimit, *skipInitFlag, streams); err != nil {
					return runtimeError("%v", err)
				}
			}
			if err := printUpResultWithMeta(context.Background(), api, streams, *jsonOut, childPID, displayAddr, baseURL, logFile, reportedPIDFile, false, targetNS, *ephemeralFlag, absConfig, resolvedData, *ownerPIDFlag); err != nil {
				return err
			}
			cleanupEphemeralOnErr = false
			return nil
		}

		select {
		case waitErr := <-exitCh:
			if ownsPIDFile {
				removePIDFileIfMatches(pidFile, childPID)
			}
			tail := tailFile(logFile, 30)
			if tail != "" {
				return runtimeError("midbox exited before becoming ready (%v)\n--- log tail (%s) ---\n%s", waitErr, logFile, tail)
			}
			return runtimeError("midbox exited before becoming ready (%v); see %s", waitErr, logFile)
		case <-ticker.C:
			if time.Now().After(deadline) {
				tail := tailFile(logFile, 20)
				if tail != "" {
					return runtimeError("timed out after %s waiting for %s/api/health\n--- log tail (%s) ---\n%s", waitLimit, baseURL, logFile, tail)
				}
				return runtimeError("timed out after %s waiting for %s/api/health (log: %s)", waitLimit, baseURL, logFile)
			}
		}
	}
}

type upResult struct {
	PID            int                    `json:"pid"`
	Addr           string                 `json:"addr"`
	ConsoleURL     string                 `json:"console_url"`
	LogFile        string                 `json:"log_file"`
	PIDFile        string                 `json:"pid_file"`
	ConfigPath     string                 `json:"config_path,omitempty"`
	DataDir        string                 `json:"data_dir,omitempty"`
	Ephemeral      bool                   `json:"ephemeral,omitempty"`
	OwnerPID       int                    `json:"owner_pid,omitempty"`
	AlreadyRunning bool                   `json:"already_running"`
	ActiveProject  string                 `json:"active_project"`
	Services       []core.ServiceSnapshot `json:"services"`
}

func printUpResult(ctx context.Context, api *apiClient, streams ioStreams, jsonOut bool, pid int, addr, consoleURL, logFile, pidFile string, alreadyRunning bool, ns string) error {
	return printUpResultWithMeta(ctx, api, streams, jsonOut, pid, addr, consoleURL, logFile, pidFile, alreadyRunning, ns, false, "", "", 0)
}

func printUpResultWithMeta(ctx context.Context, api *apiClient, streams ioStreams, jsonOut bool, pid int, addr, consoleURL, logFile, pidFile string, alreadyRunning bool, ns string, ephemeral bool, configPath, dataDir string, ownerPID int) error {
	ov, err := api.Overview(ctx)
	if err != nil {
		return runtimeError("fetch overview after startup: %v", err)
	}
	targetNS := ns
	if targetNS == "" {
		targetNS = ov.ActiveProject
	}
	svcResp, err := api.ListServices(ctx, targetNS)
	if err != nil {
		return runtimeError("fetch services after startup: %v", err)
	}

	res := upResult{
		PID:            pid,
		Addr:           addr,
		ConsoleURL:     consoleURL,
		LogFile:        logFile,
		PIDFile:        pidFile,
		ConfigPath:     configPath,
		DataDir:        dataDir,
		Ephemeral:      ephemeral,
		OwnerPID:       ownerPID,
		AlreadyRunning: alreadyRunning,
		ActiveProject:  ov.ActiveProject,
		Services:       svcResp.Services,
	}
	if jsonOut {
		return writePrettyJSON(streams.out, res)
	}

	var runningNames []string
	for _, s := range svcResp.Services {
		if s.State == core.StateRunning {
			runningNames = append(runningNames, fmt.Sprintf("%s(:%d)", s.Meta.Type, s.Port))
		}
	}
	stateWord := "started"
	if alreadyRunning {
		stateWord = "already running"
	}
	pidStr := ""
	if pid > 0 {
		pidStr = fmt.Sprintf(" pid=%d", pid)
	}
	_, _ = fmt.Fprintf(streams.out, "midbox %s%s console=%s ns=%s\n", stateWord, pidStr, consoleURL, ov.ActiveProject)
	if len(runningNames) > 0 {
		_, _ = fmt.Fprintf(streams.out, "running: %s\n", strings.Join(runningNames, ", "))
	} else {
		_, _ = fmt.Fprintf(streams.out, "running: (none)\n")
	}
	_, _ = fmt.Fprintf(streams.out, "log=%s pid_file=%s\n", logFile, pidFile)
	return nil
}

func printUpHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox up [flags]

Start MidBox in the background as a detached daemon and wait until healthy.
If a healthy MidBox is already running at --addr, ensures --ns / --enable cleanly.

Flags:
  --addr <host:port>      Override console listen address (default from config or 127.0.0.1:20480)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG / MIDBOX_HOME, default: ./.midbox/midbox.json)
  --data <dir>            Override root data directory
  --ns, --project <name>  Activate or create namespace on startup
  --enable <a,b,...>      Comma-separated middlewares to start immediately
  --no-autostart          Start only the control plane without auto-starting middlewares
  --web-dir <dir>         Serve console web assets from disk (dev mode)
  --debug                 Enable debug logging
  --wait <duration>       Wait timeout for /api/health (default 10s)
  --log-file <path>       Daemon log file (default <data_dir>/midbox.log)
  --pid-file <path>       PID metadata file (default <data_dir>/midbox.pid)
  --ephemeral             Start in an isolated temp workspace (auto-free port, auto-cleanup on exit)
  --owner-pid <pid>       Shut down cleanly when the specified owner process exits
  --manifest <path>       Apply a declarative midbox.yaml manifest after startup
  --profile <name>        Profile name to apply from --manifest
  --skip-init             Skip init commands when applying --manifest/--profile
  --json                  Emit JSON output
`)
}
