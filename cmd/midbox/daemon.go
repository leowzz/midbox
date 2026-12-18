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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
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
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create pid dir: %w", err)
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp := fmt.Sprintf("%s.%d.tmp", path, os.Getpid())
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write pid file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename pid file: %w", err)
	}
	return nil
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
	addrFlag := fs.String("addr", "", "Override web console listen address (e.g. 127.0.0.1:8080)")
	dataDir := fs.String("data", "", "Override root data directory")
	enableOnly := fs.String("enable", "", "Comma-separated middlewares to start immediately")
	noAutoStart := fs.Bool("no-autostart", false, "Start only the control plane without auto-starting configured middlewares")
	webDir := fs.String("web-dir", "", "Serve console web assets from a local directory")
	debug := fs.Bool("debug", false, "Enable debug level logging")
	waitDur := fs.Duration("wait", 10*time.Second, "Maximum duration to wait for health readiness")
	logFileFlag := fs.String("log-file", "", "Daemon log file path (default: <data_dir>/midbox.log)")
	pidFileFlag := fs.String("pid-file", "", "PID metadata file path (default: <data_dir>/midbox.pid)")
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

	targetNS := strings.TrimSpace(*nsFlag)
	if targetNS == "" {
		targetNS = strings.TrimSpace(*projectFlag)
	}

	absConfig, err := filepath.Abs(*configPath)
	if err != nil {
		return runtimeError("resolve config path: %v", err)
	}
	resolvedData := resolveDataDir(*dataDir, absConfig)
	pidFile := resolvePIDFile(*pidFileFlag, *dataDir, absConfig)
	logFile := strings.TrimSpace(*logFileFlag)
	if logFile == "" {
		logFile = filepath.Join(resolvedData, "midbox.log")
	} else if absLog, err := filepath.Abs(logFile); err == nil {
		logFile = absLog
	}

	baseURL, displayAddr := resolveConsoleAddr(*addrFlag, absConfig)
	probeClient := newAPIClient(baseURL, displayAddr, 2*time.Second)

	// 1. Reuse already-running healthy MidBox on target addr instead of failing with address-in-use.
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	alreadyHealthy := probeClient.Health(probeCtx) == nil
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
	listenAddr := strings.TrimSpace(*addrFlag)
	if listenAddr == "" {
		listenAddr = strings.TrimSpace(os.Getenv("MIDBOX_ADDR"))
	}
	if listenAddr != "" {
		serveArgs = append(serveArgs, "--addr", stripURLScheme(listenAddr))
	}
	if *dataDir != "" {
		serveArgs = append(serveArgs, "--data", resolvedData)
	}
	if targetNS != "" {
		serveArgs = append(serveArgs, "--ns", targetNS)
	}
	if *enableOnly != "" {
		serveArgs = append(serveArgs, "--enable", *enableOnly)
	}
	if *noAutoStart {
		serveArgs = append(serveArgs, "--no-autostart")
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
	if ownsPIDFile {
		reportedPIDFile = pidFile
		_ = writePIDFileAtomic(pidFile, pidMetadata{
			PID:        childPID,
			Addr:       displayAddr,
			WorkDir:    currentWorkDir(),
			Exe:        resolvedExe,
			ConfigPath: absConfig,
			DataDir:    resolvedData,
			LogFile:    logFile,
			StartedAt:  time.Now().UTC(),
		})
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
			return printUpResult(context.Background(), api, streams, *jsonOut, childPID, displayAddr, baseURL, logFile, reportedPIDFile, false, targetNS)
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
	AlreadyRunning bool                   `json:"already_running"`
	ActiveProject  string                 `json:"active_project"`
	Services       []core.ServiceSnapshot `json:"services"`
}

func printUpResult(ctx context.Context, api *apiClient, streams ioStreams, jsonOut bool, pid int, addr, consoleURL, logFile, pidFile string, alreadyRunning bool, ns string) error {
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

func stopMidboxProcess(pid int, meta pidMetadata, pidFile string, waitLimit time.Duration, force bool) (stopped bool, err error) {
	if waitLimit <= 0 {
		waitLimit = 10 * time.Second
	}
	if !processAlive(pid) || !processIsMidbox(pid, meta) {
		if pidFile != "" {
			removePIDFileIfMatches(pidFile, pid)
		}
		removeInstanceRecordIfMatches(pid)
		return false, nil
	}

	if err := signalStop(pid); err != nil {
		return false, fmt.Errorf("stop midbox pid %d: %w", pid, err)
	}

	deadline := time.Now().Add(waitLimit)
	for processAlive(pid) && processIsMidbox(pid, meta) {
		if time.Now().After(deadline) {
			if force {
				_ = signalForceKill(pid)
				forceDeadline := time.Now().Add(2 * time.Second)
				for processAlive(pid) && processIsMidbox(pid, meta) && time.Now().Before(forceDeadline) {
					time.Sleep(50 * time.Millisecond)
				}
				if !processAlive(pid) || !processIsMidbox(pid, meta) {
					break
				}
			}
			return false, fmt.Errorf("timed out after %s waiting for midbox pid %d to exit", waitLimit, pid)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if pidFile != "" {
		removePIDFileIfMatches(pidFile, pid)
	}
	removeInstanceRecordIfMatches(pid)
	return true, nil
}

func cmdDown(args []string, streams ioStreams) error {
	fs := flag.NewFlagSet("down", flag.ContinueOnError)
	pidFileFlag := fs.String("pid-file", "", "PID metadata file path (default: <data_dir>/midbox.pid)")
	configPath := fs.String("config", defaultConfigPath(), "Path to midbox JSON configuration file")
	dataDir := fs.String("data", "", "Override root data directory")
	var instanceFlag string
	fs.StringVar(&instanceFlag, "instance", "", "Target MidBox instance by PID, workdir, basename, or addr")
	fs.StringVar(&instanceFlag, "i", "", "Alias for --instance")
	var pidFlag int
	fs.Var(&pidFlagValue{target: &pidFlag}, "pid", "Target MidBox instance by PID")
	var allFlag bool
	fs.BoolVar(&allFlag, "all", false, "Stop all running MidBox instances on this machine")
	fs.BoolVar(&allFlag, "a", false, "Alias for --all")
	timeout := fs.Duration("timeout", 10*time.Second, "Maximum time to wait for graceful shutdown")
	force := fs.Bool("force", false, "Send SIGKILL if process does not exit within --timeout")
	jsonOut := fs.Bool("json", false, "Emit JSON output")

	pos, err := parseInterspersedFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printDownHelp(streams.out)
		return nil
	}
	if err != nil {
		return usageError("%v", err)
	}

	var pidSet, instanceSet, pidFileSet, dataSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "pid":
			pidSet = true
		case "instance", "i":
			instanceSet = true
		case "pid-file":
			pidFileSet = true
		case "data":
			dataSet = true
		}
	})

	instanceSelector := strings.TrimSpace(instanceFlag)
	if pidSet && pidFlag <= 0 {
		return usageError("invalid --pid %d (must be positive)", pidFlag)
	}
	if instanceSet && instanceSelector == "" {
		return usageError("invalid empty --instance selector")
	}
	if pidSet && instanceSet {
		return usageError("cannot specify both --pid and --instance")
	}
	if allFlag && (pidSet || instanceSet) {
		return usageError("cannot combine --all with --instance/--pid")
	}
	if allFlag && pidFileSet {
		return usageError("cannot combine --all with --pid-file")
	}
	if (pidSet || instanceSet) && pidFileSet {
		return usageError("cannot combine --pid-file with --instance/--pid")
	}
	if len(pos) > 0 {
		if allFlag {
			return usageError("cannot combine positional targets with --all")
		}
		if pidSet || instanceSet {
			return usageError("cannot combine positional targets with --instance/--pid")
		}
		if pidFileSet {
			return usageError("cannot combine positional targets with --pid-file")
		}
		for _, target := range pos {
			if strings.TrimSpace(target) == "" {
				return usageError("invalid empty instance target")
			}
		}
	}

	waitLimit := *timeout
	if waitLimit <= 0 {
		waitLimit = 10 * time.Second
	}

	// Mode 1: `midbox down --all` / `-a` stops every discovered live MidBox instance.
	if allFlag {
		return cmdDownAll(streams, waitLimit, *force, *jsonOut)
	}

	// Mode 1b: `midbox down <target1> <target2> ...` stops multiple targets cleanly.
	if len(pos) > 1 {
		return cmdDownTargets(pos, streams, waitLimit, *force, *jsonOut)
	}
	if len(pos) == 1 {
		instanceSelector = strings.TrimSpace(pos[0])
		instanceSet = true
	}

	// Mode 2: `midbox down <target>` / `-i <selector>` / `--pid <pid>` (or MIDBOX_INSTANCE when no local overrides passed).
	if !instanceSet && !pidSet && !pidFileSet && !dataSet {
		if envInst := strings.TrimSpace(os.Getenv("MIDBOX_INSTANCE")); envInst != "" {
			instanceSelector = envInst
			instanceSet = true
		}
	}
	if pidSet || instanceSet {
		inst, _, err := resolveInstanceSelector(context.Background(), instanceSelector, pidFlag, false)
		if err != nil {
			return runtimeError("%v", err)
		}
		meta := pidMetadata{PID: inst.PID, Addr: inst.Addr, WorkDir: inst.WorkDir, Exe: inst.exe}
		stopped, err := stopMidboxProcess(inst.PID, meta, inst.PIDFile, waitLimit, *force)
		if err != nil {
			return runtimeError("%v", err)
		}
		if !stopped {
			if *jsonOut {
				return writePrettyJSON(streams.out, map[string]any{
					"status":   "not_running",
					"stopped":  false,
					"pid":      inst.PID,
					"addr":     inst.Addr,
					"workdir":  inst.WorkDir,
					"pid_file": inst.PIDFile,
				})
			}
			_, _ = fmt.Fprintf(streams.out, "midbox pid=%d is no longer running\n", inst.PID)
			return nil
		}
		if *jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"status":   "stopped",
				"stopped":  true,
				"pid":      inst.PID,
				"addr":     inst.Addr,
				"workdir":  inst.WorkDir,
				"pid_file": inst.PIDFile,
			})
		}
		_, _ = fmt.Fprintf(streams.out, "midbox stopped (pid=%d, addr=%s, workdir=%s)\n", inst.PID, inst.Addr, inst.WorkDir)
		return nil
	}

	// Mode 3: Default local PID file shutdown (backwards-compatible).
	pidFile := resolvePIDFile(*pidFileFlag, *dataDir, *configPath)
	meta, err := readPIDFile(pidFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if *jsonOut {
				return writePrettyJSON(streams.out, map[string]any{
					"status":   "not_running",
					"stopped":  false,
					"pid_file": pidFile,
				})
			}
			_, _ = fmt.Fprintf(streams.out, "midbox is not running (no pid file at %s)\n", pidFile)
			return nil
		}
		return runtimeError("read pid file %s: %v", pidFile, err)
	}

	if !processAlive(meta.PID) || !processIsMidbox(meta.PID, meta) {
		removePIDFileIfMatches(pidFile, meta.PID)
		removeInstanceRecordIfMatches(meta.PID)
		if *jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"status":            "not_running",
				"stopped":           false,
				"stale_pid_removed": true,
				"pid":               meta.PID,
				"pid_file":          pidFile,
			})
		}
		_, _ = fmt.Fprintf(streams.out, "midbox is not running (removed stale pid file for pid=%d)\n", meta.PID)
		return nil
	}

	if _, err := stopMidboxProcess(meta.PID, meta, pidFile, waitLimit, *force); err != nil {
		return runtimeError("%v", err)
	}

	if *jsonOut {
		return writePrettyJSON(streams.out, map[string]any{
			"status":   "stopped",
			"stopped":  true,
			"pid":      meta.PID,
			"addr":     meta.Addr,
			"pid_file": pidFile,
		})
	}
	_, _ = fmt.Fprintf(streams.out, "midbox stopped (pid=%d)\n", meta.PID)
	return nil
}

func cmdDownTargets(targets []string, streams ioStreams, waitLimit time.Duration, force bool, jsonOut bool) error {
	instances := discoverGlobalInstances(context.Background())

	type resolvedTarget struct {
		selector string
		inst     discoveredInstance
	}
	var toStop []resolvedTarget
	seenPID := make(map[int]bool, len(targets))
	failedList := make([]map[string]any, 0)
	var errMsgs []string

	for _, rawTarget := range targets {
		sel := strings.TrimSpace(rawTarget)
		inst, _, err := matchInstanceSelector(instances, sel, 0, false)
		if err != nil {
			failedList = append(failedList, map[string]any{
				"target": sel,
				"error":  err.Error(),
			})
			errMsgs = append(errMsgs, fmt.Sprintf("%s: %v", sel, err))
			continue
		}
		if seenPID[inst.PID] {
			continue
		}
		seenPID[inst.PID] = true
		toStop = append(toStop, resolvedTarget{selector: sel, inst: inst})
	}

	type stopOutcome struct {
		target  resolvedTarget
		stopped bool
		err     error
	}
	outcomes := make([]stopOutcome, len(toStop))
	var wg sync.WaitGroup
	for i, rt := range toStop {
		wg.Add(1)
		go func(idx int, item resolvedTarget) {
			defer wg.Done()
			meta := pidMetadata{PID: item.inst.PID, Addr: item.inst.Addr, WorkDir: item.inst.WorkDir, Exe: item.inst.exe}
			stopped, err := stopMidboxProcess(item.inst.PID, meta, item.inst.PIDFile, waitLimit, force)
			outcomes[idx] = stopOutcome{target: item, stopped: stopped, err: err}
		}(i, rt)
	}
	wg.Wait()

	stoppedList := make([]map[string]any, 0, len(outcomes))
	for _, o := range outcomes {
		if o.err != nil {
			failedList = append(failedList, map[string]any{
				"target":  o.target.selector,
				"pid":     o.target.inst.PID,
				"addr":    o.target.inst.Addr,
				"workdir": o.target.inst.WorkDir,
				"error":   o.err.Error(),
			})
			errMsgs = append(errMsgs, fmt.Sprintf("pid=%d: %v", o.target.inst.PID, o.err))
			continue
		}
		if o.stopped {
			stoppedList = append(stoppedList, map[string]any{
				"pid":      o.target.inst.PID,
				"addr":     o.target.inst.Addr,
				"workdir":  o.target.inst.WorkDir,
				"pid_file": o.target.inst.PIDFile,
			})
		}
	}

	if jsonOut {
		if err := writePrettyJSON(streams.out, map[string]any{
			"stopped": stoppedList,
			"failed":  failedList,
		}); err != nil {
			return runtimeError("encode down output: %v", err)
		}
		if len(failedList) > 0 {
			return runtimeError("failed to stop %d MidBox target(s): %s", len(failedList), strings.Join(errMsgs, "; "))
		}
		return nil
	}

	for _, s := range stoppedList {
		_, _ = fmt.Fprintf(streams.out, "stopped midbox pid=%v addr=%v workdir=%v\n", s["pid"], s["addr"], s["workdir"])
	}
	if len(failedList) > 0 {
		return runtimeError("failed to stop %d MidBox target(s): %s", len(failedList), strings.Join(errMsgs, "; "))
	}
	if len(stoppedList) == 0 {
		_, _ = fmt.Fprintln(streams.out, "No running MidBox instances stopped.")
	} else {
		_, _ = fmt.Fprintf(streams.out, "stopped %d MidBox instance(s)\n", len(stoppedList))
	}
	return nil
}

func cmdDownAll(streams ioStreams, waitLimit time.Duration, force bool, jsonOut bool) error {
	instances := discoverGlobalInstances(context.Background())
	if len(instances) == 0 {
		if jsonOut {
			return writePrettyJSON(streams.out, map[string]any{
				"stopped": []map[string]any{},
				"failed":  []map[string]any{},
			})
		}
		_, _ = fmt.Fprintln(streams.out, "No running MidBox instances found.")
		return nil
	}

	type stopOutcome struct {
		inst    discoveredInstance
		stopped bool
		err     error
	}
	outcomes := make([]stopOutcome, len(instances))
	var wg sync.WaitGroup
	for i, inst := range instances {
		wg.Add(1)
		go func(idx int, target discoveredInstance) {
			defer wg.Done()
			meta := pidMetadata{PID: target.PID, Addr: target.Addr, WorkDir: target.WorkDir, Exe: target.exe}
			stopped, err := stopMidboxProcess(target.PID, meta, target.PIDFile, waitLimit, force)
			outcomes[idx] = stopOutcome{inst: target, stopped: stopped, err: err}
		}(i, inst)
	}
	wg.Wait()

	sort.Slice(outcomes, func(i, j int) bool {
		return outcomes[i].inst.PID < outcomes[j].inst.PID
	})

	stoppedList := make([]map[string]any, 0, len(outcomes))
	failedList := make([]map[string]any, 0)
	var errMsgs []string
	for _, o := range outcomes {
		if o.err != nil {
			failedList = append(failedList, map[string]any{
				"pid":     o.inst.PID,
				"addr":    o.inst.Addr,
				"workdir": o.inst.WorkDir,
				"error":   o.err.Error(),
			})
			errMsgs = append(errMsgs, fmt.Sprintf("pid=%d: %v", o.inst.PID, o.err))
			continue
		}
		if o.stopped {
			stoppedList = append(stoppedList, map[string]any{
				"pid":      o.inst.PID,
				"addr":     o.inst.Addr,
				"workdir":  o.inst.WorkDir,
				"pid_file": o.inst.PIDFile,
			})
		}
	}

	if jsonOut {
		if len(failedList) > 0 {
			return runtimeError("failed to stop %d MidBox instance(s): %s", len(failedList), strings.Join(errMsgs, "; "))
		}
		return writePrettyJSON(streams.out, map[string]any{
			"stopped": stoppedList,
			"failed":  failedList,
		})
	}

	for _, s := range stoppedList {
		_, _ = fmt.Fprintf(streams.out, "stopped midbox pid=%v addr=%v workdir=%v\n", s["pid"], s["addr"], s["workdir"])
	}
	if len(failedList) > 0 {
		return runtimeError("failed to stop %d MidBox instance(s): %s", len(failedList), strings.Join(errMsgs, "; "))
	}
	if len(stoppedList) == 0 {
		_, _ = fmt.Fprintln(streams.out, "No running MidBox instances found.")
	} else {
		_, _ = fmt.Fprintf(streams.out, "stopped %d MidBox instance(s)\n", len(stoppedList))
	}
	return nil
}

func printUpHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox up [flags]

Start MidBox in the background as a detached daemon and wait until healthy.
If a healthy MidBox is already running at --addr, ensures --ns / --enable cleanly.

Flags:
  --addr <host:port>      Override console listen address (default from config or 127.0.0.1:8080)
  --config <path>         Path to midbox.json (env: MIDBOX_CONFIG)
  --data <dir>            Override root data directory
  --ns, --project <name>  Activate or create namespace on startup
  --enable <a,b,...>      Comma-separated middlewares to start immediately
  --no-autostart          Start only the control plane without auto-starting middlewares
  --web-dir <dir>         Serve console web assets from disk (dev mode)
  --debug                 Enable debug logging
  --wait <duration>       Wait timeout for /api/health (default 10s)
  --log-file <path>       Daemon log file (default <data_dir>/midbox.log)
  --pid-file <path>       PID metadata file (default <data_dir>/midbox.pid)
  --json                  Emit JSON output
`)
}

func printDownHelp(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: midbox down [target...] [flags]

Gracefully stop a running MidBox daemon (local PID file by default, one or more positional
targets <pid|dir|name|addr>, a targeted instance via -i/--instance/--pid, or all instances
via -a/--all). Idempotent if the local daemon is not running.

Examples:
  midbox down
  midbox down 28390
  midbox down 28390 29104
  midbox down other-repo
  midbox down --all

Flags:
  --instance, -i <sel>  Stop a discovered instance by PID, workdir, basename, or addr
  --pid <pid>           Stop a discovered instance by PID
  --all, -a             Stop all running MidBox instances on this machine
  --pid-file <path>     PID metadata file (default <data_dir>/midbox.pid)
  --config <path>       Path to midbox.json (env: MIDBOX_CONFIG)
  --data <dir>          Override root data directory
  --timeout <duration>  Graceful shutdown wait timeout (default 10s)
  --force               Force-kill if graceful shutdown times out
  --json                Emit JSON output
`)
}
