package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

func (inst discoveredInstance) pidMetadata() pidMetadata {
	meta := pidMetadata{PID: inst.PID, Addr: inst.Addr, WorkDir: inst.WorkDir, Exe: inst.exe}
	if inst.StartedAt != nil {
		meta.StartedAt = *inst.StartedAt
	}
	return meta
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
	addrFlag := fs.String("addr", "", "Stop the running MidBox instance listening at this address (env: MIDBOX_ADDR)")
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

	var pidSet, instanceSet, pidFileSet, dataSet, configSet, addrSet bool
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
		case "config":
			configSet = true
		case "addr":
			addrSet = true
		}
	})

	instanceSelector := strings.TrimSpace(instanceFlag)
	addrSelector := strings.TrimSpace(*addrFlag)
	if pidSet && pidFlag <= 0 {
		return usageError("invalid --pid %d (must be positive)", pidFlag)
	}
	if instanceSet && instanceSelector == "" {
		return usageError("invalid empty --instance selector")
	}
	if addrSet && addrSelector == "" {
		return usageError("invalid empty --addr selector")
	}
	if pidSet && instanceSet {
		return usageError("cannot specify both --pid and --instance")
	}
	if addrSet && (pidSet || instanceSet || pidFileSet || dataSet || allFlag || len(pos) > 0) {
		return usageError("cannot combine --addr with --all, --instance, --pid, --pid-file, --data, or positional targets")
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

	// Mode 2: `midbox down <target>` / `-i <selector>` / `--pid <pid>` / `--addr <addr>`
	// (or MIDBOX_INSTANCE / MIDBOX_ADDR when no local overrides are explicitly passed).
	if !addrSet && !instanceSet && !pidSet && !pidFileSet && !dataSet {
		if envInst := strings.TrimSpace(os.Getenv("MIDBOX_INSTANCE")); envInst != "" {
			instanceSelector = envInst
			instanceSet = true
		} else if !configSet {
			if envAddr := strings.TrimSpace(os.Getenv("MIDBOX_ADDR")); envAddr != "" {
				addrSelector = envAddr
				addrSet = true
			}
		}
	}
	if addrSet {
		_, displayAddr := normalizeBaseURL(addrSelector)
		instances := discoverGlobalInstances(context.Background())
		inst, _, err := matchInstanceSelector(instances, displayAddr, 0, false)
		if err != nil {
			if *jsonOut {
				return writePrettyJSON(streams.out, map[string]any{
					"status":  "not_running",
					"stopped": false,
					"addr":    displayAddr,
				})
			}
			_, _ = fmt.Fprintf(streams.out, "midbox is not running (no instance at %s)\n", displayAddr)
			return nil
		}
		meta := inst.pidMetadata()
		stopped, err := stopMidboxProcess(inst.PID, meta, inst.PIDFile, waitLimit, *force)
		if err != nil {
			return runtimeError("%v", err)
		}
		if *jsonOut {
			status := "stopped"
			if !stopped {
				status = "not_running"
			}
			return writePrettyJSON(streams.out, map[string]any{
				"status":   status,
				"stopped":  stopped,
				"pid":      inst.PID,
				"addr":     inst.Addr,
				"workdir":  inst.WorkDir,
				"pid_file": inst.PIDFile,
			})
		}
		if !stopped {
			_, _ = fmt.Fprintf(streams.out, "midbox pid=%d is no longer running\n", inst.PID)
			return nil
		}
		_, _ = fmt.Fprintf(streams.out, "midbox stopped (pid=%d, addr=%s, workdir=%s)\n", inst.PID, inst.Addr, inst.WorkDir)
		return nil
	}
	if pidSet || instanceSet {
		inst, _, err := resolveInstanceSelector(context.Background(), instanceSelector, pidFlag, false)
		if err != nil {
			return runtimeError("%v", err)
		}
		meta := inst.pidMetadata()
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
			meta := item.inst.pidMetadata()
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
			meta := target.pidMetadata()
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
  --addr <host:port>    Stop the discovered instance listening at this address (env: MIDBOX_ADDR)
  --all, -a             Stop all running MidBox instances on this machine
  --pid-file <path>     PID metadata file (default <data_dir>/midbox.pid)
  --config <path>       Path to midbox.json (env: MIDBOX_CONFIG / MIDBOX_HOME, default: ./.midbox/midbox.json)
  --data <dir>          Override root data directory
  --timeout <duration>  Graceful shutdown wait timeout (default 10s)
  --force               Force-kill if graceful shutdown times out
  --json                Emit JSON output
`)
}
