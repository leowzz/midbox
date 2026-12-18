//go:build !windows

package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

func hasProcFS() bool {
	info, err := os.Stat("/proc/self")
	return err == nil && info.IsDir()
}

// scanOSMidboxProcesses discovers live MidBox server processes via /proc (Linux)
// or `ps` + `lsof` (macOS / BSD).
func scanOSMidboxProcesses(ctx context.Context) []osProcessInfo {
	if hasProcFS() {
		return scanProcFSMidboxProcesses()
	}
	return scanPSMidboxProcesses(ctx)
}

func scanProcFSMidboxProcesses() []osProcessInfo {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	selfPID := os.Getpid()
	var results []osProcessInfo
	for _, de := range entries {
		if !de.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(de.Name())
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		procDir := "/proc/" + de.Name()
		rawCmd, err := os.ReadFile(procDir + "/cmdline")
		if err != nil || len(rawCmd) == 0 {
			continue
		}
		trimmedCmd := bytes.TrimRight(rawCmd, "\x00")
		if len(trimmedCmd) == 0 {
			continue
		}
		rawParts := bytes.Split(trimmedCmd, []byte{0})
		argv := make([]string, len(rawParts))
		for i, p := range rawParts {
			argv[i] = string(p)
		}
		if len(argv) == 0 || argv[0] == "" {
			continue
		}

		exePath := ""
		if link, err := os.Readlink(procDir + "/exe"); err == nil {
			exePath = strings.TrimSuffix(link, " (deleted)")
		}
		if !isMidboxServerBinary(exePath) && !isMidboxServerBinary(argv[0]) {
			continue
		}
		args := argv[1:]
		if !isMidboxServerArgs(args) {
			continue
		}

		wd, _ := os.Readlink(procDir + "/cwd")
		addr, cfgPath, dataDir, pidFile := parseServeFlagsFromPSArgs(args)
		if exePath == "" {
			exePath = argv[0]
		}
		results = append(results, osProcessInfo{
			PID:        pid,
			Exe:        exePath,
			Args:       args,
			WorkDir:    wd,
			Addr:       addr,
			ConfigPath: cfgPath,
			DataDir:    dataDir,
			PIDFile:    pidFile,
		})
	}
	return results
}

func scanPSMidboxProcesses(ctx context.Context) []osProcessInfo {
	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	out, err := exec.CommandContext(cmdCtx, "ps", "-axo", "pid=,command=").Output()
	if err != nil || len(out) == 0 {
		return nil
	}

	selfPID := os.Getpid()
	var results []osProcessInfo
	for _, line := range strings.Split(string(out), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		sep := strings.IndexAny(trimmed, " \t")
		if sep <= 0 {
			continue
		}
		pid, err := strconv.Atoi(trimmed[:sep])
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		cmdLine := strings.TrimSpace(trimmed[sep:])
		exe, args, ok := parsePSCommandLine(cmdLine)
		if !ok || !isMidboxServerArgs(args) {
			continue
		}
		addr, cfgPath, dataDir, pidFile := parseServeFlagsFromPSArgs(args)
		results = append(results, osProcessInfo{
			PID:        pid,
			Exe:        exe,
			Args:       args,
			Addr:       addr,
			ConfigPath: cfgPath,
			DataDir:    dataDir,
			PIDFile:    pidFile,
		})
	}
	return results
}

// lookupProcessCWDs resolves working directories for the given PIDs via /proc/<pid>/cwd (Linux)
// or a single batched `lsof -a -p <pids> -d cwd -Fn` call (macOS / BSD).
func lookupProcessCWDs(ctx context.Context, pids []int) map[int]string {
	if len(pids) == 0 {
		return nil
	}
	if hasProcFS() {
		out := make(map[int]string, len(pids))
		for _, pid := range pids {
			if pid <= 0 {
				continue
			}
			if wd, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/cwd"); err == nil && wd != "" {
				out[pid] = wd
			}
		}
		return out
	}

	pidStrs := make([]string, 0, len(pids))
	for _, pid := range pids {
		if pid > 0 {
			pidStrs = append(pidStrs, strconv.Itoa(pid))
		}
	}
	if len(pidStrs) == 0 {
		return nil
	}

	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	// lsof may exit non-zero if one PID exited mid-flight while still emitting valid data for others.
	out, _ := exec.CommandContext(cmdCtx, "lsof", "-a", "-p", strings.Join(pidStrs, ","), "-d", "cwd", "-Fn").Output()
	if len(out) == 0 {
		return nil
	}
	return parseLsofCWDOutput(out)
}
