//go:build !windows

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

func configureDetachedCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid: true,
	}
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// processIsMidbox verifies that a live PID actually belongs to a running MidBox server process
// (preventing stale PID files or registry entries from ever signaling an unrelated OS-recycled PID
// or a MidBox client subcommand).
func processIsMidbox(pid int, meta pidMetadata) bool {
	if pid <= 0 {
		return false
	}

	// Fast path on Linux / procfs systems.
	if exeLink, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/exe"); err == nil {
		cleaned := strings.TrimSuffix(exeLink, " (deleted)")
		var argv []string
		if rawCmd, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline"); err == nil {
			trimmed := bytes.TrimRight(rawCmd, "\x00")
			if len(trimmed) > 0 {
				parts := bytes.Split(trimmed, []byte{0})
				argv = make([]string, len(parts))
				for i, p := range parts {
					argv[i] = string(p)
				}
			}
		}
		if len(argv) > 0 && !isMidboxServerArgs(argv[1:]) {
			return false
		}
		if matchesMidboxExecutable(cleaned, meta.Exe) {
			return true
		}
		if len(argv) > 0 && matchesMidboxExecutable(argv[0], meta.Exe) {
			return true
		}
		return false
	}

	// Portable Unix fallback (macOS, BSD, etc.).
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		return false
	}
	cmdLine := strings.TrimSpace(string(out))
	if cmdLine == "" {
		return false
	}
	return matchesMidboxCommandLine(cmdLine, meta.Exe, meta.WorkDir)
}

func matchesMidboxExecutable(procPath, expectedExe string) bool {
	procPath = strings.TrimSpace(procPath)
	if procPath == "" {
		return false
	}
	if expectedExe != "" {
		if sameResolvedPath(procPath, expectedExe) {
			return true
		}
	}
	return isMidboxServerBinary(procPath)
}

func matchesMidboxCommandLine(cmdLine, expectedExe, workDirHint string) bool {
	cmdLine = strings.TrimSpace(cmdLine)
	if cmdLine == "" {
		return false
	}
	if expectedExe != "" {
		candidates := []string{expectedExe}
		if resolved, err := filepath.EvalSymlinks(expectedExe); err == nil && resolved != "" && resolved != expectedExe {
			candidates = append(candidates, resolved)
		}
		for _, cand := range candidates {
			if cmdLine == cand {
				return true
			}
			if strings.HasPrefix(cmdLine, cand+" ") {
				rest := strings.Fields(strings.TrimSpace(cmdLine[len(cand):]))
				return isMidboxServerArgs(rest)
			}
		}
	}
	exe, args, ok := parsePSCommandLineWithHint(cmdLine, workDirHint)
	if !ok {
		return false
	}
	if !isMidboxServerArgs(args) {
		return false
	}
	return matchesMidboxExecutable(exe, expectedExe)
}

func signalStop(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	return syscall.Kill(pid, syscall.SIGTERM)
}

func signalForceKill(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	return syscall.Kill(pid, syscall.SIGKILL)
}
