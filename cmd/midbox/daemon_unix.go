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

// processIsMidbox verifies that a live PID actually belongs to a MidBox process
// (preventing stale PID files from ever signaling an unrelated OS-recycled PID).
func processIsMidbox(pid int, meta pidMetadata) bool {
	if pid <= 0 {
		return false
	}

	// Fast path on Linux / procfs systems.
	if exeLink, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/exe"); err == nil {
		cleaned := strings.TrimSuffix(exeLink, " (deleted)")
		if matchesMidboxExecutable(cleaned, meta.Exe) {
			return true
		}
		if rawCmd, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline"); err == nil {
			parts := bytes.Split(rawCmd, []byte{0})
			if len(parts) > 0 && matchesMidboxExecutable(string(parts[0]), meta.Exe) {
				return true
			}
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
	return matchesMidboxCommandLine(cmdLine, meta.Exe)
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
	base := strings.ToLower(filepath.Base(procPath))
	return strings.Contains(base, "midbox")
}

func matchesMidboxCommandLine(cmdLine, expectedExe string) bool {
	cmdLine = strings.TrimSpace(cmdLine)
	if cmdLine == "" {
		return false
	}
	if expectedExe != "" {
		if cmdLine == expectedExe || strings.HasPrefix(cmdLine, expectedExe+" ") {
			return true
		}
		if resolved, err := filepath.EvalSymlinks(expectedExe); err == nil && resolved != "" {
			if cmdLine == resolved || strings.HasPrefix(cmdLine, resolved+" ") {
				return true
			}
		}
	}
	fields := strings.Fields(cmdLine)
	if len(fields) == 0 {
		return false
	}
	return matchesMidboxExecutable(fields[0], expectedExe)
}

func sameResolvedPath(a, b string) bool {
	if a == b {
		return true
	}
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if ca == cb {
		return true
	}
	if ra, err := filepath.EvalSymlinks(ca); err == nil {
		ca = ra
	}
	if rb, err := filepath.EvalSymlinks(cb); err == nil {
		cb = rb
	}
	return ca == cb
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
