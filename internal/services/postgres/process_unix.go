//go:build !windows

package postgres

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func configureProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
}

func sendFastShutdown(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	// SIGINT triggers PostgreSQL Fast Shutdown (disconnects clients cleanly and checkpoints).
	return cmd.Process.Signal(syscall.SIGINT)
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}

func inspectExistingPID(pid int, activeDir string) existingPIDInfo {
	if !processAlive(pid) {
		return existingPIDInfo{alive: false}
	}

	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "ppid=,command=").Output()
	if err != nil {
		if !processAlive(pid) {
			return existingPIDInfo{alive: false}
		}
		// ps unavailable; conservatively assume the PID belongs to an active postgres process.
		return existingPIDInfo{alive: true, isSamePostgres: true, ppid: -1}
	}

	ppid, command, ok := parsePSOutput(string(out))
	if !ok {
		if !processAlive(pid) {
			return existingPIDInfo{alive: false}
		}
		return existingPIDInfo{alive: true, isSamePostgres: true, ppid: -1}
	}

	return existingPIDInfo{
		alive:          true,
		isSamePostgres: commandMatchesPGData(command, activeDir),
		ppid:           ppid,
		command:        command,
	}
}

func parsePSOutput(raw string) (int, string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, "", false
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		return 0, "", false
	}
	ppid, err := strconv.Atoi(fields[0])
	if err != nil {
		return 0, "", false
	}
	idx := strings.Index(trimmed, fields[0])
	rest := strings.TrimSpace(trimmed[idx+len(fields[0]):])
	return ppid, rest, true
}

func commandMatchesPGData(command, activeDir string) bool {
	lower := strings.ToLower(command)
	if !strings.Contains(lower, "postgres") && !strings.Contains(lower, "postmaster") {
		return false
	}
	cleanDir := filepath.Clean(activeDir)
	if cleanDir != "" && strings.Contains(command, cleanDir) {
		return true
	}
	if resolved, err := filepath.EvalSymlinks(cleanDir); err == nil && resolved != "" && strings.Contains(command, resolved) {
		return true
	}
	return false
}

func terminateOrphanPG(pid int, timeout time.Duration) error {
	if !processAlive(pid) {
		return nil
	}
	if err := syscall.Kill(pid, syscall.SIGINT); err != nil && err != syscall.ESRCH {
		return fmt.Errorf("signal orphan postgres pid %d: %w", pid, err)
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !processAlive(pid) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	killDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(killDeadline) {
		if !processAlive(pid) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	if processAlive(pid) {
		return fmt.Errorf("orphan postgres pid %d did not exit after SIGKILL", pid)
	}
	return nil
}
