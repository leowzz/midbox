//go:build !windows

package mysql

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

func sendGracefulShutdown(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	// SIGTERM triggers clean MySQL server shutdown (flushes InnoDB buffer pool & closes files).
	return cmd.Process.Signal(syscall.SIGTERM)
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
		return existingPIDInfo{alive: true, isSameMySQL: true, ppid: -1}
	}

	ppid, command, ok := parsePSOutput(string(out))
	if !ok {
		if !processAlive(pid) {
			return existingPIDInfo{alive: false}
		}
		return existingPIDInfo{alive: true, isSameMySQL: true, ppid: -1}
	}

	return existingPIDInfo{
		alive:       true,
		isSameMySQL: commandMatchesMySQLData(command, activeDir),
		ppid:        ppid,
		command:     command,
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

func commandMatchesMySQLData(command, activeDir string) bool {
	lower := strings.ToLower(command)
	if !strings.Contains(lower, "mysqld") {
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

func terminateOrphanMySQL(pid int, timeout time.Duration) error {
	if !processAlive(pid) {
		return nil
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil && err != syscall.ESRCH {
		return fmt.Errorf("signal orphan mysqld pid %d: %w", pid, err)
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
		return fmt.Errorf("orphan mysqld pid %d did not exit after SIGKILL", pid)
	}
	return nil
}
