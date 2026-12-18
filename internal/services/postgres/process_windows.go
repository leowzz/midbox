//go:build windows

package postgres

import (
	"encoding/csv"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

const (
	winProcessQueryLimitedInfo = 0x1000
	winStillActive             = 259
)

func configureProcAttr(cmd *exec.Cmd) {
	// Hide spawned console windows for background postgres processes on Windows.
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow: true,
	}
}

// sendFastShutdown terminates the managed PostgreSQL process tree on Windows.
// Unlike Unix (where SIGINT triggers PostgreSQL Fast Shutdown), Windows child processes
// started without a shared console cannot reliably receive CTRL_C_EVENT via os.Process.Signal.
// Using taskkill /T /F ensures postmaster and its background workers exit promptly without
// leaving open file handles in PGDATA (which would block snapshots or directory swaps).
func sendFastShutdown(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	if pid > 0 {
		if err := exec.Command("taskkill", "/PID", strconv.Itoa(pid), "/T", "/F").Run(); err == nil {
			return nil
		}
	}
	return cmd.Process.Kill()
}

// processAlive reports whether a Windows process with pid is currently running
// using zero-CGO kernel32 syscalls.
func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	handle, err := syscall.OpenProcess(winProcessQueryLimitedInfo, false, uint32(pid))
	if err != nil {
		// ACCESS_DENIED means the process exists but belongs to another session/privilege level.
		return errors.Is(err, syscall.ERROR_ACCESS_DENIED)
	}
	defer syscall.CloseHandle(handle)

	var exitCode uint32
	if err := syscall.GetExitCodeProcess(handle, &exitCode); err != nil {
		return true
	}
	return exitCode == winStillActive
}

func inspectExistingPID(pid int, _ string) existingPIDInfo {
	if !processAlive(pid) {
		return existingPIDInfo{alive: false}
	}

	if exeName, parentPID, ok := lookupWindowsProcess(pid); ok {
		isPG := isPostgresImageName(exeName)
		if !isPG {
			return existingPIDInfo{
				alive:          true,
				isSamePostgres: false,
				ppid:           parentPID,
				command:        exeName,
			}
		}
		// Windows has no init PID 1; a process whose parent PID is no longer alive is an orphan.
		// Report ppid=1 for orphaned postgres.exe so cleanStalePostmasterPID heals it automatically.
		effectivePPID := parentPID
		if parentPID <= 0 || !processAlive(parentPID) {
			effectivePPID = 1
		}
		return existingPIDInfo{
			alive:          true,
			isSamePostgres: true,
			ppid:           effectivePPID,
			command:        exeName,
		}
	}

	// Fallback to tasklist CSV if Toolhelp32 snapshot is unavailable.
	if imageName, found := lookupWindowsTasklistImage(pid); found {
		isPG := isPostgresImageName(imageName)
		return existingPIDInfo{
			alive:          true,
			isSamePostgres: isPG,
			ppid:           -1,
			command:        imageName,
		}
	}

	if !processAlive(pid) {
		return existingPIDInfo{alive: false}
	}
	// Conservatively assume the live PID still belongs to PostgreSQL.
	return existingPIDInfo{alive: true, isSamePostgres: true, ppid: -1}
}

func lookupWindowsProcess(pid int) (exeName string, parentPID int, ok bool) {
	snap, err := syscall.CreateToolhelp32Snapshot(syscall.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return "", 0, false
	}
	defer syscall.CloseHandle(snap)

	var entry syscall.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := syscall.Process32First(snap, &entry); err != nil {
		return "", 0, false
	}
	target := uint32(pid)
	for {
		if entry.ProcessID == target {
			return syscall.UTF16ToString(entry.ExeFile[:]), int(entry.ParentProcessID), true
		}
		if err := syscall.Process32Next(snap, &entry); err != nil {
			break
		}
	}
	return "", 0, false
}

func lookupWindowsTasklistImage(pid int) (string, bool) {
	out, err := exec.Command("tasklist", "/FI", fmt.Sprintf("PID eq %d", pid), "/FO", "CSV", "/NH").Output()
	if err != nil {
		return "", false
	}
	r := csv.NewReader(strings.NewReader(string(out)))
	records, err := r.ReadAll()
	if err != nil {
		return "", false
	}
	wantPID := strconv.Itoa(pid)
	for _, rec := range records {
		if len(rec) >= 2 && strings.TrimSpace(rec[1]) == wantPID {
			return strings.TrimSpace(rec[0]), true
		}
	}
	return "", false
}

func isPostgresImageName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.Contains(lower, "postgres") || strings.Contains(lower, "postmaster")
}

// terminateOrphanPG forcefully terminates an orphaned PostgreSQL process tree on Windows
// via taskkill /PID <pid> /T /F and waits up to timeout for the PID to disappear.
func terminateOrphanPG(pid int, timeout time.Duration) error {
	if !processAlive(pid) {
		return nil
	}
	out, err := exec.Command("taskkill", "/PID", strconv.Itoa(pid), "/T", "/F").CombinedOutput()
	if err != nil && processAlive(pid) {
		return fmt.Errorf("taskkill orphan postgres pid %d: %w (%s)", pid, err, strings.TrimSpace(string(out)))
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !processAlive(pid) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	if processAlive(pid) {
		return fmt.Errorf("orphan postgres pid %d did not exit after taskkill", pid)
	}
	return nil
}
