//go:build windows

package livekit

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
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow: true,
	}
}

func sendGracefulShutdown(cmd *exec.Cmd) error {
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

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	handle, err := syscall.OpenProcess(winProcessQueryLimitedInfo, false, uint32(pid))
	if err != nil {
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
		isLK := isLiveKitImageName(exeName)
		if !isLK {
			return existingPIDInfo{
				alive:         true,
				isSameLiveKit: false,
				ppid:          parentPID,
				command:       exeName,
			}
		}
		effectivePPID := parentPID
		if parentPID <= 0 || !processAlive(parentPID) {
			effectivePPID = 1
		}
		return existingPIDInfo{
			alive:         true,
			isSameLiveKit: true,
			ppid:          effectivePPID,
			command:       exeName,
		}
	}

	if imageName, found := lookupWindowsTasklistImage(pid); found {
		return existingPIDInfo{
			alive:         true,
			isSameLiveKit: isLiveKitImageName(imageName),
			ppid:          -1,
			command:       imageName,
		}
	}

	if !processAlive(pid) {
		return existingPIDInfo{alive: false}
	}
	return existingPIDInfo{alive: true, isSameLiveKit: true, ppid: -1}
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

func isLiveKitImageName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.Contains(lower, "livekit-server")
}

func terminateOrphanLK(pid int, timeout time.Duration) error {
	if !processAlive(pid) {
		return nil
	}
	out, err := exec.Command("taskkill", "/PID", strconv.Itoa(pid), "/T", "/F").CombinedOutput()
	if err != nil && processAlive(pid) {
		return fmt.Errorf("taskkill orphan livekit-server pid %d: %w (%s)", pid, err, strings.TrimSpace(string(out)))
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
		return fmt.Errorf("orphan livekit-server pid %d did not exit after taskkill", pid)
	}
	return nil
}
