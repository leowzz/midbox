//go:build windows

package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"
)

const (
	winCreateNewProcessGroup = 0x00000200
	winProcessQueryLimited   = 0x1000
	winStillActive           = 259
)

var (
	modKernel32                  = syscall.NewLazyDLL("kernel32.dll")
	procQueryFullProcessImageNam = modKernel32.NewProc("QueryFullProcessImageNameW")
)

func configureDetachedCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: winCreateNewProcessGroup,
	}
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := syscall.OpenProcess(winProcessQueryLimited, false, uint32(pid))
	if err != nil {
		return false
	}
	defer syscall.CloseHandle(h)
	var code uint32
	if err := syscall.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == winStillActive
}

func processIsMidbox(pid int, meta pidMetadata) bool {
	if pid <= 0 {
		return false
	}
	h, err := syscall.OpenProcess(winProcessQueryLimited, false, uint32(pid))
	if err != nil {
		return false
	}
	defer syscall.CloseHandle(h)

	// Another midbox process can reuse a former instance's PID with the same
	// executable path. A PID created after registration is never a match.
	if !meta.StartedAt.IsZero() {
		var created, exited, kernel, user syscall.Filetime
		if err := syscall.GetProcessTimes(h, &created, &exited, &kernel, &user); err != nil ||
			created.Nanoseconds() > meta.StartedAt.UnixNano() {
			return false
		}
	}

	buf := make([]uint16, 32768)
	size := uint32(len(buf))
	r1, _, _ := procQueryFullProcessImageNam.Call(
		uintptr(h),
		0,
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(unsafe.Pointer(&size)),
	)
	if r1 == 0 || size == 0 {
		return false
	}
	imgPath := syscall.UTF16ToString(buf[:size])
	if meta.Exe != "" && strings.EqualFold(filepath.Clean(imgPath), filepath.Clean(meta.Exe)) {
		return true
	}
	return isMidboxServerBinary(imgPath)
}

func signalStop(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Kill()
}

func signalForceKill(pid int) error {
	return signalStop(pid)
}
