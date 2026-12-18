//go:build windows

package postgres

import (
	"os"
	"os/exec"
)

func configureProcAttr(cmd *exec.Cmd) {}

func sendFastShutdown(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	return cmd.Process.Kill()
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	_ = proc
	return false
}
