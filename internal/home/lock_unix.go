//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package home

import (
	"os"
	"syscall"
)

// The kernel drops this lock on exit, including after an unclean shutdown.
func lockDirectory(root *os.Root) (*os.File, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

func syncDirectory(lock *os.File) error { return lock.Sync() }
