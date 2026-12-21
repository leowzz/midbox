package main

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type ephemeralWorkspace struct {
	RootDir    string
	ConfigPath string
	DataDir    string
	PIDFile    string
	LogFile    string
	Addr       string
}

func pickFreeLoopbackAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("allocate free loopback port: %w", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func prepareEphemeralWorkspace(addrFlag string) (ephemeralWorkspace, error) {
	tmpDir, err := os.MkdirTemp("", "midbox-ephemeral-*")
	if err != nil {
		return ephemeralWorkspace{}, fmt.Errorf("create ephemeral workspace dir: %w", err)
	}
	addr := strings.TrimSpace(addrFlag)
	if addr == "" {
		addr, err = pickFreeLoopbackAddr()
		if err != nil {
			_ = os.RemoveAll(tmpDir)
			return ephemeralWorkspace{}, err
		}
	}
	dataDir := filepath.Join(tmpDir, "data")
	return ephemeralWorkspace{
		RootDir:    tmpDir,
		ConfigPath: filepath.Join(tmpDir, "midbox.json"),
		DataDir:    dataDir,
		PIDFile:    filepath.Join(dataDir, "midbox.pid"),
		LogFile:    filepath.Join(dataDir, "midbox.log"),
		Addr:       stripURLScheme(addr),
	}, nil
}

func isSafeEphemeralCleanupDir(dir string) bool {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." || cleaned == string(filepath.Separator) {
		return false
	}
	return strings.HasPrefix(filepath.Base(cleaned), "midbox-ephemeral-")
}

func extractPortFromAddr(addr string) int {
	_, portStr, err := net.SplitHostPort(stripURLScheme(addr))
	if err != nil {
		return 0
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p <= 0 {
		return 0
	}
	return p
}

// startOwnerPIDWatchdog polls ownerPID and triggers stop() if the owner process exits,
// preventing orphaned ephemeral MidBox daemons and managed child processes.
func startOwnerPIDWatchdog(ownerPID int, stop func(), logger *slog.Logger) func() {
	if ownerPID <= 0 || stop == nil {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if !processAlive(ownerPID) {
					if logger != nil {
						logger.Info("owner process exited; shutting down midbox", "owner_pid", ownerPID)
					}
					stop()
					return
				}
			}
		}
	}()
	return func() {
		select {
		case <-done:
		default:
			close(done)
		}
	}
}
