//go:build windows

package main

import (
	"os"
	"testing"
	"time"
)

func TestRecycledWindowsPID(t *testing.T) {
	// A later midbox process can share both PID and image path with a stale
	// registration. Exercise the real process handle without signaling.
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	inst := discoveredInstance{PID: os.Getpid(), exe: exe, StartedAt: &now}
	if !processIsMidbox(inst.PID, inst.pidMetadata()) {
		t.Fatal("current process did not match its own registration")
	}
	stale := time.Unix(1, 0)
	inst.StartedAt = &stale
	if processIsMidbox(inst.PID, inst.pidMetadata()) {
		t.Fatal("a reused PID with the same image matched stale metadata")
	}
}
