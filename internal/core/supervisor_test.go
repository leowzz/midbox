package core_test

import (
	"context"
	"net"
	"path/filepath"
	"testing"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/services/redis"
)

func getFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func TestSupervisorLifecycleAndProjectIsolation(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "midbox.json")
	cfgMgr, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	port1 := getFreePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "default", "redis", "127.0.0.1", port1, nil); err != nil {
		t.Fatalf("update default redis port: %v", err)
	}
	if err := sup.StartService(context.Background(), "default", "redis"); err != nil {
		t.Fatalf("start default redis: %v", err)
	}

	// Create second isolated project
	if err := sup.CreateProject("staging", "staging env"); err != nil {
		t.Fatalf("create project: %v", err)
	}
	// Port collision guard should block starting staging redis on the same port
	if err := sup.UpdateServiceConfig(context.Background(), "staging", "redis", "127.0.0.1", port1, nil); err != nil {
		t.Fatalf("set colliding port: %v", err)
	}
	if err := sup.StartService(context.Background(), "staging", "redis"); err == nil {
		t.Fatalf("expected port collision error")
	}

	port2 := getFreePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "staging", "redis", "127.0.0.1", port2, nil); err != nil {
		t.Fatalf("set unique port: %v", err)
	}
	if err := sup.StartService(context.Background(), "staging", "redis"); err != nil {
		t.Fatalf("start staging redis: %v", err)
	}

	// Verify data isolation between workspaces
	if _, err := sup.InspectService(context.Background(), "default", "redis", "set", map[string]any{"key": "env", "value": "default"}); err != nil {
		t.Fatalf("set default key: %v", err)
	}
	if _, err := sup.InspectService(context.Background(), "staging", "redis", "set", map[string]any{"key": "env", "value": "staging"}); err != nil {
		t.Fatalf("set staging key: %v", err)
	}
	d1, err := sup.InspectService(context.Background(), "default", "redis", "get", map[string]any{"key": "env"})
	if err != nil || d1.(map[string]any)["value"] != "default" {
		t.Fatalf("unexpected default value: %v %v", d1, err)
	}
	d2, err := sup.InspectService(context.Background(), "staging", "redis", "get", map[string]any{"key": "env"})
	if err != nil || d2.(map[string]any)["value"] != "staging" {
		t.Fatalf("unexpected staging value: %v %v", d2, err)
	}

	if err := sup.StopService(context.Background(), "staging", "redis"); err != nil {
		t.Fatalf("stop staging redis: %v", err)
	}
}

func TestSupervisorShutdownPreservesEnabled(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "midbox.json")
	cfgMgr, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")

	port := getFreePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "default", "redis", "127.0.0.1", port, nil); err != nil {
		t.Fatalf("update redis port: %v", err)
	}
	if err := sup.StartService(context.Background(), "default", "redis"); err != nil {
		t.Fatalf("start redis: %v", err)
	}

	// Process shutdown should stop the running instance without disabling auto-start in config.
	sup.Shutdown(context.Background())

	snap := cfgMgr.Snapshot()
	if !snap.Projects["default"].Services["redis"].Enabled {
		t.Fatalf("expected redis enabled=true to be preserved across Shutdown")
	}
}
