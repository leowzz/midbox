package core_test

import (
	"context"
	"net"
	"os"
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

func TestNamespaceConfigAndRememberedServices(t *testing.T) {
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

	// Create namespace "dev" remembering redis as enabled.
	if err := sup.CreateProjectWithServices("dev", "dev ns", []string{"redis"}); err != nil {
		t.Fatalf("create dev namespace: %v", err)
	}
	port := getFreePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "dev", "redis", "127.0.0.1", port, nil); err != nil {
		t.Fatalf("update dev redis port: %v", err)
	}

	// Activating "dev" should automatically start remembered enabled services.
	if err := sup.ActivateProject(context.Background(), "dev"); err != nil {
		t.Fatalf("activate dev: %v", err)
	}
	svcs, err := sup.ListServices("dev")
	if err != nil || len(svcs) != 1 || svcs[0].State != core.StateRunning {
		t.Fatalf("expected dev/redis running after ActivateProject, got %+v err=%v", svcs, err)
	}

	// UpdateProject can update description and remembered enabled services and sync running state.
	newDesc := "updated dev ns"
	empty := []string{}
	if err := sup.UpdateProject(context.Background(), "dev", &newDesc, &empty, true); err != nil {
		t.Fatalf("update dev project: %v", err)
	}
	svcs, _ = sup.ListServices("dev")
	if svcs[0].State != core.StateStopped || svcs[0].Enabled {
		t.Fatalf("expected dev/redis stopped & disabled after sync update, got state=%s enabled=%v", svcs[0].State, svcs[0].Enabled)
	}
	for _, p := range sup.ListProjects() {
		if p.Name == "dev" {
			if p.Description != newDesc || p.ConfigPath != cfgMgr.NamespacePath("dev") {
				t.Fatalf("unexpected dev summary: %+v", p)
			}
		}
	}
}

func TestUpdateServiceConfigPortCollisionKeepsRunning(t *testing.T) {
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
	port2 := getFreePort(t)
	if err := sup.UpdateServiceConfig(context.Background(), "default", "redis", "127.0.0.1", port1, nil); err != nil {
		t.Fatalf("set default port: %v", err)
	}
	if err := sup.StartService(context.Background(), "default", "redis"); err != nil {
		t.Fatalf("start default redis: %v", err)
	}

	if err := sup.CreateProject("other", "other ns"); err != nil {
		t.Fatalf("create project: %v", err)
	}
	if err := sup.UpdateServiceConfig(context.Background(), "other", "redis", "127.0.0.1", port2, nil); err != nil {
		t.Fatalf("set other port: %v", err)
	}
	if err := sup.StartService(context.Background(), "other", "redis"); err != nil {
		t.Fatalf("start other redis: %v", err)
	}

	// Overview().RunningCount must reflect only the active namespace (1/1, not 2/1).
	if ov := sup.Overview(); ov.RunningCount != 1 || ov.TotalServices != 1 {
		t.Fatalf("expected active namespace overview 1/1, got %d/%d", ov.RunningCount, ov.TotalServices)
	}

	// Updating a running service to a colliding managed port must fail without stopping it or mutating its port.
	if err := sup.UpdateServiceConfig(context.Background(), "other", "redis", "127.0.0.1", port1, nil); err == nil {
		t.Fatalf("expected collision error")
	}
	svcs, _ := sup.ListServices("other")
	if len(svcs) != 1 || svcs[0].State != core.StateRunning || svcs[0].Port != port2 || !svcs[0].Enabled {
		t.Fatalf("expected other/redis to remain running on %d (enabled=true), got %+v", port2, svcs)
	}

	// Also verify rollback when an external TCP listener occupies the target port.
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen blocker: %v", err)
	}
	defer blocker.Close()
	blockedPort := blocker.Addr().(*net.TCPAddr).Port

	if err := sup.UpdateServiceConfig(context.Background(), "other", "redis", "127.0.0.1", blockedPort, nil); err == nil {
		t.Fatalf("expected bind failure on externally occupied port")
	}
	svcs, _ = sup.ListServices("other")
	if len(svcs) != 1 || svcs[0].State != core.StateRunning || svcs[0].Port != port2 || !svcs[0].Enabled {
		t.Fatalf("expected other/redis to roll back and stay running on %d, got %+v", port2, svcs)
	}
}

func TestCreateProjectAvoidsImplicitDefaultPortsAndRecordsCollisionError(t *testing.T) {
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

	// Even when "default" has never saved explicit service config yet,
	// creating a new namespace must reserve default's implicit DefaultPort (6379).
	if err := sup.CreateProject("stag", "staging"); err != nil {
		t.Fatalf("create stag: %v", err)
	}
	stagSvcs, _ := sup.ListServices("stag")
	if len(stagSvcs) != 1 || stagSvcs[0].Port == 6379 {
		t.Fatalf("expected stag/redis to avoid implicit default port 6379, got %+v", stagSvcs)
	}

	// If a port collision does happen at StartService time, last_error must be recorded for UI display.
	port := getFreePort(t)
	_ = sup.UpdateServiceConfig(context.Background(), "default", "redis", "127.0.0.1", port, nil)
	if err := sup.StartService(context.Background(), "default", "redis"); err != nil {
		t.Fatalf("start default: %v", err)
	}
	_ = sup.UpdateServiceConfig(context.Background(), "stag", "redis", "127.0.0.1", port, nil)
	if err := sup.StartService(context.Background(), "stag", "redis"); err == nil {
		t.Fatalf("expected port collision error")
	}
	stagSvcs, _ = sup.ListServices("stag")
	if stagSvcs[0].State != core.StateError || stagSvcs[0].LastError == "" {
		t.Fatalf("expected StateError with LastError on collision, got state=%s err=%q", stagSvcs[0].State, stagSvcs[0].LastError)
	}
}

func TestProjectTLSNameAndCaseInsensitiveCollision(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	caPath := sup.TLSCACertPath()
	if caPath == "" {
		t.Fatalf("expected Dev CA path to be initialized")
	}

	// Internal prefix "_tls" must be rejected as a namespace name.
	if err := sup.CreateProject("_tls", ""); err == nil {
		t.Fatalf("expected _tls namespace to be rejected")
	}
	// Case-insensitive collision against existing "default" must be rejected.
	if err := sup.CreateProject("Default", ""); err == nil {
		t.Fatalf("expected case-insensitive collision with default to be rejected")
	}

	// Creating and purging a namespace named "tls" must not affect the internal _tls CA directory.
	if err := sup.CreateProject("tls", "tls testing"); err != nil {
		t.Fatalf("expected tls namespace to be allowed: %v", err)
	}
	if err := sup.CreateProject("TLS", "dup"); err == nil {
		t.Fatalf("expected case-insensitive collision with tls to be rejected")
	}
	if err := sup.DeleteProject(context.Background(), "tls", true); err != nil {
		t.Fatalf("delete tls namespace: %v", err)
	}
	if _, err := os.Stat(caPath); err != nil {
		t.Fatalf("expected Dev CA at %q to remain intact after purging tls namespace: %v", caPath, err)
	}
}
