package core_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

type stubTCPPostgres struct {
	defaultPort int
	ln          net.Listener
}

func (s *stubTCPPostgres) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:                        "postgres",
		DisplayName:                 "PostgreSQL",
		Category:                    "database",
		DefaultHost:                 "127.0.0.1",
		DefaultPort:                 s.defaultPort,
		AutoIncrementPortOnConflict: true,
	}
}

func (s *stubTCPPostgres) Start(_ context.Context, opts core.StartOptions) error {
	ln, err := net.Listen("tcp", net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port)))
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *stubTCPPostgres) Stop(_ context.Context) error {
	if s.ln != nil {
		err := s.ln.Close()
		s.ln = nil
		return err
	}
	return nil
}

func (s *stubTCPPostgres) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func TestPostgresAutoIncrementsPortsAcrossNamespacesAndConflicts(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "midbox.json")
	cfgMgr, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	basePort := getFreePort(t)
	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return &stubTCPPostgres{defaultPort: basePort} })

	// Pre-seed a legacy non-default namespace "stag" with a conflicting disabled default port.
	if err := cfgMgr.Update(func(c *config.Config) error {
		c.Projects["stag"] = config.ProjectConfig{
			Name: "stag",
			Services: map[string]config.ServiceConfig{
				"postgres": {
					Enabled: false,
					Host:    "127.0.0.1",
					Port:    basePort,
				},
			},
		}
		return nil
	}); err != nil {
		t.Fatalf("seed stag config: %v", err)
	}

	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	// 1. Existing non-default namespace with conflicting disabled default port is reconciled automatically.
	stagSvcs, err := sup.ListServices("stag")
	if err != nil || len(stagSvcs) != 1 {
		t.Fatalf("list stag services: %+v err=%v", stagSvcs, err)
	}
	if stagSvcs[0].Port <= basePort {
		t.Fatalf("expected stag/postgres port to be auto-incremented above %d, got %d", basePort, stagSvcs[0].Port)
	}

	// 2. Starting default/postgres occupies basePort; explicitly setting stag/postgres back to basePort
	//    still auto-increments on StartService when port is unavailable.
	if err := sup.StartService(context.Background(), "default", "postgres"); err != nil {
		t.Fatalf("start default/postgres: %v", err)
	}
	if err := sup.UpdateServiceConfig(context.Background(), "stag", "postgres", "127.0.0.1", basePort, nil); err != nil {
		t.Fatalf("set stag/postgres to occupied port: %v", err)
	}
	if err := sup.StartService(context.Background(), "stag", "postgres"); err != nil {
		t.Fatalf("expected stag/postgres to auto-increment away from occupied %d, got err: %v", basePort, err)
	}
	stagSvcs, _ = sup.ListServices("stag")
	if stagSvcs[0].State != core.StateRunning || stagSvcs[0].Port == basePort {
		t.Fatalf("expected stag/postgres running on incremented port != %d, got %+v", basePort, stagSvcs[0])
	}

	// 3. External OS listener occupying the next port is also skipped when creating a new namespace
	//    and when starting postgres on an externally blocked port.
	extBlocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ext blocker: %v", err)
	}
	defer extBlocker.Close()
	blockedPort := extBlocker.Addr().(*net.TCPAddr).Port

	if err := sup.CreateProject("qa", "qa env"); err != nil {
		t.Fatalf("create qa project: %v", err)
	}
	qaSvcs, _ := sup.ListServices("qa")
	if len(qaSvcs) != 1 || qaSvcs[0].Port == basePort || qaSvcs[0].Port == stagSvcs[0].Port {
		t.Fatalf("expected qa/postgres to get unique incremented port, got %+v", qaSvcs)
	}
	if err := sup.UpdateServiceConfig(context.Background(), "qa", "postgres", "127.0.0.1", blockedPort, nil); err != nil {
		t.Fatalf("set qa/postgres to externally blocked port: %v", err)
	}
	if err := sup.StartService(context.Background(), "qa", "postgres"); err != nil {
		t.Fatalf("expected qa/postgres to auto-increment past externally blocked port %d, got err: %v", blockedPort, err)
	}
	qaSvcs, _ = sup.ListServices("qa")
	if qaSvcs[0].State != core.StateRunning || qaSvcs[0].Port == blockedPort {
		t.Fatalf("expected qa/postgres running on port != %d, got %+v", blockedPort, qaSvcs[0])
	}
}

type slowStartService struct {
	defaultPort int
	startCalls  *atomic.Int32
	gate        chan struct{}
}

func (s *slowStartService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "slowsvc",
		DisplayName: "SlowSvc",
		Category:    "database",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.defaultPort,
	}
}

func (s *slowStartService) Start(_ context.Context, _ core.StartOptions) error {
	s.startCalls.Add(1)
	<-s.gate
	return nil
}

func (s *slowStartService) Stop(_ context.Context) error { return nil }
func (s *slowStartService) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func TestStartServiceDeduplicatesConcurrentStarting(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	var calls atomic.Int32
	gate := make(chan struct{})
	reg := core.NewRegistry()
	port := getFreePort(t)
	reg.MustRegister(func() core.Service {
		return &slowStartService{defaultPort: port, startCalls: &calls, gate: gate}
	})

	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- sup.StartService(context.Background(), "default", "slowsvc")
		}()
	}

	// Wait briefly so concurrent callers join the single in-flight start.
	time.Sleep(50 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("unexpected concurrent StartService error: %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected Start to be invoked exactly once across concurrent callers, got %d", got)
	}
}

type stubOfflineInspectService struct {
	defaultPort int
}

func (s *stubOfflineInspectService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "offlinesvc",
		DisplayName: "OfflineSvc",
		Category:    "database",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.defaultPort,
		Options: []core.OptionSpec{
			{Key: "version", Label: "Version", Type: "string", Default: "18"},
		},
	}
}

func (s *stubOfflineInspectService) Start(_ context.Context, _ core.StartOptions) error { return nil }
func (s *stubOfflineInspectService) Stop(_ context.Context) error                       { return nil }
func (s *stubOfflineInspectService) Metrics() core.ServiceMetrics                       { return core.ServiceMetrics{} }
func (s *stubOfflineInspectService) Inspect(_ context.Context, action string, _ map[string]any) (any, error) {
	return map[string]any{"mode": "live", "action": action}, nil
}
func (s *stubOfflineInspectService) InspectOffline(_ context.Context, dataDir string, opts map[string]any, action string, _ map[string]any) (any, error) {
	if action == "runtime.status" {
		return map[string]any{"mode": "offline", "data_dir": dataDir, "version": opts["version"]}, nil
	}
	return nil, context.DeadlineExceeded
}

func TestInspectServiceDelegatesOfflineInspectorWhenStopped(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(tmp, "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	reg := core.NewRegistry()
	reg.MustRegister(redis.New)
	port := getFreePort(t)
	reg.MustRegister(func() core.Service { return &stubOfflineInspectService{defaultPort: port} })

	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	// Service without OfflineInspector still fails when stopped.
	if _, err := sup.InspectService(context.Background(), "default", "redis", "info", nil); err == nil {
		t.Fatalf("expected stopped redis inspect to fail")
	}

	// Service implementing OfflineInspector works even before first Start.
	res, err := sup.InspectService(context.Background(), "default", "offlinesvc", "runtime.status", nil)
	if err != nil {
		t.Fatalf("expected offline inspect before start to succeed: %v", err)
	}
	m := res.(map[string]any)
	if m["mode"] != "offline" || m["version"] != "18" || m["data_dir"] == "" {
		t.Fatalf("unexpected offline inspect response: %+v", m)
	}

	// While running, live Inspector takes precedence.
	if err := sup.StartService(context.Background(), "default", "offlinesvc"); err != nil {
		t.Fatalf("start offlinesvc: %v", err)
	}
	liveRes, err := sup.InspectService(context.Background(), "default", "offlinesvc", "runtime.status", nil)
	if err != nil || liveRes.(map[string]any)["mode"] != "live" {
		t.Fatalf("expected live inspect while running, got %+v err=%v", liveRes, err)
	}

	// After stopping and updating config, offline inspect receives updated options.
	if err := sup.StopService(context.Background(), "default", "offlinesvc"); err != nil {
		t.Fatalf("stop offlinesvc: %v", err)
	}
	if err := sup.UpdateServiceConfig(context.Background(), "default", "offlinesvc", "127.0.0.1", port, map[string]any{"version": "17"}); err != nil {
		t.Fatalf("update config: %v", err)
	}
	afterRes, err := sup.InspectService(context.Background(), "default", "offlinesvc", "runtime.status", nil)
	if err != nil || afterRes.(map[string]any)["mode"] != "offline" || afterRes.(map[string]any)["version"] != "17" {
		t.Fatalf("expected offline inspect with updated version 17, got %+v err=%v", afterRes, err)
	}
}

type stubDefaultPortService struct {
	defaultPort int
	ln          net.Listener
}

func (s *stubDefaultPortService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "stubkv",
		DisplayName: "Stub KV",
		Category:    "cache",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.defaultPort,
	}
}

func (s *stubDefaultPortService) Start(_ context.Context, opts core.StartOptions) error {
	ln, err := net.Listen("tcp", net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port)))
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *stubDefaultPortService) Stop(_ context.Context) error {
	if s.ln != nil {
		err := s.ln.Close()
		s.ln = nil
		return err
	}
	return nil
}

func (s *stubDefaultPortService) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func TestDefaultPortAutoIncrementsForEmbeddedServices(t *testing.T) {
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen blocker: %v", err)
	}
	defer blocker.Close()
	blockedDefaultPort := blocker.Addr().(*net.TCPAddr).Port

	cfgMgr, err := config.Load(filepath.Join(t.TempDir(), "midbox.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	// Simulate an existing saved default.json entry still pointing at DefaultPort.
	if err := cfgMgr.Update(func(c *config.Config) error {
		p := c.Projects["default"]
		p.Services["stubkv"] = config.ServiceConfig{
			Enabled: true,
			Host:    "127.0.0.1",
			Port:    blockedDefaultPort,
		}
		c.Projects["default"] = p
		return nil
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return &stubDefaultPortService{defaultPort: blockedDefaultPort} })
	sup := core.NewSupervisor(cfgMgr, reg, nil, "test")
	defer sup.Shutdown(context.Background())

	if err := sup.StartService(context.Background(), "default", "stubkv"); err != nil {
		t.Fatalf("expected stubkv on occupied default port %d to auto-increment, got err: %v", blockedDefaultPort, err)
	}
	svcs, _ := sup.ListServices("default")
	if len(svcs) != 1 || svcs[0].State != core.StateRunning || svcs[0].Port == blockedDefaultPort {
		t.Fatalf("expected stubkv running on incremented port != %d, got %+v", blockedDefaultPort, svcs)
	}
}
