package core_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
)

type stubForkService struct {
	svcType string
	port    int
	started bool
	forkErr error
}

func (s *stubForkService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        s.svcType,
		DisplayName: s.svcType,
		Category:    "database",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.port,
	}
}

func (s *stubForkService) Start(_ context.Context, _ core.StartOptions) error {
	s.started = true
	return nil
}

func (s *stubForkService) Stop(_ context.Context) error {
	s.started = false
	return nil
}

func (s *stubForkService) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func (s *stubForkService) ForkFrom(_ context.Context, req core.ForkRequest) (core.ForkResult, error) {
	if s.forkErr != nil {
		return core.ForkResult{}, s.forkErr
	}
	if req.SnapshotName == "missing" {
		return core.ForkResult{}, errors.New("snapshot not found")
	}
	if err := os.MkdirAll(req.DstDataDir, 0o755); err != nil {
		return core.ForkResult{}, err
	}
	if err := os.WriteFile(filepath.Join(req.DstDataDir, "marker"), []byte(req.SnapshotName), 0o644); err != nil {
		return core.ForkResult{}, err
	}
	return core.ForkResult{
		CloneMode:      "cow",
		SourceSnapshot: req.SnapshotName,
		LocalSnapshot:  req.SnapshotName,
		SizeBytes:      42,
	}, nil
}

func TestSupervisorForkProjectAndRollback(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(dir, "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return &stubForkService{svcType: "alpha", port: 29101} })
	reg.MustRegister(func() core.Service { return &stubForkService{svcType: "beta", port: 29102} })

	sup := core.NewSupervisor(cfgMgr, reg, slog.New(slog.NewTextHandler(io.Discard, nil)), "0.1.7")
	defer sup.Shutdown(context.Background())

	if err := sup.UpdateProject(context.Background(), "default", nil, &[]string{"alpha"}, false); err != nil {
		t.Fatal(err)
	}

	// Fork named snapshot and start only enabled services.
	res, err := sup.ForkProject(context.Background(), core.ForkProjectRequest{
		Source:       "default",
		Target:       "slot2",
		SnapshotName: "snap1",
		Start:        true,
	})
	if err != nil {
		t.Fatalf("ForkProject failed: %v", err)
	}
	if res.Ports["alpha"] == 29101 {
		t.Fatalf("expected forked namespace to get a non-conflicting port for alpha")
	}
	if len(res.Started) != 1 || res.Started[0] != "alpha" {
		t.Fatalf("expected only enabled service [alpha] started, got %v", res.Started)
	}
	if _, err := os.Stat(filepath.Join(cfgMgr.Snapshot().DataDir, "slot2", "alpha", "marker")); err != nil {
		t.Fatalf("expected forked marker file: %v", err)
	}

	// Failed snapshot fork rolls back namespace config and data directory cleanly.
	if _, err := sup.ForkProject(context.Background(), core.ForkProjectRequest{
		Source:       "default",
		Target:       "slot-bad",
		SnapshotName: "missing",
	}); err == nil {
		t.Fatalf("expected fork with missing snapshot to fail")
	}
	if _, exists := cfgMgr.Snapshot().Projects["slot-bad"]; exists {
		t.Fatalf("expected slot-bad config rolled back after fork error")
	}
	if _, err := os.Stat(filepath.Join(cfgMgr.Snapshot().DataDir, "slot-bad")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected slot-bad data dir removed after rollback, err=%v", err)
	}

	// StartEnabledServices starts only enabled services.
	started, errs, err := sup.StartEnabledServices(context.Background(), "default")
	if err != nil || len(errs) > 0 {
		t.Fatalf("StartEnabledServices err=%v errs=%v", err, errs)
	}
	if len(started) != 1 || started[0] != "alpha" {
		t.Fatalf("StartEnabledServices started=%v, want [alpha]", started)
	}

	// Native-only snapshot fork (Path C) also registers same-name world snapshot in slot2.
	slot2Snaps, activeSnap, err := sup.ListWorldSnapshots("slot2")
	if err != nil || activeSnap != "snap1" || len(slot2Snaps) != 1 || slot2Snaps[0].Name != "snap1" {
		t.Fatalf("expected slot2 world snapshot snap1, got active=%q snaps=%+v err=%v", activeSnap, slot2Snaps, err)
	}

	// StopAllServices and StopService must preserve enabled=true so StartEnabledServices resumes them.
	if stopped, stopErrs, err := sup.StopAllServices(context.Background(), "slot2"); err != nil || len(stopErrs) > 0 || len(stopped) != 1 {
		t.Fatalf("StopAllServices(slot2) = (%v, %v, %v)", stopped, stopErrs, err)
	}
	resumed, resumeErrs, err := sup.StartEnabledServices(context.Background(), "slot2")
	if err != nil || len(resumeErrs) > 0 || len(resumed) != 1 || resumed[0] != "alpha" {
		t.Fatalf("StartEnabledServices after StopAllServices = (%v, %v, %v), want [alpha]", resumed, resumeErrs, err)
	}

	// DisableService explicitly persists enabled=false.
	if err := sup.DisableService(context.Background(), "slot2", "alpha"); err != nil {
		t.Fatalf("DisableService failed: %v", err)
	}
	resumedAfterDisable, _, err := sup.StartEnabledServices(context.Background(), "slot2")
	if err != nil || len(resumedAfterDisable) != 0 {
		t.Fatalf("expected 0 started after DisableService, got %v err=%v", resumedAfterDisable, err)
	}
}

func TestAllocateAvailablePortsAvoidsOccupiedHostPorts(t *testing.T) {
	// Occupy a real TCP port on 127.0.0.1 to simulate a host MidBox holding a service's default port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	busyPort := ln.Addr().(*net.TCPAddr).Port

	dir := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(dir, "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return &stubForkService{svcType: "busy_svc", port: busyPort} })
	reg.MustRegister(func() core.Service { return &stubForkService{svcType: "other_svc", port: busyPort + 1} })

	sup := core.NewSupervisor(cfgMgr, reg, slog.New(slog.NewTextHandler(io.Discard, nil)), "0.1.7")
	defer sup.Shutdown(context.Background())

	reservedConsolePort := busyPort + 1
	if err := sup.AllocateAvailablePorts("default", reservedConsolePort); err != nil {
		t.Fatalf("AllocateAvailablePorts failed: %v", err)
	}
	svcs := cfgMgr.Snapshot().Projects["default"].Services
	if svcs["busy_svc"].Port == busyPort || svcs["busy_svc"].Port == reservedConsolePort {
		t.Fatalf("busy_svc port %d collided with busy=%d or reserved=%d", svcs["busy_svc"].Port, busyPort, reservedConsolePort)
	}
	if svcs["other_svc"].Port == reservedConsolePort || svcs["other_svc"].Port == svcs["busy_svc"].Port {
		t.Fatalf("other_svc port %d collided with reserved=%d or busy_svc=%d", svcs["other_svc"].Port, reservedConsolePort, svcs["busy_svc"].Port)
	}
}
