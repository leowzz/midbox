package core_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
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
}
