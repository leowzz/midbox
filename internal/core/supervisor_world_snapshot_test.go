package core_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

type stubWorldNativeService struct {
	svcType string
	port    int
	started bool
	dataDir string
}

func (s *stubWorldNativeService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        s.svcType,
		DisplayName: s.svcType,
		Category:    "database",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.port,
	}
}

func (s *stubWorldNativeService) Start(_ context.Context, opts core.StartOptions) error {
	s.started = true
	s.dataDir = opts.DataDir
	return os.MkdirAll(opts.DataDir, 0o755)
}

func (s *stubWorldNativeService) Stop(_ context.Context) error {
	s.started = false
	return nil
}

func (s *stubWorldNativeService) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func (s *stubWorldNativeService) CreateSnapshot(ctx context.Context, dataDir string, _ map[string]any, name, desc string, overwrite bool) (*core.SnapshotMeta, error) {
	mgr := snapshot.NewManager(dataDir)
	if err := mgr.EnsureActiveDir(); err != nil {
		return nil, err
	}
	meta, err := mgr.Create(ctx, name, snapshot.CreateOptions{Description: desc, Engine: s.svcType, Overwrite: overwrite})
	if err != nil {
		return nil, err
	}
	return &core.SnapshotMeta{Name: meta.Name, Description: meta.Description, Engine: meta.Engine, CreatedAt: meta.CreatedAt, SizeBytes: meta.SizeBytes, CloneMode: meta.CloneMode, Active: meta.Active}, nil
}

func (s *stubWorldNativeService) ApplySnapshot(ctx context.Context, dataDir string, _ map[string]any, name string) (*core.SnapshotMeta, string, error) {
	mgr := snapshot.NewManager(dataDir)
	meta, backup, err := mgr.Apply(ctx, name, snapshot.ApplyOptions{KeepBackup: true})
	if err != nil {
		return nil, "", err
	}
	return &core.SnapshotMeta{Name: meta.Name, CreatedAt: meta.CreatedAt, SizeBytes: meta.SizeBytes, CloneMode: meta.CloneMode, Active: meta.Active}, backup, nil
}

func (s *stubWorldNativeService) DeleteSnapshot(dataDir string, _ map[string]any, name string) error {
	return snapshot.NewManager(dataDir).Delete(name)
}

func (s *stubWorldNativeService) ListSnapshots(dataDir string, _ map[string]any) ([]core.SnapshotMeta, string, error) {
	list, active, err := snapshot.NewManager(dataDir).List()
	if err != nil {
		return nil, "", err
	}
	out := make([]core.SnapshotMeta, 0, len(list))
	for _, m := range list {
		out = append(out, core.SnapshotMeta{Name: m.Name, SizeBytes: m.SizeBytes, CloneMode: m.CloneMode, Active: m.Active})
	}
	return out, active, nil
}

func (s *stubWorldNativeService) ForkFrom(ctx context.Context, req core.ForkRequest) (core.ForkResult, error) {
	srcMgr := snapshot.NewManager(req.SrcDataDir)
	dstMgr := snapshot.NewManager(req.DstDataDir)
	srcDir := srcMgr.ActiveDir()
	local := "fork-base"
	if req.SnapshotName != "" {
		srcDir = filepath.Join(srcMgr.SnapshotsDir(), req.SnapshotName)
		local = req.SnapshotName
	}
	meta, err := dstMgr.ImportAsActive(ctx, srcDir, local, s.svcType, "1.0", "forked")
	if err != nil {
		return core.ForkResult{}, err
	}
	return core.ForkResult{CloneMode: meta.CloneMode, SourceSnapshot: req.SnapshotName, LocalSnapshot: local, SizeBytes: meta.SizeBytes}, nil
}

type stubGenericService struct {
	svcType string
	port    int
	started bool
}

func (s *stubGenericService) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        s.svcType,
		DisplayName: s.svcType,
		Category:    "cache",
		DefaultHost: "127.0.0.1",
		DefaultPort: s.port,
	}
}

func (s *stubGenericService) Start(_ context.Context, opts core.StartOptions) error {
	s.started = true
	return os.MkdirAll(opts.DataDir, 0o755)
}

func (s *stubGenericService) Stop(_ context.Context) error {
	s.started = false
	return nil
}

func (s *stubGenericService) Metrics() core.ServiceMetrics { return core.ServiceMetrics{} }

func TestWorldSnapshotCreateApplyAndFork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(dir, "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return &stubWorldNativeService{svcType: "native_db", port: 29201} })
	reg.MustRegister(func() core.Service { return &stubGenericService{svcType: "generic_kv", port: 29202} })

	sup := core.NewSupervisor(cfgMgr, reg, slog.New(slog.NewTextHandler(io.Discard, nil)), "0.1.7")
	defer sup.Shutdown(ctx)

	if err := sup.UpdateProject(ctx, "default", nil, &[]string{"native_db", "generic_kv"}, false); err != nil {
		t.Fatal(err)
	}
	if _, errs, err := sup.StartEnabledServices(ctx, "default"); err != nil || len(errs) > 0 {
		t.Fatalf("StartEnabledServices err=%v errs=%v", err, errs)
	}

	// Mount an external directory simulating memory data_root.
	mountDir := filepath.Join(dir, "data_root")
	if err := os.MkdirAll(mountDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := sup.SetProjectMount("default", "data-root", mountDir); err != nil {
		t.Fatal(err)
	}

	dataRoot := cfgMgr.Snapshot().DataDir
	nativeActive := filepath.Join(dataRoot, "default", "native_db", "active")
	genericDir := filepath.Join(dataRoot, "default", "generic_kv")
	if err := os.MkdirAll(nativeActive, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(nativeActive, "row.txt"), []byte("native-v1"), 0o644)
	_ = os.WriteFile(filepath.Join(genericDir, "kv.aof"), []byte("kv-v1"), 0o644)
	_ = os.WriteFile(filepath.Join(mountDir, "seg.log"), []byte("seg-v1"), 0o644)

	meta, _, err := sup.CreateWorldSnapshot(ctx, "default", "w1", "baseline world", false)
	if err != nil {
		t.Fatalf("CreateWorldSnapshot failed: %v", err)
	}
	if meta.Services["native_db"].Mode != "native" || meta.Services["generic_kv"].Mode != "generic" {
		t.Fatalf("unexpected service modes: %+v", meta.Services)
	}

	// Mutate all 3 stores.
	_ = os.WriteFile(filepath.Join(nativeActive, "row.txt"), []byte("native-v2"), 0o644)
	_ = os.WriteFile(filepath.Join(genericDir, "kv.aof"), []byte("kv-v2"), 0o644)
	_ = os.WriteFile(filepath.Join(mountDir, "seg.log"), []byte("seg-v2"), 0o644)

	// Fork world snapshot BEFORE applying rollback -> slot2 gets w1 baseline with isolated mount dir!
	forkRes, err := sup.ForkProject(ctx, core.ForkProjectRequest{
		Source:       "default",
		Target:       "slot2",
		SnapshotName: "w1",
		Start:        false,
	})
	if err != nil {
		t.Fatalf("ForkProject(world) failed: %v", err)
	}
	if forkRes.ForkedServices["generic_kv"].SourceSnapshot != "w1" {
		t.Fatalf("expected generic_kv forked from world snapshot w1, got %+v", forkRes.ForkedServices)
	}
	slot2Mounts, err := sup.ListProjectMounts("slot2")
	if err != nil || slot2Mounts["data-root"] == mountDir {
		t.Fatalf("expected isolated mount path for slot2, got %v err=%v", slot2Mounts, err)
	}
	if b, _ := os.ReadFile(filepath.Join(slot2Mounts["data-root"], "seg.log")); string(b) != "seg-v1" {
		t.Fatalf("slot2 seg.log = %q, want seg-v1", string(b))
	}

	// Forked slot2 must have a baseline world snapshot "w1" registered so diff and reset work out of the box.
	slot2Snaps, slot2Active, err := sup.ListWorldSnapshots("slot2")
	if err != nil || slot2Active != "w1" || len(slot2Snaps) != 1 || slot2Snaps[0].Name != "w1" {
		t.Fatalf("expected slot2 baseline world snapshot w1, got active=%q snaps=%+v err=%v", slot2Active, slot2Snaps, err)
	}
	// Mutate slot2's generic service and mounted dir, verify diff detects changes, then reset to w1.
	slot2GenericDir := filepath.Join(dataRoot, "slot2", "generic_kv")
	_ = os.WriteFile(filepath.Join(slot2GenericDir, "kv.aof"), []byte("slot2-mutated"), 0o644)
	_ = os.WriteFile(filepath.Join(slot2Mounts["data-root"], "seg.log"), []byte("slot2-seg-mutated"), 0o644)

	diffRes, err := sup.DiffWorldState(ctx, "slot2", "w1", "active")
	if err != nil || !diffRes.Changed {
		t.Fatalf("expected DiffWorldState on slot2 to detect changes, got diff=%+v err=%v", diffRes, err)
	}
	if _, _, _, err := sup.ApplyWorldSnapshot(ctx, "slot2", "w1"); err != nil {
		t.Fatalf("ApplyWorldSnapshot(slot2, w1) failed: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(slot2GenericDir, "kv.aof")); string(b) != "kv-v1" {
		t.Fatalf("slot2 generic_kv not reset to w1: %q", string(b))
	}
	if b, _ := os.ReadFile(filepath.Join(slot2Mounts["data-root"], "seg.log")); string(b) != "seg-v1" {
		t.Fatalf("slot2 mounted dir not reset to w1: %q", string(b))
	}

	// Apply world snapshot rollback on default -> restores all 3 stores and saves _last backup.
	_, backup, _, err := sup.ApplyWorldSnapshot(ctx, "default", "w1")
	if err != nil || backup != "_last" {
		t.Fatalf("ApplyWorldSnapshot failed: backup=%q err=%v", backup, err)
	}
	if b, _ := os.ReadFile(filepath.Join(nativeActive, "row.txt")); string(b) != "native-v1" {
		t.Fatalf("native_db not restored: %q", string(b))
	}
	if b, _ := os.ReadFile(filepath.Join(genericDir, "kv.aof")); string(b) != "kv-v1" {
		t.Fatalf("generic_kv not restored: %q", string(b))
	}
	if b, _ := os.ReadFile(filepath.Join(mountDir, "seg.log")); string(b) != "seg-v1" {
		t.Fatalf("mounted dir not restored: %q", string(b))
	}

	// Switching to _last recovers the mutated state.
	if _, _, _, err := sup.ApplyWorldSnapshot(ctx, "default", "_last"); err != nil {
		t.Fatalf("ApplyWorldSnapshot(_last) failed: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(mountDir, "seg.log")); string(b) != "seg-v2" {
		t.Fatalf("expected _last to restore seg-v2, got %q", string(b))
	}
}
