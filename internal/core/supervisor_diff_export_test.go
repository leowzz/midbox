package core_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

type stubPhase3Service struct {
	stubWorldNativeService
	majorVer string
	rows     int64
	hash     string
	hits     []core.CanaryHit
}

func (s *stubPhase3Service) ResolveSnapshotArchive(dataDir string, _ map[string]any, name string) (*core.SnapshotArchiveInfo, error) {
	mgr := snapshot.NewManager(dataDir)
	if _, err := mgr.Get(name); err != nil {
		return nil, err
	}
	return &core.SnapshotArchiveInfo{
		SnapshotDir: filepath.Join(mgr.SnapshotsDir(), name),
		Engine:      s.svcType,
		Version:     s.majorVer,
	}, nil
}

func (s *stubPhase3Service) ImportSnapshotArchive(ctx context.Context, dataDir string, _ map[string]any, name, srcDir string, info core.SnapshotArchiveInfo, overwrite bool) (*core.SnapshotMeta, error) {
	if info.Version != s.majorVer {
		return nil, fmt.Errorf("incompatible version %s != %s", info.Version, s.majorVer)
	}
	m, err := snapshot.NewManager(dataDir).ImportSnapshotDir(ctx, srcDir, name, s.svcType, info.Version, "imported", overwrite)
	if err != nil {
		return nil, err
	}
	return &core.SnapshotMeta{Name: m.Name, Engine: m.Engine, Version: m.Version, SizeBytes: m.SizeBytes, CloneMode: m.CloneMode}, nil
}

func (s *stubPhase3Service) CaptureStateDigest(_ context.Context) (map[string]any, error) {
	return map[string]any{
		"tables": map[string]any{
			"public.facts": map[string]any{"rows": s.rows, "hash": s.hash},
		},
	}, nil
}

func (s *stubPhase3Service) ScanCanaries(_ context.Context, canaries []string, _ int) ([]core.CanaryHit, error) {
	var out []core.CanaryHit
	for _, h := range s.hits {
		for _, c := range canaries {
			if h.Canary == c {
				out = append(out, h)
			}
		}
	}
	return out, nil
}

func TestWorldExportImportDiffAndCanary(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfgMgr, err := config.Load(filepath.Join(dir, "midbox.json"))
	if err != nil {
		t.Fatal(err)
	}

	svc := &stubPhase3Service{
		stubWorldNativeService: stubWorldNativeService{svcType: "mockdb", port: 29301},
		majorVer:               "18",
		rows:                   1,
		hash:                   "h1",
		hits:                   []core.CanaryHit{{Canary: "secret-x", Location: "mockdb:public.facts.body", Snippet: "secret-x"}},
	}
	reg := core.NewRegistry()
	reg.MustRegister(func() core.Service { return svc })
	sup := core.NewSupervisor(cfgMgr, reg, slog.New(slog.NewTextHandler(io.Discard, nil)), "0.1.7")
	defer sup.Shutdown(ctx)

	_ = sup.UpdateProject(ctx, "default", nil, &[]string{"mockdb"}, false)
	if _, errs, err := sup.StartEnabledServices(ctx, "default"); err != nil || len(errs) > 0 {
		t.Fatalf("start failed: err=%v errs=%v", err, errs)
	}
	mountDir := filepath.Join(dir, "files")
	_ = os.MkdirAll(mountDir, 0o755)
	_ = os.WriteFile(filepath.Join(mountDir, "note.txt"), []byte("clean text with file-canary"), 0o644)
	_, _ = sup.SetProjectMount("default", "notes", mountDir)

	activeDir := filepath.Join(cfgMgr.Snapshot().DataDir, "default", "mockdb", "active")
	_ = os.MkdirAll(activeDir, 0o755)
	_ = os.WriteFile(filepath.Join(activeDir, "db.bin"), []byte("v1"), 0o644)

	if _, _, err := sup.CreateWorldSnapshot(ctx, "default", "w1", "base", false); err != nil {
		t.Fatalf("CreateWorldSnapshot failed: %v", err)
	}

	// Mutate service digest + mounted file and diff against w1.
	svc.rows = 2
	svc.hash = "h2"
	_ = os.WriteFile(filepath.Join(mountDir, "note.txt"), []byte("updated"), 0o644)
	diff, err := sup.DiffWorldState(ctx, "default", "w1", "active")
	if err != nil {
		t.Fatalf("DiffWorldState failed: %v", err)
	}
	if !diff.Changed || len(diff.Services["mockdb"].Tables) != 1 || diff.Services["mockdb"].Tables[0].DeltaRows != 1 {
		t.Fatalf("unexpected diff: %+v", diff)
	}
	if len(diff.MountedDirs["notes"].Modified) != 1 || diff.MountedDirs["notes"].Modified[0] != "note.txt" {
		t.Fatalf("expected note.txt modified, got %+v", diff.MountedDirs)
	}

	// Canary scan finds hit inside live service AND mounted file when present,
	// with UTF-8 rune-safe snippet extraction for multi-byte CJK text.
	cjk := strings.Repeat("中文记忆片段测试数据内容", 10) + "file-canary" + strings.Repeat("后续中文文本防截断乱码测试", 10)
	_ = os.WriteFile(filepath.Join(mountDir, "note.txt"), []byte(cjk), 0o644)
	scan, err := sup.ScanWorldCanaries(ctx, "default", []string{"secret-x", "file-canary", "missing-c"}, 10)
	if err != nil {
		t.Fatalf("ScanWorldCanaries failed: %v", err)
	}
	if scan.Clean || scan.TotalHits != 2 || scan.HitsByCanary["missing-c"] != 0 {
		t.Fatalf("unexpected canary scan: %+v", scan)
	}
	for _, h := range scan.Hits {
		if !utf8.ValidString(h.Snippet) || strings.ContainsRune(h.Snippet, utf8.RuneError) {
			t.Fatalf("invalid UTF-8 snippet for %s: %q", h.Location, h.Snippet)
		}
	}

	// Export + Import round-trip.
	archivePath := filepath.Join(dir, "w1.tar.gz")
	exp, err := sup.ExportWorldSnapshot(ctx, "default", "w1", archivePath)
	if err != nil || exp.SHA256 == "" {
		t.Fatalf("ExportWorldSnapshot failed: exp=%+v err=%v", exp, err)
	}
	imp, err := sup.ImportWorldSnapshot(ctx, "default", archivePath, "w1-imp", false)
	if err != nil || imp.Name != "w1-imp" {
		t.Fatalf("ImportWorldSnapshot failed: imp=%+v err=%v", imp, err)
	}

	// Incompatible major version is rejected on import.
	svc.majorVer = "17"
	if _, err := sup.ImportWorldSnapshot(ctx, "default", archivePath, "w1-bad", false); err == nil {
		t.Fatalf("expected incompatible version error on import")
	}
}
