package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestImportAsActiveCreatesBaselineSnapshot(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "state.txt"), []byte("baseline-v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	dstRoot := filepath.Join(t.TempDir(), "forked-svc")
	mgr := NewManager(dstRoot)

	meta, err := mgr.ImportAsActive(ctx, srcDir, "memory-seeded", "mock", "1.0", "forked baseline")
	if err != nil {
		t.Fatalf("ImportAsActive failed: %v", err)
	}
	if meta.Name != "memory-seeded" || !meta.Active {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if got := mgr.ActiveSnapshotName(); got != "memory-seeded" {
		t.Fatalf("ActiveSnapshotName() = %q, want memory-seeded", got)
	}

	// Mutate active/ and verify Apply rolls back cleanly to the forked baseline.
	if err := os.WriteFile(filepath.Join(mgr.ActiveDir(), "state.txt"), []byte("mutated"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, backup, err := mgr.Apply(ctx, "memory-seeded", ApplyOptions{KeepBackup: true}); err != nil {
		t.Fatalf("Apply failed: %v", err)
	} else if backup != BackupSnapshotName {
		t.Fatalf("backup = %q, want %q", backup, BackupSnapshotName)
	}

	data, err := os.ReadFile(filepath.Join(mgr.ActiveDir(), "state.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "baseline-v1" {
		t.Fatalf("active state after rollback = %q, want baseline-v1", string(data))
	}
}
