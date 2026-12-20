package fsutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAtomicWriteFileAndSyncDir(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "sub", "data.json")
	if err := WriteJSONAtomic(target, map[string]string{"ok": "yes"}, 0o600); err != nil {
		t.Fatalf("WriteJSONAtomic: %v", err)
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		t.Fatalf("unexpected content: %q", string(raw))
	}
	if err := SyncDir(filepath.Dir(target)); err != nil {
		t.Fatalf("SyncDir: %v", err)
	}
}

func TestRemoveStaleTempFiles(t *testing.T) {
	dir := t.TempDir()
	keep := filepath.Join(dir, "keep.json")
	tmp1 := filepath.Join(dir, ".tmp-123")
	tmp2 := filepath.Join(dir, "data.json.tmp")
	for _, p := range []string{keep, tmp1, tmp2} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	RemoveStaleTempFiles(dir, []string{".tmp-"}, []string{".tmp"})
	if _, err := os.Stat(keep); err != nil {
		t.Fatalf("expected keep file to remain: %v", err)
	}
	if _, err := os.Stat(tmp1); !os.IsNotExist(err) {
		t.Fatalf("expected tmp1 removed")
	}
	if _, err := os.Stat(tmp2); !os.IsNotExist(err) {
		t.Fatalf("expected tmp2 removed")
	}
}
