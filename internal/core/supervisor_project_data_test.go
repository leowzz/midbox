package core_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/leo/midbox/internal/config"
	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/services/redis"
)

func TestInspectAndManageOrphanedProjectData(t *testing.T) {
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

	if err := sup.CreateProjectWithServices("t01", "temp ns", []string{"redis"}); err != nil {
		t.Fatalf("create t01: %v", err)
	}
	if err := sup.CreateProject("t02", "second temp ns"); err != nil {
		t.Fatalf("create t02: %v", err)
	}

	dataRoot := sup.ConfigSnapshot().DataDir
	// Populate persisted files under t01/redis, t02/redis, and internal _tls directory.
	t01File := filepath.Join(dataRoot, "t01", "redis", "appendonly.aof")
	if err := os.MkdirAll(filepath.Dir(t01File), 0o755); err != nil {
		t.Fatalf("mkdir t01: %v", err)
	}
	if err := os.WriteFile(t01File, []byte("redis-aof-payload"), 0o644); err != nil {
		t.Fatalf("write t01 file: %v", err)
	}

	t02File := filepath.Join(dataRoot, "t02", "redis", "appendonly.aof")
	if err := os.MkdirAll(filepath.Dir(t02File), 0o755); err != nil {
		t.Fatalf("mkdir t02: %v", err)
	}
	if err := os.WriteFile(t02File, []byte("0123456789"), 0o644); err != nil {
		t.Fatalf("write t02 file: %v", err)
	}

	if err := os.MkdirAll(filepath.Join(dataRoot, "_tls"), 0o755); err != nil {
		t.Fatalf("mkdir _tls: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dataRoot, ".hidden"), 0o755); err != nil {
		t.Fatalf("mkdir .hidden: %v", err)
	}

	// Before deletion: both configured projects report usage, no orphaned directories.
	storage, err := sup.InspectProjectStorage()
	if err != nil {
		t.Fatalf("inspect storage before delete: %v", err)
	}
	if len(storage.Orphaned) != 0 {
		t.Fatalf("expected 0 orphaned dirs, got %+v", storage.Orphaned)
	}
	if u := storage.ProjectData["t01"]; !u.Exists || u.SizeBytes != int64(len("redis-aof-payload")) {
		t.Fatalf("unexpected t01 usage: %+v", u)
	}
	if u := storage.ProjectData["default"]; u.Exists {
		t.Fatalf("expected default usage not to exist yet, got %+v", u)
	}

	// Delete t01 and t02 WITHOUT purging data.
	if err := sup.DeleteProject(context.Background(), "t01", false); err != nil {
		t.Fatalf("delete t01: %v", err)
	}
	if err := sup.DeleteProject(context.Background(), "t02", false); err != nil {
		t.Fatalf("delete t02: %v", err)
	}

	// Now t01 and t02 must appear as orphaned; _tls and .hidden must be ignored.
	storage, err = sup.InspectProjectStorage()
	if err != nil {
		t.Fatalf("inspect storage after delete: %v", err)
	}
	if len(storage.Orphaned) != 2 {
		t.Fatalf("expected 2 orphaned dirs, got %+v", storage.Orphaned)
	}
	if storage.Orphaned[0].Name != "t01" || !reflect.DeepEqual(storage.Orphaned[0].Services, []string{"redis"}) {
		t.Fatalf("unexpected first orphaned entry: %+v", storage.Orphaned[0])
	}
	if storage.Orphaned[0].SizeBytes != int64(len("redis-aof-payload")) {
		t.Fatalf("unexpected t01 orphaned size: %d", storage.Orphaned[0].SizeBytes)
	}
	if storage.Orphaned[1].Name != "t02" {
		t.Fatalf("unexpected second orphaned entry: %+v", storage.Orphaned[1])
	}

	// Safety guards: reject active/configured namespace (case-insensitive), _tls, and traversal names.
	for _, bad := range []string{"default", "DEFAULT", "_tls", ".hidden", "../escape", "a/b"} {
		if err := sup.DeleteOrphanedProjectData(bad); err == nil {
			t.Fatalf("expected error deleting %q, got nil", bad)
		}
	}

	// Restoring t01 by recreating the namespace must re-attach the directory and preserve data.
	if err := sup.CreateProjectWithServices("t01", "", storage.Orphaned[0].Services); err != nil {
		t.Fatalf("restore t01: %v", err)
	}
	if data, err := os.ReadFile(t01File); err != nil || string(data) != "redis-aof-payload" {
		t.Fatalf("expected restored t01 data file intact, got %q err=%v", string(data), err)
	}
	if err := sup.DeleteOrphanedProjectData("t01"); err == nil {
		t.Fatalf("expected error deleting re-attached namespace t01")
	}

	// Permanently delete orphaned t02 directory.
	if err := sup.DeleteOrphanedProjectData("t02"); err != nil {
		t.Fatalf("delete orphaned t02: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataRoot, "t02")); !os.IsNotExist(err) {
		t.Fatalf("expected t02 dir removed, stat err=%v", err)
	}

	// Storage overview should now have 0 orphaned directories.
	storage, err = sup.InspectProjectStorage()
	if err != nil {
		t.Fatalf("inspect storage final: %v", err)
	}
	if len(storage.Orphaned) != 0 {
		t.Fatalf("expected 0 orphaned dirs after restore+delete, got %+v", storage.Orphaned)
	}
}
