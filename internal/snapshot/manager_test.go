package snapshot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCreateListGetApplyDelete(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	mgr := NewManager(dataDir)

	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}
	if err := os.Chmod(mgr.ActiveDir(), 0o700); err != nil {
		t.Fatalf("chmod active dir: %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "PG_VERSION"), "18\n", 0o600)
	writeFile(t, filepath.Join(mgr.ActiveDir(), "base", "data.bin"), "version-1-payload", 0o644)

	meta1, err := mgr.Create(ctx, "clean", CreateOptions{
		Description: "initial state",
		Engine:      "postgres",
		Version:     "18",
		System:      true,
	})
	if err != nil {
		t.Fatalf("Create(clean): %v", err)
	}
	if meta1.Name != "clean" || !meta1.System || !meta1.Active {
		t.Fatalf("unexpected meta1: %+v", meta1)
	}
	if meta1.Engine != "postgres" || meta1.Version != "18" || meta1.Description != "initial state" {
		t.Fatalf("unexpected meta1 fields: %+v", meta1)
	}
	wantSize := int64(len("18\n") + len("version-1-payload"))
	if meta1.SizeBytes != wantSize {
		t.Fatalf("SizeBytes = %d, want %d", meta1.SizeBytes, wantSize)
	}
	if meta1.CloneMode != CloneModeCoW && meta1.CloneMode != CloneModeCopy {
		t.Fatalf("unexpected CloneMode: %q", meta1.CloneMode)
	}
	t.Logf("observed clone mode on %s/%s: %s", runtime.GOOS, runtime.GOARCH, meta1.CloneMode)

	// Mutate active dir and create a second snapshot.
	time.Sleep(15 * time.Millisecond)
	writeFile(t, filepath.Join(mgr.ActiveDir(), "base", "data.bin"), "version-2-much-longer-payload", 0o644)
	writeFile(t, filepath.Join(mgr.ActiveDir(), "extra.txt"), "extra", 0o644)

	meta2, err := mgr.Create(ctx, "v2", CreateOptions{
		Description: "after seed",
		Engine:      "postgres",
		Version:     "18",
	})
	if err != nil {
		t.Fatalf("Create(v2): %v", err)
	}
	if meta2.SizeBytes <= meta1.SizeBytes {
		t.Fatalf("expected v2 size (%d) > clean size (%d)", meta2.SizeBytes, meta1.SizeBytes)
	}

	// List must return newest-first with Active marked accurately.
	list, activeName, err := mgr.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if activeName != "v2" || mgr.ActiveSnapshotName() != "v2" {
		t.Fatalf("activeName = %q / %q, want v2", activeName, mgr.ActiveSnapshotName())
	}
	if len(list) != 2 || list[0].Name != "v2" || list[1].Name != "clean" {
		t.Fatalf("unexpected list order: %+v", list)
	}
	if !list[0].Active || list[1].Active {
		t.Fatalf("unexpected active flags: %+v", list)
	}

	// Get individual snapshot.
	got, err := mgr.Get("clean")
	if err != nil {
		t.Fatalf("Get(clean): %v", err)
	}
	if got.Active {
		t.Fatalf("clean should not be active")
	}

	// Apply "clean" without backup and verify active directory rolled back cleanly.
	applied, backupName, err := mgr.Apply(ctx, "clean", ApplyOptions{KeepBackup: false})
	if err != nil {
		t.Fatalf("Apply(clean): %v", err)
	}
	if applied.Name != "clean" || !applied.Active {
		t.Fatalf("unexpected applied meta: %+v", applied)
	}
	if backupName != "" {
		t.Fatalf("expected empty backupName when KeepBackup=false, got %q", backupName)
	}
	if mgr.ActiveSnapshotName() != "clean" {
		t.Fatalf("ActiveSnapshotName = %q, want clean", mgr.ActiveSnapshotName())
	}
	if gotData := readFile(t, filepath.Join(mgr.ActiveDir(), "base", "data.bin")); gotData != "version-1-payload" {
		t.Fatalf("active data.bin = %q, want version-1-payload", gotData)
	}
	if _, err := os.Stat(filepath.Join(mgr.ActiveDir(), "extra.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("extra.txt should not exist after applying clean, err=%v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(mgr.ActiveDir())
		if err != nil {
			t.Fatalf("stat active dir: %v", err)
		}
		if info.Mode().Perm() != 0o700 {
			t.Fatalf("active dir perm = %o, want 0700", info.Mode().Perm())
		}
	}

	// Delete active snapshot clears active marker.
	if err := mgr.Delete("clean"); err != nil {
		t.Fatalf("Delete(clean): %v", err)
	}
	if mgr.ActiveSnapshotName() != "" {
		t.Fatalf("ActiveSnapshotName should be empty after deleting active snapshot, got %q", mgr.ActiveSnapshotName())
	}
	if _, err := mgr.Get("clean"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("Get(clean) after delete = %v, want ErrSnapshotNotFound", err)
	}
	if err := mgr.Delete("clean"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("second Delete(clean) = %v, want ErrSnapshotNotFound", err)
	}

	assertNoTempDirs(t, dataDir)
	assertNoTempDirs(t, mgr.SnapshotsDir())
}

func TestOverwriteVsConflict(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(t.TempDir())
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "state.txt"), "first", 0o644)
	if _, err := mgr.Create(ctx, "snap1", CreateOptions{Description: "v1"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "state.txt"), "second-state", 0o644)
	if _, err := mgr.Create(ctx, "snap1", CreateOptions{Overwrite: false}); !errors.Is(err, ErrSnapshotExists) {
		t.Fatalf("Create without Overwrite err = %v, want ErrSnapshotExists", err)
	}

	// Existing snapshot content must remain untouched after conflict.
	if got := readFile(t, filepath.Join(mgr.SnapshotsDir(), "snap1", "state.txt")); got != "first" {
		t.Fatalf("snap1 content mutated on conflict: %q", got)
	}

	meta, err := mgr.Create(ctx, "snap1", CreateOptions{Description: "v2", Overwrite: true})
	if err != nil {
		t.Fatalf("Create with Overwrite: %v", err)
	}
	if meta.Description != "v2" || meta.SizeBytes != int64(len("second-state")) {
		t.Fatalf("unexpected overwritten meta: %+v", meta)
	}
	if got := readFile(t, filepath.Join(mgr.SnapshotsDir(), "snap1", "state.txt")); got != "second-state" {
		t.Fatalf("snap1 content = %q, want second-state", got)
	}
}

func TestInvalidSnapshotNames(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(t.TempDir())
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}

	invalidCreate := []string{
		"",
		".",
		"..",
		"../escape",
		"foo/bar",
		"foo\\bar",
		"-leading-dash",
		".leading-dot",
		"_leading-underscore",
		"_last", // reserved for KeepBackup
		"has space",
		"bad@char",
		strings.Repeat("a", 65),
	}

	for _, name := range invalidCreate {
		if _, err := mgr.Create(ctx, name, CreateOptions{}); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Create(%q) err = %v, want ErrInvalidName", name, err)
		}
	}

	invalidLookup := []string{
		"",
		".",
		"..",
		"../etc",
		"a/b",
		"_other",
		strings.Repeat("z", 65),
	}
	for _, name := range invalidLookup {
		if _, err := mgr.Get(name); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Get(%q) err = %v, want ErrInvalidName", name, err)
		}
		if _, _, err := mgr.Apply(ctx, name, ApplyOptions{}); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Apply(%q) err = %v, want ErrInvalidName", name, err)
		}
		if err := mgr.Delete(name); !errors.Is(err, ErrInvalidName) {
			t.Errorf("Delete(%q) err = %v, want ErrInvalidName", name, err)
		}
	}

	// Valid boundary names: 1 char and 64 chars with allowed punctuation.
	validNames := []string{
		"a",
		"0",
		"v1.2_3-rc1",
		"A" + strings.Repeat("b", 63),
	}
	for _, name := range validNames {
		if _, err := mgr.Create(ctx, name, CreateOptions{}); err != nil {
			t.Errorf("Create(%q) unexpected error: %v", name, err)
		}
	}
}

func TestSymlinkAndPermissionPreservation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits and unprivileged symlinks differ on Windows")
	}

	runCheck := func(t *testing.T, name string, forcePureGo bool) {
		t.Helper()
		ctx := context.Background()
		mgr := NewManager(t.TempDir())
		if forcePureGo {
			mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
				if err := copyDirPureGo(ctx, src, dst); err != nil {
					return "", err
				}
				return CloneModeCopy, nil
			}
		}

		if err := mgr.EnsureActiveDir(); err != nil {
			t.Fatalf("EnsureActiveDir: %v", err)
		}
		active := mgr.ActiveDir()

		writeFile(t, filepath.Join(active, "secret.key"), "top-secret", 0o600)
		writeFile(t, filepath.Join(active, "run.sh"), "#!/bin/sh\necho ok\n", 0o755)
		if err := os.MkdirAll(filepath.Join(active, "empty_dir"), 0o750); err != nil {
			t.Fatalf("mkdir empty_dir: %v", err)
		}
		roDir := filepath.Join(active, "ro_dir")
		writeFile(t, filepath.Join(roDir, "ro.txt"), "readonly", 0o444)
		if err := os.Chmod(roDir, 0o555); err != nil {
			t.Fatalf("chmod ro_dir: %v", err)
		}
		t.Cleanup(func() { _ = removeAllForce(mgr.ActiveDir()); _ = removeAllForce(mgr.SnapshotsDir()) })

		if err := os.Symlink("secret.key", filepath.Join(active, "rel_link")); err != nil {
			t.Fatalf("symlink rel_link: %v", err)
		}
		if err := os.Symlink("/nonexistent/dangling/target", filepath.Join(active, "dangling_link")); err != nil {
			t.Fatalf("symlink dangling_link: %v", err)
		}

		meta, err := mgr.Create(ctx, name, CreateOptions{})
		if err != nil {
			t.Fatalf("Create(%s): %v", name, err)
		}
		if forcePureGo && meta.CloneMode != CloneModeCopy {
			t.Fatalf("CloneMode = %q, want copy", meta.CloneMode)
		}

		// Wipe active dir and apply snapshot to verify both clone directions.
		if err := removeAllForce(active); err != nil {
			t.Fatalf("remove active: %v", err)
		}
		if err := mgr.EnsureActiveDir(); err != nil {
			t.Fatalf("EnsureActiveDir: %v", err)
		}
		if _, _, err := mgr.Apply(ctx, name, ApplyOptions{}); err != nil {
			t.Fatalf("Apply(%s): %v", name, err)
		}

		assertMode(t, filepath.Join(active, "secret.key"), 0o600)
		assertMode(t, filepath.Join(active, "run.sh"), 0o755)
		assertMode(t, filepath.Join(active, "empty_dir"), 0o750)
		assertMode(t, filepath.Join(active, "ro_dir"), 0o555)
		assertMode(t, filepath.Join(active, "ro_dir", "ro.txt"), 0o444)

		relTarget, err := os.Readlink(filepath.Join(active, "rel_link"))
		if err != nil || relTarget != "secret.key" {
			t.Fatalf("rel_link = %q (err=%v), want secret.key", relTarget, err)
		}
		danglingTarget, err := os.Readlink(filepath.Join(active, "dangling_link"))
		if err != nil || danglingTarget != "/nonexistent/dangling/target" {
			t.Fatalf("dangling_link = %q (err=%v), want /nonexistent/dangling/target", danglingTarget, err)
		}
		if got := readFile(t, filepath.Join(active, "ro_dir", "ro.txt")); got != "readonly" {
			t.Fatalf("ro.txt = %q, want readonly", got)
		}
	}

	t.Run("platform", func(t *testing.T) { runCheck(t, "plat", false) })
	t.Run("pure-go-fallback", func(t *testing.T) { runCheck(t, "purego", true) })
}

func TestQuiesceHooksOrderingAndCleanup(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(t.TempDir())
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}
	writeFile(t, filepath.Join(mgr.ActiveDir(), "f.txt"), "hello", 0o644)

	var events []string
	origClone := mgr.cloneFn
	mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
		events = append(events, "clone")
		return origClone(ctx, src, dst)
	}

	_, err := mgr.Create(ctx, "s1", CreateOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error {
				events = append(events, "create-before")
				return nil
			},
			After: func(ctx context.Context) error {
				events = append(events, "create-after")
				// Verify no deadlock calling read methods inside hook.
				if mgr.ActiveSnapshotName() != "s1" {
					return fmt.Errorf("expected active snapshot s1 in after hook, got %q", mgr.ActiveSnapshotName())
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Create(s1): %v", err)
	}
	wantCreate := []string{"create-before", "clone", "create-after"}
	if !reflect.DeepEqual(events, wantCreate) {
		t.Fatalf("Create hook order = %v, want %v", events, wantCreate)
	}

	// Create failure during clone MUST still execute Hooks.After.
	events = nil
	cloneErr := errors.New("simulated clone failure")
	mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
		events = append(events, "clone-fail")
		return "", cloneErr
	}
	_, err = mgr.Create(ctx, "s2", CreateOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error {
				events = append(events, "before")
				return nil
			},
			After: func(ctx context.Context) error {
				events = append(events, "after")
				return nil
			},
		},
	})
	if !errors.Is(err, cloneErr) {
		t.Fatalf("Create error = %v, want %v", err, cloneErr)
	}
	if !reflect.DeepEqual(events, []string{"before", "clone-fail", "after"}) {
		t.Fatalf("Create fail hook order = %v", events)
	}

	// Before hook failure must NOT call clone or After.
	events = nil
	beforeErr := errors.New("stop failed")
	_, err = mgr.Create(ctx, "s3", CreateOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error {
				events = append(events, "before-fail")
				return beforeErr
			},
			After: func(ctx context.Context) error {
				events = append(events, "after-unexpected")
				return nil
			},
		},
	})
	if !errors.Is(err, beforeErr) {
		t.Fatalf("Create before error = %v, want %v", err, beforeErr)
	}
	if !reflect.DeepEqual(events, []string{"before-fail"}) {
		t.Fatalf("Create before-fail events = %v", events)
	}

	// Apply hook ordering.
	events = nil
	mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
		events = append(events, "apply-clone")
		return origClone(ctx, src, dst)
	}
	_, _, err = mgr.Apply(ctx, "s1", ApplyOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error {
				events = append(events, "apply-before")
				return nil
			},
			After: func(ctx context.Context) error {
				events = append(events, "apply-after")
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply(s1): %v", err)
	}
	wantApply := []string{"apply-before", "apply-clone", "apply-after"}
	if !reflect.DeepEqual(events, wantApply) {
		t.Fatalf("Apply hook order = %v, want %v", events, wantApply)
	}
}

func TestApplyFailureRestoresPreviousActive(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	mgr := NewManager(dataDir)
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "db.dat"), "snapshot-v1", 0o644)
	if _, err := mgr.Create(ctx, "v1", CreateOptions{}); err != nil {
		t.Fatalf("Create(v1): %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "db.dat"), "current-live-v2", 0o644)
	writeFile(t, filepath.Join(mgr.ActiveDir(), "precious.txt"), "do-not-lose", 0o644)
	if _, err := mgr.Create(ctx, "v2", CreateOptions{}); err != nil {
		t.Fatalf("Create(v2): %v", err)
	}

	afterErr := errors.New("postgres failed to restart")
	_, backupName, err := mgr.Apply(ctx, "v1", ApplyOptions{
		KeepBackup: true,
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error { return nil },
			After: func(ctx context.Context) error {
				// Confirm active dir was swapped to v1 when After runs.
				if got := readFile(t, filepath.Join(mgr.ActiveDir(), "db.dat")); got != "snapshot-v1" {
					t.Errorf("during After hook db.dat = %q, want snapshot-v1", got)
				}
				return afterErr
			},
		},
	})
	if !errors.Is(err, afterErr) {
		t.Fatalf("Apply error = %v, want %v", err, afterErr)
	}
	if backupName != "" {
		t.Fatalf("backupName = %q, want empty on failure", backupName)
	}

	// Previous active directory and active snapshot marker must be completely restored.
	if got := readFile(t, filepath.Join(mgr.ActiveDir(), "db.dat")); got != "current-live-v2" {
		t.Fatalf("restored db.dat = %q, want current-live-v2", got)
	}
	if got := readFile(t, filepath.Join(mgr.ActiveDir(), "precious.txt")); got != "do-not-lose" {
		t.Fatalf("restored precious.txt = %q, want do-not-lose", got)
	}
	if mgr.ActiveSnapshotName() != "v2" {
		t.Fatalf("ActiveSnapshotName = %q, want v2 after rollback", mgr.ActiveSnapshotName())
	}
	if _, err := mgr.Get(BackupSnapshotName); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("_last should not exist after failed apply, err=%v", err)
	}
	assertNoTempDirs(t, dataDir)
}

func TestKeepBackupLastRoundTrip(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	mgr := NewManager(dataDir)
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}

	writeFile(t, filepath.Join(mgr.ActiveDir(), "state.txt"), "state-A", 0o644)
	if _, err := mgr.Create(ctx, "snapA", CreateOptions{Engine: "postgres", Version: "18"}); err != nil {
		t.Fatalf("Create(snapA): %v", err)
	}

	// Mutate active to state-B (unsaved).
	writeFile(t, filepath.Join(mgr.ActiveDir(), "state.txt"), "state-B-unsaved", 0o644)

	// Apply snapA with KeepBackup -> _last should hold state-B-unsaved.
	applied, backupName, err := mgr.Apply(ctx, "snapA", ApplyOptions{KeepBackup: true})
	if err != nil {
		t.Fatalf("Apply(snapA): %v", err)
	}
	if applied.Name != "snapA" || backupName != BackupSnapshotName {
		t.Fatalf("applied=%+v backupName=%q", applied, backupName)
	}
	if got := readFile(t, filepath.Join(mgr.ActiveDir(), "state.txt")); got != "state-A" {
		t.Fatalf("active state = %q, want state-A", got)
	}

	lastMeta, err := mgr.Get(BackupSnapshotName)
	if err != nil {
		t.Fatalf("Get(_last): %v", err)
	}
	if !lastMeta.System || lastMeta.SizeBytes != int64(len("state-B-unsaved")) {
		t.Fatalf("unexpected _last meta: %+v", lastMeta)
	}

	// Roll back to _last with KeepBackup -> active returns to state-B-unsaved and _last now holds state-A!
	// Because _last was overwritten with state-A, ActiveSnapshotName must be cleared and applied.Active must be false.
	applied2, backupName2, err := mgr.Apply(ctx, BackupSnapshotName, ApplyOptions{KeepBackup: true})
	if err != nil {
		t.Fatalf("Apply(_last): %v", err)
	}
	if backupName2 != BackupSnapshotName {
		t.Fatalf("backupName2 = %q, want _last", backupName2)
	}
	if applied2.Active {
		t.Fatalf("applied2.Active = true, want false when _last was overwritten")
	}
	if mgr.ActiveSnapshotName() != "" {
		t.Fatalf("ActiveSnapshotName = %q, want empty when _last was overwritten", mgr.ActiveSnapshotName())
	}
	lastAfter, err := mgr.Get(BackupSnapshotName)
	if err != nil {
		t.Fatalf("Get(_last) after roundtrip: %v", err)
	}
	if lastAfter.Active {
		t.Fatalf("new _last must not be marked Active")
	}
	if got := readFile(t, filepath.Join(mgr.ActiveDir(), "state.txt")); got != "state-B-unsaved" {
		t.Fatalf("active after applying _last = %q, want state-B-unsaved", got)
	}
	if got := readFile(t, filepath.Join(mgr.SnapshotsDir(), BackupSnapshotName, "state.txt")); got != "state-A" {
		t.Fatalf("new _last content = %q, want state-A", got)
	}

	// Deleting _last is permitted.
	if err := mgr.Delete(BackupSnapshotName); err != nil {
		t.Fatalf("Delete(_last): %v", err)
	}
	assertNoTempDirs(t, dataDir)
	assertNoTempDirs(t, mgr.SnapshotsDir())
}

func TestConcurrentOperationsRaceSafety(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(t.TempDir())
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}
	writeFile(t, filepath.Join(mgr.ActiveDir(), "seed.txt"), "seed", 0o644)

	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	for i := 0; i < 6; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprintf("snap-%d", i)
			if _, err := mgr.Create(ctx, name, CreateOptions{Overwrite: true}); err != nil {
				errCh <- err
				return
			}
			if _, _, err := mgr.List(); err != nil {
				errCh <- err
				return
			}
			_ = mgr.ActiveSnapshotName()
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent op failed: %v", err)
	}

	list, _, err := mgr.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 6 {
		t.Fatalf("len(list) = %d, want 6", len(list))
	}
}

func TestHooksAfterReceivesNonCanceledContext(t *testing.T) {
	mgr := NewManager(t.TempDir())
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}
	writeFile(t, filepath.Join(mgr.ActiveDir(), "f.txt"), "initial", 0o644)
	if _, err := mgr.Create(context.Background(), "base", CreateOptions{}); err != nil {
		t.Fatalf("Create(base): %v", err)
	}

	type ctxKey struct{}

	// 1. Create: caller ctx canceled during cloneFn -> Hooks.After still sees ctx.Err() == nil and preserves values.
	createCtx, cancelCreate := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "create-val"))
	defer cancelCreate()
	mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
		cancelCreate()
		return "", ctx.Err()
	}

	var createAfterCalled bool
	var createAfterErr error
	var createAfterVal any
	_, err := mgr.Create(createCtx, "canceled-create", CreateOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error { return nil },
			After: func(ctx context.Context) error {
				createAfterCalled = true
				createAfterErr = ctx.Err()
				createAfterVal = ctx.Value(ctxKey{})
				return nil
			},
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Create err = %v, want context.Canceled", err)
	}
	if !createAfterCalled || createAfterErr != nil || createAfterVal != "create-val" {
		t.Fatalf("Create After hook: called=%v ctxErr=%v val=%v", createAfterCalled, createAfterErr, createAfterVal)
	}

	// 2. Apply: caller ctx canceled during cloneFn -> Hooks.After still sees ctx.Err() == nil and preserves values.
	applyCtx, cancelApply := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "apply-val"))
	defer cancelApply()
	mgr.cloneFn = func(ctx context.Context, src, dst string) (string, error) {
		cancelApply()
		return "", ctx.Err()
	}

	var applyAfterCalled bool
	var applyAfterErr error
	var applyAfterVal any
	_, _, err = mgr.Apply(applyCtx, "base", ApplyOptions{
		Hooks: QuiesceHooks{
			Before: func(ctx context.Context) error { return nil },
			After: func(ctx context.Context) error {
				applyAfterCalled = true
				applyAfterErr = ctx.Err()
				applyAfterVal = ctx.Value(ctxKey{})
				return nil
			},
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply err = %v, want context.Canceled", err)
	}
	if !applyAfterCalled || applyAfterErr != nil || applyAfterVal != "apply-val" {
		t.Fatalf("Apply After hook: called=%v ctxErr=%v val=%v", applyAfterCalled, applyAfterErr, applyAfterVal)
	}
}

func writeFile(t *testing.T, path, content string, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), perm); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, perm); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b)
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s perm = %o, want %o", path, got, want)
	}
}

func assertNoTempDirs(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			t.Fatalf("unexpected leftover temp entry %q in %s", e.Name(), dir)
		}
	}
}

func TestEnsureActiveDirRecoversInterruptedApply(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, ".backup-apply-deadbeef")
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(backupDir, "data.txt"), "precious", 0o644)
	stagingDir := filepath.Join(root, ".staging-apply-cafebabe")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(root)
	if err := mgr.EnsureActiveDir(); err != nil {
		t.Fatalf("EnsureActiveDir: %v", err)
	}
	if got := readFile(t, filepath.Join(mgr.ActiveDir(), "data.txt")); got != "precious" {
		t.Fatalf("recovered data = %q, want precious", got)
	}
	if _, err := os.Stat(stagingDir); !os.IsNotExist(err) {
		t.Fatalf("expected stale staging dir removed")
	}
}
