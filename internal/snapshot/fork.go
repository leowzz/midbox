package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

// ImportAsActive atomically clones srcDir into this manager's active/ directory
// and optionally records the same state as a local baseline snapshot (when
// localSnapName is non-empty). On CoW filesystems both clones share extents.
func (m *Manager) ImportAsActive(ctx context.Context, srcDir, localSnapName, engine, version, desc string) (*SnapshotMeta, error) {
	if m.serviceDataDir == "" {
		return nil, ErrEmptyDataDir
	}
	if localSnapName != "" {
		if err := validateCreateName(localSnapName); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	srcDir = filepath.Clean(srcDir)
	srcInfo, err := os.Stat(srcDir)
	if err != nil {
		return nil, fmt.Errorf("stat fork source dir %q: %w", srcDir, err)
	}
	if !srcInfo.IsDir() {
		return nil, fmt.Errorf("fork source path %q is not a directory", srcDir)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := os.MkdirAll(m.serviceDataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create target data dir: %w", err)
	}
	if err := os.MkdirAll(m.SnapshotsDir(), 0o755); err != nil {
		return nil, fmt.Errorf("create target snapshots dir: %w", err)
	}

	stagingActive, err := uniqueTempPath(m.serviceDataDir, ".staging-fork-")
	if err != nil {
		return nil, err
	}
	cloneMode, err := m.cloneFn(ctx, srcDir, stagingActive)
	if err != nil {
		_ = removeAllForce(stagingActive)
		return nil, fmt.Errorf("clone fork into active dir: %w", err)
	}

	sizeBytes, err := dirSizeBytes(stagingActive)
	if err != nil {
		_ = removeAllForce(stagingActive)
		return nil, err
	}

	var stagingSnap string
	var targetSnapDir string
	if localSnapName != "" {
		targetSnapDir = filepath.Join(m.SnapshotsDir(), localSnapName)
		stagingSnap, err = uniqueTempPath(m.SnapshotsDir(), ".staging-fork-snap-")
		if err != nil {
			_ = removeAllForce(stagingActive)
			return nil, err
		}
		if _, err := m.cloneFn(ctx, stagingActive, stagingSnap); err != nil {
			_ = removeAllForce(stagingActive)
			_ = removeAllForce(stagingSnap)
			return nil, fmt.Errorf("clone fork baseline snapshot %q: %w", localSnapName, err)
		}
	}

	activeDir := m.ActiveDir()
	var backupDir string
	if _, statErr := os.Stat(activeDir); statErr == nil {
		backupDir, err = uniqueTempPath(m.serviceDataDir, ".backup-fork-")
		if err != nil {
			_ = removeAllForce(stagingActive)
			if stagingSnap != "" {
				_ = removeAllForce(stagingSnap)
			}
			return nil, err
		}
		if err := os.Rename(activeDir, backupDir); err != nil {
			_ = removeAllForce(stagingActive)
			if stagingSnap != "" {
				_ = removeAllForce(stagingSnap)
			}
			return nil, fmt.Errorf("backup existing active dir: %w", err)
		}
	}

	if err := os.Rename(stagingActive, activeDir); err != nil {
		_ = removeAllForce(stagingActive)
		if stagingSnap != "" {
			_ = removeAllForce(stagingSnap)
		}
		if backupDir != "" {
			_ = os.Rename(backupDir, activeDir)
		}
		return nil, fmt.Errorf("commit forked active dir: %w", err)
	}

	meta := SnapshotMeta{
		Name:        localSnapName,
		Description: desc,
		Engine:      engine,
		Version:     version,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   sizeBytes,
		CloneMode:   cloneMode,
		Active:      localSnapName != "",
	}

	if localSnapName != "" {
		_ = removeAllForce(targetSnapDir)
		if err := os.Rename(stagingSnap, targetSnapDir); err != nil {
			_ = removeAllForce(stagingSnap)
			_ = removeAllForce(activeDir)
			if backupDir != "" {
				_ = os.Rename(backupDir, activeDir)
			}
			return nil, fmt.Errorf("commit fork baseline snapshot %q: %w", localSnapName, err)
		}
		store, err := m.loadMeta()
		if err != nil {
			return nil, err
		}
		store.Snapshots[localSnapName] = meta
		store.ActiveSnapshot = localSnapName
		if err := m.saveMeta(store); err != nil {
			return nil, err
		}
	}

	if backupDir != "" {
		_ = removeAllForce(backupDir)
	}
	_ = fsutil.SyncDir(m.serviceDataDir)
	return &meta, nil
}

// ImportSnapshotDir clones srcDir into snapshots/<name> atomically and updates meta.json
// without modifying the live active/ directory.
func (m *Manager) ImportSnapshotDir(ctx context.Context, srcDir, name, engine, version, desc string, overwrite bool) (*SnapshotMeta, error) {
	if m.serviceDataDir == "" {
		return nil, ErrEmptyDataDir
	}
	if err := validateCreateName(name); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := os.MkdirAll(m.SnapshotsDir(), 0o755); err != nil {
		return nil, fmt.Errorf("create snapshots dir: %w", err)
	}
	store, err := m.loadMeta()
	if err != nil {
		return nil, err
	}
	targetDir := filepath.Join(m.SnapshotsDir(), name)
	_, metaExists := store.Snapshots[name]
	_, statErr := os.Stat(targetDir)
	dirExists := statErr == nil
	if (metaExists || dirExists) && !overwrite {
		return nil, fmt.Errorf("%w: %s", ErrSnapshotExists, name)
	}

	stagingDir, err := uniqueTempPath(m.SnapshotsDir(), ".staging-import-")
	if err != nil {
		return nil, err
	}
	cloneMode, err := m.cloneFn(ctx, filepath.Clean(srcDir), stagingDir)
	if err != nil {
		_ = removeAllForce(stagingDir)
		return nil, fmt.Errorf("clone imported snapshot %q: %w", name, err)
	}
	sizeBytes, err := dirSizeBytes(stagingDir)
	if err != nil {
		_ = removeAllForce(stagingDir)
		return nil, err
	}

	var replacedDir string
	if dirExists {
		replacedDir, err = uniqueTempPath(m.SnapshotsDir(), ".replaced-")
		if err != nil {
			_ = removeAllForce(stagingDir)
			return nil, err
		}
		if err := os.Rename(targetDir, replacedDir); err != nil {
			_ = removeAllForce(stagingDir)
			return nil, fmt.Errorf("stage existing snapshot for overwrite: %w", err)
		}
	}
	if err := os.Rename(stagingDir, targetDir); err != nil {
		_ = removeAllForce(stagingDir)
		if replacedDir != "" {
			_ = os.Rename(replacedDir, targetDir)
		}
		return nil, fmt.Errorf("commit imported snapshot %q: %w", name, err)
	}

	meta := SnapshotMeta{
		Name:        name,
		Description: desc,
		Engine:      engine,
		Version:     version,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   sizeBytes,
		CloneMode:   cloneMode,
		Active:      store.ActiveSnapshot == name,
	}
	store.Snapshots[name] = meta
	if err := m.saveMeta(store); err != nil {
		_ = removeAllForce(targetDir)
		if replacedDir != "" {
			_ = os.Rename(replacedDir, targetDir)
		}
		return nil, err
	}
	if replacedDir != "" {
		_ = removeAllForce(replacedDir)
	}
	_ = fsutil.SyncDir(m.SnapshotsDir())
	return &meta, nil
}
