package snapshot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

// Manager manages Copy-on-Write directory snapshots and fast atomic rollbacks
// for a single MidBox service data directory.
type Manager struct {
	serviceDataDir string
	mu             sync.Mutex
	metaMu         sync.RWMutex
	cloneFn        func(ctx context.Context, src, dst string) (string, error)
}

// NewManager creates a snapshot manager rooted at serviceDataDir.
func NewManager(serviceDataDir string) *Manager {
	cleaned := ""
	if serviceDataDir != "" {
		cleaned = filepath.Clean(serviceDataDir)
	}
	return &Manager{
		serviceDataDir: cleaned,
		cloneFn:        cloneDir,
	}
}

// ActiveDir returns the path to the live service data directory (<serviceDataDir>/active).
func (m *Manager) ActiveDir() string {
	return filepath.Join(m.serviceDataDir, "active")
}

// SnapshotsDir returns the path to the snapshot storage directory (<serviceDataDir>/snapshots).
func (m *Manager) SnapshotsDir() string {
	return filepath.Join(m.serviceDataDir, "snapshots")
}

// EnsureActiveDir creates the active data directory if it does not already exist.
// If a previous Apply crashed after moving active/ aside to .backup-apply-* and
// before swapping the new directory in, EnsureActiveDir recovers the backup.
func (m *Manager) EnsureActiveDir() error {
	if m.serviceDataDir == "" {
		return ErrEmptyDataDir
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.recoverInterruptedOpsLocked()

	if err := os.MkdirAll(m.ActiveDir(), 0o755); err != nil {
		return fmt.Errorf("ensure active dir: %w", err)
	}
	return nil
}

func (m *Manager) recoverInterruptedOpsLocked() {
	entries, err := os.ReadDir(m.serviceDataDir)
	if err != nil {
		return
	}
	activeDir := m.ActiveDir()
	_, activeStatErr := os.Stat(activeDir)
	activeMissing := errors.Is(activeStatErr, os.ErrNotExist)

	var backups []string
	for _, entry := range entries {
		name := entry.Name()
		full := filepath.Join(m.serviceDataDir, name)
		switch {
		case strings.HasPrefix(name, ".backup-apply-"):
			backups = append(backups, full)
		case strings.HasPrefix(name, ".staging-"):
			_ = removeAllForce(full)
		}
	}
	if activeMissing && len(backups) > 0 {
		sort.Strings(backups)
		latest := backups[len(backups)-1]
		if err := os.Rename(latest, activeDir); err == nil {
			_ = fsutil.SyncDir(m.serviceDataDir)
		}
	}
	// Clean up stale staging dirs inside snapshots/ as well.
	if snapEntries, err := os.ReadDir(m.SnapshotsDir()); err == nil {
		for _, entry := range snapEntries {
			if strings.HasPrefix(entry.Name(), ".staging-") {
				_ = removeAllForce(filepath.Join(m.SnapshotsDir(), entry.Name()))
			}
		}
	}
}

// ActiveSnapshotName returns the currently active snapshot name, or empty string if none.
func (m *Manager) ActiveSnapshotName() string {
	if m.serviceDataDir == "" {
		return ""
	}
	store, err := m.loadMeta()
	if err != nil {
		return ""
	}
	return store.ActiveSnapshot
}

// Create snapshots ActiveDir into snapshots/<name> atomically, invoking QuiesceHooks around I/O.
func (m *Manager) Create(ctx context.Context, name string, opts CreateOptions) (retMeta *SnapshotMeta, retErr error) {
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
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat target snapshot dir: %w", statErr)
	}
	dirExists := statErr == nil

	if (metaExists || dirExists) && !opts.Overwrite {
		return nil, fmt.Errorf("%w: %s", ErrSnapshotExists, name)
	}

	activeInfo, err := os.Stat(m.ActiveDir())
	if err != nil {
		return nil, fmt.Errorf("stat active dir: %w", err)
	}
	if !activeInfo.IsDir() {
		return nil, fmt.Errorf("active path %q is not a directory", m.ActiveDir())
	}

	if opts.Hooks.Before != nil {
		if err := opts.Hooks.Before(ctx); err != nil {
			return nil, fmt.Errorf("quiesce before hook: %w", err)
		}
	}

	defer func() {
		if opts.Hooks.After != nil {
			if afterErr := opts.Hooks.After(context.WithoutCancel(ctx)); afterErr != nil {
				wrapped := fmt.Errorf("quiesce after hook: %w", afterErr)
				if retErr != nil {
					retErr = errors.Join(retErr, wrapped)
				} else {
					retErr = wrapped
					retMeta = nil
				}
			}
		}
	}()

	stagingDir, err := uniqueTempPath(m.SnapshotsDir(), ".staging-create-")
	if err != nil {
		return nil, err
	}
	stagingCommitted := false
	defer func() {
		if !stagingCommitted {
			_ = removeAllForce(stagingDir)
		}
	}()

	cloneMode, err := m.cloneFn(ctx, m.ActiveDir(), stagingDir)
	if err != nil {
		return nil, fmt.Errorf("clone active dir: %w", err)
	}

	sizeBytes, err := dirSizeBytes(stagingDir)
	if err != nil {
		return nil, err
	}

	var replacedDir string
	if dirExists {
		replacedDir, err = uniqueTempPath(m.SnapshotsDir(), ".replaced-")
		if err != nil {
			return nil, err
		}
		if err := os.Rename(targetDir, replacedDir); err != nil {
			return nil, fmt.Errorf("stage existing snapshot for overwrite: %w", err)
		}
	}

	if err := os.Rename(stagingDir, targetDir); err != nil {
		if replacedDir != "" {
			_ = os.Rename(replacedDir, targetDir)
		}
		return nil, fmt.Errorf("commit snapshot dir: %w", err)
	}
	stagingCommitted = true

	meta := SnapshotMeta{
		Name:        name,
		Description: opts.Description,
		Engine:      opts.Engine,
		Version:     opts.Version,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   sizeBytes,
		CloneMode:   cloneMode,
		System:      opts.System,
		Active:      true,
	}

	store.Snapshots[name] = meta
	store.ActiveSnapshot = name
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

	return &meta, nil
}

// Apply restores the named snapshot into ActiveDir atomically.
// If opts.KeepBackup is true and ActiveDir existed, the previous ActiveDir is saved
// as snapshot "_last" and its name is returned as the second return value.
// If the swap or Hooks.After fails, the previous ActiveDir is automatically restored.
func (m *Manager) Apply(ctx context.Context, name string, opts ApplyOptions) (*SnapshotMeta, string, error) {
	if m.serviceDataDir == "" {
		return nil, "", ErrEmptyDataDir
	}
	if err := validateLookupName(name); err != nil {
		return nil, "", err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	store, err := m.loadMeta()
	if err != nil {
		return nil, "", err
	}

	targetMeta, ok := store.Snapshots[name]
	if !ok {
		return nil, "", fmt.Errorf("%w: %s", ErrSnapshotNotFound, name)
	}

	targetDir := filepath.Join(m.SnapshotsDir(), name)
	targetInfo, err := os.Stat(targetDir)
	if err != nil || !targetInfo.IsDir() {
		return nil, "", fmt.Errorf("%w: %s", ErrSnapshotNotFound, name)
	}

	if opts.Hooks.Before != nil {
		if err := opts.Hooks.Before(ctx); err != nil {
			return nil, "", fmt.Errorf("quiesce before hook: %w", err)
		}
	}

	callAfterOnErr := func(baseErr error) (*SnapshotMeta, string, error) {
		if opts.Hooks.After != nil {
			if afterErr := opts.Hooks.After(context.WithoutCancel(ctx)); afterErr != nil {
				return nil, "", errors.Join(baseErr, fmt.Errorf("quiesce after hook: %w", afterErr))
			}
		}
		return nil, "", baseErr
	}

	stagingDir, err := uniqueTempPath(m.serviceDataDir, ".staging-apply-")
	if err != nil {
		return callAfterOnErr(err)
	}
	cloneMode, err := m.cloneFn(ctx, targetDir, stagingDir)
	if err != nil {
		_ = removeAllForce(stagingDir)
		return callAfterOnErr(fmt.Errorf("clone snapshot %q: %w", name, err))
	}

	activeDir := m.ActiveDir()
	_, activeStatErr := os.Stat(activeDir)
	if activeStatErr != nil && !errors.Is(activeStatErr, os.ErrNotExist) {
		_ = removeAllForce(stagingDir)
		return callAfterOnErr(fmt.Errorf("stat active dir: %w", activeStatErr))
	}
	hadActive := activeStatErr == nil

	var tempBackupDir string
	if hadActive {
		tempBackupDir, err = uniqueTempPath(m.serviceDataDir, ".backup-apply-")
		if err != nil {
			_ = removeAllForce(stagingDir)
			return callAfterOnErr(err)
		}
		if err := os.Rename(activeDir, tempBackupDir); err != nil {
			_ = removeAllForce(stagingDir)
			return callAfterOnErr(fmt.Errorf("backup active dir: %w", err))
		}
	}

	if err := os.Rename(stagingDir, activeDir); err != nil {
		_ = removeAllForce(stagingDir)
		if hadActive {
			_ = os.Rename(tempBackupDir, activeDir)
		}
		return callAfterOnErr(fmt.Errorf("swap active dir: %w", err))
	}
	_ = fsutil.SyncDir(m.serviceDataDir)

	prevActiveSnapshot := store.ActiveSnapshot
	store.ActiveSnapshot = name
	if err := m.saveMeta(store); err != nil {
		rollbackErr := m.rollbackActiveSwap(activeDir, tempBackupDir, hadActive, store, prevActiveSnapshot)
		if rollbackErr != nil {
			err = errors.Join(err, rollbackErr)
		}
		return callAfterOnErr(err)
	}

	if opts.Hooks.After != nil {
		if afterErr := opts.Hooks.After(context.WithoutCancel(ctx)); afterErr != nil {
			rollbackErr := m.rollbackActiveSwap(activeDir, tempBackupDir, hadActive, store, prevActiveSnapshot)
			err := fmt.Errorf("quiesce after hook: %w", afterErr)
			if rollbackErr != nil {
				err = errors.Join(err, rollbackErr)
			}
			return nil, "", err
		}
	}

	backupName := ""
	if opts.KeepBackup && hadActive {
		if err := m.promoteBackupSnapshot(tempBackupDir, targetMeta, cloneMode, name, store); err != nil {
			_ = removeAllForce(tempBackupDir)
			return nil, "", err
		}
		backupName = BackupSnapshotName
	} else if hadActive {
		_ = removeAllForce(tempBackupDir)
	}

	applied := targetMeta
	applied.Active = store.ActiveSnapshot == name
	return &applied, backupName, nil
}

func (m *Manager) rollbackActiveSwap(activeDir, tempBackupDir string, hadActive bool, store *metaStore, prevActiveSnapshot string) error {
	var errs []error
	if err := removeAllForce(activeDir); err != nil {
		errs = append(errs, fmt.Errorf("rollback remove failed active dir: %w", err))
	}
	if hadActive {
		if err := os.Rename(tempBackupDir, activeDir); err != nil {
			errs = append(errs, fmt.Errorf("rollback restore previous active dir: %w", err))
		}
	}
	store.ActiveSnapshot = prevActiveSnapshot
	if err := m.saveMeta(store); err != nil {
		errs = append(errs, fmt.Errorf("rollback restore metadata: %w", err))
	}
	return errors.Join(errs...)
}

func (m *Manager) promoteBackupSnapshot(tempBackupDir string, appliedMeta SnapshotMeta, cloneMode, appliedName string, store *metaStore) error {
	if err := os.MkdirAll(m.SnapshotsDir(), 0o755); err != nil {
		return fmt.Errorf("ensure snapshots dir for backup: %w", err)
	}

	sizeBytes, err := dirSizeBytes(tempBackupDir)
	if err != nil {
		return err
	}

	lastDir := filepath.Join(m.SnapshotsDir(), BackupSnapshotName)
	var oldLastDir string
	if _, err := os.Stat(lastDir); err == nil {
		oldLastDir, err = uniqueTempPath(m.SnapshotsDir(), ".old-last-")
		if err != nil {
			return err
		}
		if err := os.Rename(lastDir, oldLastDir); err != nil {
			return fmt.Errorf("stage previous _last backup: %w", err)
		}
	}

	if err := os.Rename(tempBackupDir, lastDir); err != nil {
		if oldLastDir != "" {
			_ = os.Rename(oldLastDir, lastDir)
		}
		return fmt.Errorf("install _last backup: %w", err)
	}

	store.Snapshots[BackupSnapshotName] = SnapshotMeta{
		Name:        BackupSnapshotName,
		Description: fmt.Sprintf("Automatic backup before applying %s", appliedName),
		Engine:      appliedMeta.Engine,
		Version:     appliedMeta.Version,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   sizeBytes,
		CloneMode:   cloneMode,
		System:      true,
	}
	if appliedName == BackupSnapshotName {
		// _last was just overwritten with the previous active state, so it no
		// longer matches the currently active directory.
		store.ActiveSnapshot = ""
	}

	if err := m.saveMeta(store); err != nil {
		_ = removeAllForce(lastDir)
		if oldLastDir != "" {
			_ = os.Rename(oldLastDir, lastDir)
		}
		return err
	}

	if oldLastDir != "" {
		_ = removeAllForce(oldLastDir)
	}
	return nil
}

// List returns all recorded snapshots sorted newest-first with Active marked,
// along with the active snapshot name.
func (m *Manager) List() ([]SnapshotMeta, string, error) {
	if m.serviceDataDir == "" {
		return nil, "", ErrEmptyDataDir
	}
	store, err := m.loadMeta()
	if err != nil {
		return nil, "", err
	}

	list := make([]SnapshotMeta, 0, len(store.Snapshots))
	for _, meta := range store.Snapshots {
		meta.Active = meta.Name == store.ActiveSnapshot
		list = append(list, meta)
	}

	sort.Slice(list, func(i, j int) bool {
		if !list[i].CreatedAt.Equal(list[j].CreatedAt) {
			return list[i].CreatedAt.After(list[j].CreatedAt)
		}
		return list[i].Name < list[j].Name
	})

	return list, store.ActiveSnapshot, nil
}

// Get returns metadata for a single snapshot by name.
func (m *Manager) Get(name string) (*SnapshotMeta, error) {
	if m.serviceDataDir == "" {
		return nil, ErrEmptyDataDir
	}
	if err := validateLookupName(name); err != nil {
		return nil, err
	}

	store, err := m.loadMeta()
	if err != nil {
		return nil, err
	}

	meta, ok := store.Snapshots[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSnapshotNotFound, name)
	}

	targetDir := filepath.Join(m.SnapshotsDir(), name)
	info, err := os.Stat(targetDir)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%w: %s", ErrSnapshotNotFound, name)
	}

	meta.Active = meta.Name == store.ActiveSnapshot
	return &meta, nil
}

// Delete removes a snapshot's data directory and metadata entry.
func (m *Manager) Delete(name string) error {
	if m.serviceDataDir == "" {
		return ErrEmptyDataDir
	}
	if err := validateLookupName(name); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	store, err := m.loadMeta()
	if err != nil {
		return err
	}

	targetDir := filepath.Join(m.SnapshotsDir(), name)
	_, metaExists := store.Snapshots[name]
	_, statErr := os.Stat(targetDir)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("stat snapshot dir: %w", statErr)
	}
	dirExists := statErr == nil

	if !metaExists && !dirExists {
		return fmt.Errorf("%w: %s", ErrSnapshotNotFound, name)
	}

	var deletingDir string
	if dirExists {
		deletingDir, err = uniqueTempPath(m.SnapshotsDir(), ".deleting-")
		if err != nil {
			return err
		}
		if err := os.Rename(targetDir, deletingDir); err != nil {
			return fmt.Errorf("stage snapshot deletion: %w", err)
		}
	}

	delete(store.Snapshots, name)
	if store.ActiveSnapshot == name {
		store.ActiveSnapshot = ""
	}

	if err := m.saveMeta(store); err != nil {
		if deletingDir != "" {
			_ = os.Rename(deletingDir, targetDir)
		}
		return err
	}

	if deletingDir != "" {
		_ = removeAllForce(deletingDir)
	}
	return nil
}

func uniqueTempPath(parentDir, prefix string) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate temp suffix: %w", err)
	}
	return filepath.Join(parentDir, prefix+hex.EncodeToString(buf[:])), nil
}
