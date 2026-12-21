package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/fsutil"
	"github.com/leo/midbox/internal/snapshot"
)

const (
	worldSnapshotsDirName  = "_world_snapshots"
	worldMetaFileName      = "meta.json"
	worldBackupName        = snapshot.BackupSnapshotName
	worldBackupNativeName  = "midbox-world-last"
	worldModeNative        = "native"
	worldModeGeneric       = "generic"
	worldMountsForkDirName = "_mounts"
)

var (
	validWorldSnapName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

	worldSnapLocksMu sync.Mutex
	worldSnapLocks   = make(map[string]*sync.Mutex)
)

// WorldServiceSnapshot records one middleware's contribution to a world-state snapshot.
type WorldServiceSnapshot struct {
	Service    string `json:"service"`
	Mode       string `json:"mode"` // "native" | "generic"
	NativeName string `json:"native_name,omitempty"`
	CloneMode  string `json:"clone_mode,omitempty"`
	SizeBytes  int64  `json:"size_bytes"`
	Empty      bool   `json:"empty,omitempty"`
}

// WorldDirSnapshot records one mounted external directory inside a world-state snapshot.
type WorldDirSnapshot struct {
	Alias        string `json:"alias"`
	OriginalPath string `json:"original_path"`
	CloneMode    string `json:"clone_mode,omitempty"`
	SizeBytes    int64  `json:"size_bytes"`
	Empty        bool   `json:"empty,omitempty"`
}

// WorldSnapshotMeta describes a coordinated namespace-wide snapshot.
type WorldSnapshotMeta struct {
	Name        string                          `json:"name"`
	Description string                          `json:"description,omitempty"`
	Project     string                          `json:"project"`
	CreatedAt   time.Time                       `json:"created_at"`
	SizeBytes   int64                           `json:"size_bytes"`
	Active      bool                            `json:"active,omitempty"`
	System      bool                            `json:"system,omitempty"`
	Services    map[string]WorldServiceSnapshot `json:"services,omitempty"`
	MountedDirs map[string]WorldDirSnapshot     `json:"mounted_dirs,omitempty"`
}

type worldMetaStore struct {
	ActiveSnapshot string                       `json:"active_snapshot,omitempty"`
	Snapshots      map[string]WorldSnapshotMeta `json:"snapshots"`
}

func worldSnapLock(key string) *sync.Mutex {
	worldSnapLocksMu.Lock()
	defer worldSnapLocksMu.Unlock()
	lk, ok := worldSnapLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		worldSnapLocks[key] = lk
	}
	return lk
}

func worldSnapshotsRoot(dataDir, project string) string {
	return filepath.Join(dataDir, project, worldSnapshotsDirName)
}

func loadWorldMeta(root string) (*worldMetaStore, error) {
	metaPath := filepath.Join(root, worldMetaFileName)
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &worldMetaStore{Snapshots: make(map[string]WorldSnapshotMeta)}, nil
		}
		return nil, fmt.Errorf("read world snapshot metadata: %w", err)
	}
	var store worldMetaStore
	if err := json.Unmarshal(raw, &store); err != nil {
		return nil, fmt.Errorf("parse world snapshot metadata: %w", err)
	}
	if store.Snapshots == nil {
		store.Snapshots = make(map[string]WorldSnapshotMeta)
	}
	return &store, nil
}

func saveWorldMeta(root string, store *worldMetaStore) error {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create world snapshots dir: %w", err)
	}
	return fsutil.WriteJSONAtomic(filepath.Join(root, worldMetaFileName), store, 0o644)
}

func validateWorldCreateName(name string) error {
	if !validWorldSnapName.MatchString(name) {
		return fmt.Errorf("invalid world snapshot name %q (must match ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$)", name)
	}
	return nil
}

func validateWorldLookupName(name string) error {
	if name == worldBackupName || validWorldSnapName.MatchString(name) {
		return nil
	}
	return fmt.Errorf("invalid world snapshot name %q", name)
}

// CreateWorldSnapshot coordinates a namespace-wide snapshot across every enabled,
// running, or initialized middleware service plus all registered mounted directories.
func (s *Supervisor) CreateWorldSnapshot(ctx context.Context, project, name, desc string, overwrite bool) (*WorldSnapshotMeta, float64, error) {
	name = strings.TrimSpace(name)
	if err := validateWorldCreateName(name); err != nil {
		return nil, 0, err
	}
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	lk := worldSnapLock(worldSnapshotsRoot(cfg.DataDir, project))
	lk.Lock()
	defer lk.Unlock()
	start := time.Now()
	meta, err := s.createWorldSnapshotLocked(ctx, project, name, strings.TrimSpace(desc), overwrite, false)
	if err != nil {
		return nil, 0, err
	}
	return meta, elapsedMs(start), nil
}

func (s *Supervisor) createWorldSnapshotLocked(ctx context.Context, project, name, desc string, overwrite, system bool) (*WorldSnapshotMeta, error) {
	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}

	root := worldSnapshotsRoot(cfg.DataDir, project)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create world snapshots root: %w", err)
	}
	store, err := loadWorldMeta(root)
	if err != nil {
		return nil, err
	}
	targetDir := filepath.Join(root, name)
	_, metaExists := store.Snapshots[name]
	_, statErr := os.Stat(targetDir)
	if (metaExists || statErr == nil) && !overwrite {
		return nil, fmt.Errorf("world snapshot %q already exists in project %q", name, project)
	}

	stagingDir := uniqueSiblingTemp(root, ".staging-world-")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	// Capture live structured state digests before quiescing services (for `midbox diff`).
	liveDigests := s.captureLiveStateDigests(ctx, project)

	svcResults := make(map[string]WorldServiceSnapshot)
	var totalBytes int64
	metas := s.registry.List()

	for _, m := range metas {
		sc := proj.Services[m.Type]
		svcDataDir := filepath.Join(cfg.DataDir, project, m.Type)
		wasRunning, liveSvc := s.serviceRuntimeState(project, m.Type)
		if !sc.Enabled && !wasRunning && !dirHasEntries(svcDataDir) {
			continue
		}

		mergedOpts := mergeDefaults(m, sc.Options)
		if snapSvc := s.resolveSnapshotable(m.Type, liveSvc); snapSvc != nil {
			nativeName := name
			if system && name == worldBackupName {
				nativeName = worldBackupNativeName
			}
			sMeta, snapErr := snapSvc.CreateSnapshot(ctx, svcDataDir, mergedOpts, nativeName, desc, overwrite)
			if snapErr != nil {
				// If a stopped Snapshotable service is uninitialized, record as empty instead of failing the world snapshot.
				if !wasRunning && strings.Contains(strings.ToLower(snapErr.Error()), "not initialized") {
					svcResults[m.Type] = WorldServiceSnapshot{Service: m.Type, Mode: worldModeNative, Empty: true}
					continue
				}
				return nil, fmt.Errorf("snapshot service %s: %w", m.Type, snapErr)
			}
			svcResults[m.Type] = WorldServiceSnapshot{
				Service:    m.Type,
				Mode:       worldModeNative,
				NativeName: sMeta.Name,
				CloneMode:  sMeta.CloneMode,
				SizeBytes:  sMeta.SizeBytes,
			}
			totalBytes += sMeta.SizeBytes
			continue
		}

		// Generic embedded service: stop briefly to flush WAL/AOF cleanly, CoW-clone, then restart.
		if wasRunning {
			if err := s.stopService(ctx, project, m.Type, false); err != nil {
				return nil, fmt.Errorf("quiesce service %s for world snapshot: %w", m.Type, err)
			}
		}
		var entry WorldServiceSnapshot
		entry.Service = m.Type
		entry.Mode = worldModeGeneric
		if dirHasEntries(svcDataDir) {
			dst := filepath.Join(stagingDir, "services", m.Type)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				if wasRunning {
					_ = s.StartService(context.WithoutCancel(ctx), project, m.Type)
				}
				return nil, err
			}
			cloneMode, cloneErr := snapshot.CloneDir(ctx, svcDataDir, dst)
			if wasRunning {
				if restartErr := s.StartService(context.WithoutCancel(ctx), project, m.Type); restartErr != nil && cloneErr == nil {
					return nil, fmt.Errorf("restart service %s after world snapshot: %w", m.Type, restartErr)
				}
			}
			if cloneErr != nil {
				return nil, fmt.Errorf("clone service %s data dir: %w", m.Type, cloneErr)
			}
			sz := dirSizeBytes(dst)
			entry.CloneMode = cloneMode
			entry.SizeBytes = sz
			totalBytes += sz
		} else {
			entry.Empty = true
			if wasRunning {
				if restartErr := s.StartService(context.WithoutCancel(ctx), project, m.Type); restartErr != nil {
					return nil, fmt.Errorf("restart service %s after world snapshot: %w", m.Type, restartErr)
				}
			}
		}
		svcResults[m.Type] = entry
	}

	dirResults := make(map[string]WorldDirSnapshot)
	if len(proj.MountedDirs) > 0 {
		aliases := make([]string, 0, len(proj.MountedDirs))
		for alias := range proj.MountedDirs {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			origPath := proj.MountedDirs[alias]
			entry := WorldDirSnapshot{Alias: alias, OriginalPath: origPath}
			if dirHasEntries(origPath) {
				dst := filepath.Join(stagingDir, "dirs", alias)
				if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
					return nil, err
				}
				cloneMode, cloneErr := snapshot.CloneDir(ctx, origPath, dst)
				if cloneErr != nil {
					return nil, fmt.Errorf("clone mounted dir %s (%s): %w", alias, origPath, cloneErr)
				}
				sz := dirSizeBytes(dst)
				entry.CloneMode = cloneMode
				entry.SizeBytes = sz
				totalBytes += sz
			} else {
				entry.Empty = true
			}
			dirResults[alias] = entry
		}
	}
	if len(liveDigests) > 0 {
		_ = fsutil.WriteJSONAtomic(filepath.Join(stagingDir, worldDigestsFileName), liveDigests, 0o644)
	}

	var replacedDir string
	if statErr == nil {
		replacedDir = uniqueSiblingTemp(root, ".replaced-world-")
		if err := os.Rename(targetDir, replacedDir); err != nil {
			return nil, fmt.Errorf("stage existing world snapshot overwrite: %w", err)
		}
	}
	if err := os.Rename(stagingDir, targetDir); err != nil {
		if replacedDir != "" {
			_ = os.Rename(replacedDir, targetDir)
		}
		return nil, fmt.Errorf("commit world snapshot %q: %w", name, err)
	}
	committed = true

	meta := WorldSnapshotMeta{
		Name:        name,
		Description: desc,
		Project:     project,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   totalBytes,
		Active:      !system,
		System:      system,
		Services:    svcResults,
		MountedDirs: dirResults,
	}
	store.Snapshots[name] = meta
	if !system {
		store.ActiveSnapshot = name
	}
	if err := saveWorldMeta(root, store); err != nil {
		_ = os.RemoveAll(targetDir)
		if replacedDir != "" {
			_ = os.Rename(replacedDir, targetDir)
		}
		return nil, err
	}
	if replacedDir != "" {
		_ = os.RemoveAll(replacedDir)
	}
	return &meta, nil
}

// ApplyWorldSnapshot restores every service and mounted directory recorded in a world snapshot.
// Before overwriting live state (except when restoring _last), an automatic _last backup is captured.
func (s *Supervisor) ApplyWorldSnapshot(ctx context.Context, project, name string) (*WorldSnapshotMeta, string, float64, error) {
	name = strings.TrimSpace(name)
	if err := validateWorldLookupName(name); err != nil {
		return nil, "", 0, err
	}
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, "", 0, fmt.Errorf("project %q does not exist", project)
	}

	root := worldSnapshotsRoot(cfg.DataDir, project)
	lk := worldSnapLock(root)
	lk.Lock()
	defer lk.Unlock()
	start := time.Now()

	store, err := loadWorldMeta(root)
	if err != nil {
		return nil, "", 0, err
	}
	targetMeta, exists := store.Snapshots[name]
	if !exists {
		return nil, "", 0, fmt.Errorf("world snapshot %q not found in project %q", name, project)
	}
	snapDir := filepath.Join(root, name)
	if info, err := os.Stat(snapDir); err != nil || !info.IsDir() {
		return nil, "", 0, fmt.Errorf("world snapshot directory %q missing", name)
	}

	backupName := ""
	if name != worldBackupName {
		if _, err := s.createWorldSnapshotLocked(ctx, project, worldBackupName, "Automatic backup before applying "+name, true, true); err != nil {
			return nil, "", 0, fmt.Errorf("capture _last world backup: %w", err)
		}
		backupName = worldBackupName
		// Reload metadata after writing _last backup.
		if reloaded, err := loadWorldMeta(root); err == nil {
			store = reloaded
		}
	}

	// Restore services deterministically.
	svcNames := make([]string, 0, len(targetMeta.Services))
	for svc := range targetMeta.Services {
		svcNames = append(svcNames, svc)
	}
	sort.Strings(svcNames)

	for _, svcType := range svcNames {
		entry := targetMeta.Services[svcType]
		meta, registered := s.registry.Meta(svcType)
		if !registered {
			continue
		}
		sc := proj.Services[svcType]
		mergedOpts := mergeDefaults(meta, sc.Options)
		svcDataDir := filepath.Join(cfg.DataDir, project, svcType)
		wasRunning, liveSvc := s.serviceRuntimeState(project, svcType)

		if entry.Mode == worldModeNative {
			if entry.Empty {
				continue
			}
			snapSvc := s.resolveSnapshotable(svcType, liveSvc)
			if snapSvc == nil {
				return nil, backupName, 0, fmt.Errorf("service %s does not support native snapshot restore", svcType)
			}
			if _, _, err := snapSvc.ApplySnapshot(ctx, svcDataDir, mergedOpts, entry.NativeName); err != nil {
				return nil, backupName, 0, fmt.Errorf("restore native snapshot %s (%s): %w", svcType, entry.NativeName, err)
			}
			continue
		}

		if wasRunning {
			if err := s.stopService(ctx, project, svcType, false); err != nil {
				return nil, backupName, 0, fmt.Errorf("stop service %s for restore: %w", svcType, err)
			}
		}
		var restoreErr error
		if entry.Empty {
			if err := os.MkdirAll(svcDataDir, 0o755); err != nil {
				restoreErr = err
			} else {
				restoreErr = clearDirContents(svcDataDir)
			}
		} else {
			src := filepath.Join(snapDir, "services", svcType)
			restoreErr = replaceDirFromSnapshot(ctx, src, svcDataDir)
		}
		if wasRunning {
			if restartErr := s.StartService(context.WithoutCancel(ctx), project, svcType); restartErr != nil && restoreErr == nil {
				return nil, backupName, 0, fmt.Errorf("restart service %s after restore: %w", svcType, restartErr)
			}
		}
		if restoreErr != nil {
			return nil, backupName, 0, fmt.Errorf("restore service %s data dir: %w", svcType, restoreErr)
		}
	}

	// Restore mounted external directories.
	aliases := make([]string, 0, len(targetMeta.MountedDirs))
	for alias := range targetMeta.MountedDirs {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	for _, alias := range aliases {
		entry := targetMeta.MountedDirs[alias]
		targetPath := proj.MountedDirs[alias]
		if targetPath == "" {
			targetPath = entry.OriginalPath
		}
		if entry.Empty {
			if err := os.MkdirAll(targetPath, 0o755); err != nil {
				return nil, backupName, 0, fmt.Errorf("ensure mounted dir %s: %w", alias, err)
			}
			if err := clearDirContents(targetPath); err != nil {
				return nil, backupName, 0, fmt.Errorf("clear mounted dir %s: %w", alias, err)
			}
			continue
		}
		src := filepath.Join(snapDir, "dirs", alias)
		if err := replaceDirFromSnapshot(ctx, src, targetPath); err != nil {
			return nil, backupName, 0, fmt.Errorf("restore mounted dir %s (%s): %w", alias, targetPath, err)
		}
	}

	if name == worldBackupName {
		store.ActiveSnapshot = ""
	} else {
		store.ActiveSnapshot = name
	}
	if err := saveWorldMeta(root, store); err != nil {
		return nil, backupName, 0, err
	}
	targetMeta.Active = store.ActiveSnapshot == name
	return &targetMeta, backupName, elapsedMs(start), nil
}

// ListWorldSnapshots returns all recorded world-state snapshots for a namespace, newest first.
func (s *Supervisor) ListWorldSnapshots(project string) ([]WorldSnapshotMeta, string, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	if _, ok := cfg.Projects[project]; !ok {
		return nil, "", fmt.Errorf("project %q does not exist", project)
	}
	store, err := loadWorldMeta(worldSnapshotsRoot(cfg.DataDir, project))
	if err != nil {
		return nil, "", err
	}
	out := make([]WorldSnapshotMeta, 0, len(store.Snapshots))
	for _, meta := range store.Snapshots {
		meta.Active = meta.Name == store.ActiveSnapshot
		out = append(out, meta)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].Name < out[j].Name
	})
	return out, store.ActiveSnapshot, nil
}

// DeleteWorldSnapshot deletes a world-state snapshot directory and best-effort cleans
// corresponding native service snapshots.
func (s *Supervisor) DeleteWorldSnapshot(project, name string) error {
	name = strings.TrimSpace(name)
	if err := validateWorldLookupName(name); err != nil {
		return err
	}
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return fmt.Errorf("project %q does not exist", project)
	}
	root := worldSnapshotsRoot(cfg.DataDir, project)
	lk := worldSnapLock(root)
	lk.Lock()
	defer lk.Unlock()

	store, err := loadWorldMeta(root)
	if err != nil {
		return err
	}
	meta, exists := store.Snapshots[name]
	if !exists {
		return fmt.Errorf("world snapshot %q not found in project %q", name, project)
	}
	if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
		return fmt.Errorf("delete world snapshot dir %q: %w", name, err)
	}
	for svcType, entry := range meta.Services {
		if entry.Mode != worldModeNative || entry.NativeName == "" || entry.Empty {
			continue
		}
		regMeta, ok := s.registry.Meta(svcType)
		if !ok {
			continue
		}
		_, liveSvc := s.serviceRuntimeState(project, svcType)
		if snapSvc := s.resolveSnapshotable(svcType, liveSvc); snapSvc != nil {
			_ = snapSvc.DeleteSnapshot(filepath.Join(cfg.DataDir, project, svcType), mergeDefaults(regMeta, proj.Services[svcType].Options), entry.NativeName)
		}
	}
	delete(store.Snapshots, name)
	if store.ActiveSnapshot == name {
		store.ActiveSnapshot = ""
	}
	return saveWorldMeta(root, store)
}

func (s *Supervisor) serviceRuntimeState(project, svcType string) (bool, Service) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	inst, exists := s.instances[instanceKey{project: project, service: svcType}]
	if !exists {
		return false, nil
	}
	return inst.state == StateRunning, inst.service
}

func (s *Supervisor) resolveSnapshotable(svcType string, liveSvc Service) Snapshotable {
	if liveSvc != nil {
		if snap, ok := liveSvc.(Snapshotable); ok {
			return snap
		}
	}
	if probe, err := s.registry.New(svcType); err == nil {
		if snap, ok := probe.(Snapshotable); ok {
			return snap
		}
	}
	return nil
}

func dirHasEntries(dir string) bool {
	entries, err := os.ReadDir(dir)
	return err == nil && len(entries) > 0
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func clearDirContents(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func replaceDirFromSnapshot(ctx context.Context, src, dst string) error {
	dst = filepath.Clean(dst)
	parent := filepath.Dir(dst)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	staging := uniqueSiblingTemp(parent, ".staging-restore-")
	if _, err := snapshot.CloneDir(ctx, src, staging); err != nil {
		_ = os.RemoveAll(staging)
		return err
	}
	var backup string
	if _, statErr := os.Stat(dst); statErr == nil {
		backup = uniqueSiblingTemp(parent, ".backup-restore-")
		if err := os.Rename(dst, backup); err != nil {
			// Fallback for mountpoints or cross-device dirs where renaming dst is forbidden.
			_ = os.RemoveAll(staging)
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return err
			}
			if err := clearDirContents(dst); err != nil {
				return err
			}
			_, err = snapshot.CloneDir(ctx, src, dst)
			return err
		}
	}
	if err := os.Rename(staging, dst); err != nil {
		_ = os.RemoveAll(staging)
		if backup != "" {
			_ = os.Rename(backup, dst)
		}
		return err
	}
	if backup != "" {
		_ = os.RemoveAll(backup)
	}
	return nil
}

func uniqueSiblingTemp(parent, prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return filepath.Join(parent, prefix+hex.EncodeToString(b[:]))
}

func elapsedMs(start time.Time) float64 {
	return math.Round(float64(time.Since(start).Microseconds())/10.0) / 100.0
}
