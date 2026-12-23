package mysql

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

// PrepareConfigUpdate automatically captures a safety CoW snapshot of the current
// MySQL series data directory before switching to a different MySQL series (8.4/8.0/5.7).
func (s *Service) PrepareConfigUpdate(ctx context.Context, dataDir string, prevOpts, nextOpts map[string]any) error {
	prevVer := optString(prevOpts, "version", defaultMySQLVersion)
	nextVer := optString(nextOpts, "version", defaultMySQLVersion)
	prevSeries := seriesToken(prevVer)
	nextSeries := seriesToken(nextVer)

	if prevSeries == "" || nextSeries == "" || prevSeries == nextSeries {
		return nil
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	snapName := fmt.Sprintf("pre-v%s-%s", strings.ReplaceAll(nextSeries, ".", "_"), time.Now().Format("20060102-150405"))
	desc := fmt.Sprintf("Auto snapshot before switching MySQL %s -> MySQL %s", prevSeries, nextSeries)

	if s.running.Load() {
		s.mu.RLock()
		snapMgr := s.snapMgr
		curVer := s.displayVersion()
		logger := s.logger
		s.mu.RUnlock()
		if snapMgr == nil || !isDataDirInitialized(snapMgr.ActiveDir()) {
			return nil
		}
		if curVer == "" {
			curVer = prevSeries
		}
		defer s.endQuiesce()
		meta, err := snapMgr.Create(ctx, snapName, snapshot.CreateOptions{
			Description: desc,
			Engine:      "mysql",
			Version:     curVer,
			System:      false,
			Overwrite:   true,
			Hooks:       s.quiesceHooksLocked(),
		})
		if err != nil {
			_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
			return fmt.Errorf("auto snapshot before MySQL %s -> %s switch: %w", prevSeries, nextSeries, err)
		}
		if logger != nil {
			logger.Info("mysql.auto_snapshot", "captured pre-version-switch snapshot", map[string]any{
				"snapshot":    meta.Name,
				"from_series": prevSeries,
				"to_series":   nextSeries,
				"clone_mode":  meta.CloneMode,
			})
		}
		return nil
	}

	if dataDir == "" {
		return nil
	}
	prevDir := resolveVersionDataDir(dataDir, prevSeries)
	snapMgr := snapshot.NewManager(prevDir)
	if !isDataDirInitialized(snapMgr.ActiveDir()) {
		return nil
	}
	if _, err := snapMgr.Create(ctx, snapName, snapshot.CreateOptions{
		Description: desc,
		Engine:      "mysql",
		Version:     prevSeries,
		System:      false,
		Overwrite:   true,
	}); err != nil {
		return fmt.Errorf("auto snapshot before MySQL %s -> %s switch: %w", prevSeries, nextSeries, err)
	}
	return nil
}

func toCoreSnapshotMeta(m *snapshot.SnapshotMeta) *core.SnapshotMeta {
	if m == nil {
		return nil
	}
	return &core.SnapshotMeta{
		Name:        m.Name,
		Description: m.Description,
		Engine:      m.Engine,
		Version:     m.Version,
		CreatedAt:   m.CreatedAt,
		SizeBytes:   m.SizeBytes,
		CloneMode:   m.CloneMode,
		System:      m.System,
		Active:      m.Active,
	}
}

func (s *Service) isLiveDataDir(dataDir string) bool {
	s.mu.RLock()
	configured := s.opts.DataDir
	running := s.running.Load()
	hasMgr := s.snapMgr != nil
	s.mu.RUnlock()
	if !running || !hasMgr || configured == "" {
		return false
	}
	if strings.TrimSpace(dataDir) == "" {
		return true
	}
	return filepath.Clean(dataDir) == filepath.Clean(configured)
}

// CreateSnapshot implements core.Snapshotable for MySQL.
func (s *Service) CreateSnapshot(ctx context.Context, dataDir string, opts map[string]any, name, desc string, overwrite bool) (*core.SnapshotMeta, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("snapshot name is required")
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.isLiveDataDir(dataDir) {
		defer s.endQuiesce()
		ver := s.displayVersion()
		meta, err := s.snapMgr.Create(ctx, name, snapshot.CreateOptions{
			Description: strings.TrimSpace(desc),
			Engine:      "mysql",
			Version:     ver,
			Overwrite:   overwrite,
			Hooks:       s.quiesceHooksLocked(),
		})
		if err != nil {
			s.errorCount.Add(1)
			_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
			return nil, err
		}
		s.totalOps.Add(1)
		return toCoreSnapshotMeta(meta), nil
	}

	ver := optString(opts, "version", defaultMySQLVersion)
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, ver))
	if !isDataDirInitialized(snapMgr.ActiveDir()) {
		return nil, fmt.Errorf("mysql data directory is not initialized")
	}
	meta, err := snapMgr.Create(ctx, name, snapshot.CreateOptions{
		Description: strings.TrimSpace(desc),
		Engine:      "mysql",
		Version:     seriesToken(ver),
		Overwrite:   overwrite,
	})
	if err != nil {
		return nil, err
	}
	return toCoreSnapshotMeta(meta), nil
}

// ApplySnapshot implements core.Snapshotable for MySQL.
func (s *Service) ApplySnapshot(ctx context.Context, dataDir string, opts map[string]any, name string) (*core.SnapshotMeta, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, "", fmt.Errorf("snapshot name is required")
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.isLiveDataDir(dataDir) {
		defer s.endQuiesce()
		meta, backupName, err := s.snapMgr.Apply(ctx, name, snapshot.ApplyOptions{
			KeepBackup: true,
			Hooks:      s.quiesceHooksLocked(),
		})
		if err != nil {
			s.errorCount.Add(1)
			_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
			return nil, "", err
		}
		s.totalOps.Add(1)
		s.snapshotGeneration.Add(1)
		return toCoreSnapshotMeta(meta), backupName, nil
	}

	ver := optString(opts, "version", defaultMySQLVersion)
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, ver))
	meta, backupName, err := snapMgr.Apply(ctx, name, snapshot.ApplyOptions{KeepBackup: true})
	if err != nil {
		return nil, "", err
	}
	return toCoreSnapshotMeta(meta), backupName, nil
}

// DeleteSnapshot implements core.Snapshotable for MySQL.
func (s *Service) DeleteSnapshot(dataDir string, opts map[string]any, name string) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	snapMgr := s.resolveSnapshotManager(dataDir, optString(opts, "version", ""))
	if snapMgr == nil {
		return fmt.Errorf("snapshot manager not initialized")
	}
	return snapMgr.Delete(strings.TrimSpace(name))
}

// ListSnapshots implements core.Snapshotable for MySQL.
func (s *Service) ListSnapshots(dataDir string, opts map[string]any) ([]core.SnapshotMeta, string, error) {
	snapMgr := s.resolveSnapshotManager(dataDir, optString(opts, "version", ""))
	if snapMgr == nil {
		return []core.SnapshotMeta{}, "", nil
	}
	list, active, err := snapMgr.List()
	if err != nil {
		return nil, "", err
	}
	out := make([]core.SnapshotMeta, 0, len(list))
	for i := range list {
		out = append(out, *toCoreSnapshotMeta(&list[i]))
	}
	return out, active, nil
}
