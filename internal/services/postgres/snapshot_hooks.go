package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/leo/midbox/internal/snapshot"
)

// PrepareConfigUpdate automatically captures a safety CoW snapshot of the current
// PostgreSQL version's data directory before switching to a different major version,
// preventing accidental data loss across version transitions.
func (s *Service) PrepareConfigUpdate(ctx context.Context, dataDir string, prevOpts, nextOpts map[string]any) error {
	prevVer := optString(prevOpts, "version", defaultPGVersion)
	nextVer := optString(nextOpts, "version", defaultPGVersion)
	prevMajor := majorVersionToken(prevVer)
	nextMajor := majorVersionToken(nextVer)

	if prevMajor == "" || nextMajor == "" || prevMajor == nextMajor {
		return nil
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	snapName := fmt.Sprintf("pre-v%s-%s", nextMajor, time.Now().Format("20060102-150405"))
	desc := fmt.Sprintf("Auto snapshot before switching PG %s -> PG %s", prevMajor, nextMajor)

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
			curVer = prevMajor
		}
		defer s.endQuiesce()
		meta, err := snapMgr.Create(ctx, snapName, snapshot.CreateOptions{
			Description: desc,
			Engine:      "postgres",
			Version:     curVer,
			System:      false,
			Overwrite:   true,
			Hooks:       s.quiesceHooksLocked(),
		})
		if err != nil {
			_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
			return fmt.Errorf("auto snapshot before PG %s -> %s switch: %w", prevMajor, nextMajor, err)
		}
		if logger != nil {
			logger.Info("postgres.auto_snapshot", "captured pre-version-switch snapshot", map[string]any{
				"snapshot":   meta.Name,
				"from_major": prevMajor,
				"to_major":   nextMajor,
				"clone_mode": meta.CloneMode,
			})
		}
		return nil
	}

	// Stopped state: snapshot the initialized previous version directory directly without boot.
	if dataDir == "" {
		return nil
	}
	prevDir := resolveVersionDataDir(dataDir, prevMajor)
	snapMgr := snapshot.NewManager(prevDir)
	if !isDataDirInitialized(snapMgr.ActiveDir()) {
		return nil
	}
	if _, err := snapMgr.Create(ctx, snapName, snapshot.CreateOptions{
		Description: desc,
		Engine:      "postgres",
		Version:     prevMajor,
		System:      false,
		Overwrite:   true,
	}); err != nil {
		return fmt.Errorf("auto snapshot before PG %s -> %s switch: %w", prevMajor, nextMajor, err)
	}
	return nil
}
