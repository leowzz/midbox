package mysql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

var transientForkFiles = []string{
	"mysqld.pid",
	"my.cnf",
	"midbox-init.sql",
	"server.crt",
	"server.key",
	"auto.cnf",
}

// ForkFrom clones either a named snapshot (zero-downtime) or the active MySQL
// data directory into req.DstDataDir using CoW cloning when available.
func (s *Service) ForkFrom(ctx context.Context, req core.ForkRequest) (core.ForkResult, error) {
	srcVer := optString(req.SrcOpts, "version", defaultMySQLVersion)
	dstVer := optString(req.DstOpts, "version", srcVer)
	srcSeries := seriesToken(srcVer)
	dstSeries := seriesToken(dstVer)
	if srcSeries == "" {
		srcSeries = defaultMySQLVersion
	}
	if dstSeries == "" {
		dstSeries = srcSeries
	}

	snapName := strings.TrimSpace(req.SnapshotName)
	dstSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.DstDataDir, dstSeries))

	// Case A: Fork from an immutable named snapshot (zero-downtime).
	if snapName != "" {
		srcSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.SrcDataDir, srcSeries))
		snapMeta, err := srcSnapMgr.Get(snapName)
		if err != nil {
			return core.ForkResult{}, fmt.Errorf("mysql snapshot %q: %w", snapName, err)
		}
		srcSnapDir := filepath.Join(srcSnapMgr.SnapshotsDir(), snapName)
		if !isDataDirInitialized(srcSnapDir) {
			return core.ForkResult{}, fmt.Errorf("mysql snapshot %q is not an initialized MySQL data directory", snapName)
		}
		ver := snapMeta.Version
		if ver == "" {
			ver = srcSeries
		}
		localName := snapName
		if localName == snapshot.BackupSnapshotName {
			localName = "fork-base"
		}
		desc := fmt.Sprintf("Forked from snapshot %s", snapName)
		meta, err := dstSnapMgr.ImportAsActive(ctx, srcSnapDir, localName, "mysql", ver, desc)
		if err != nil {
			return core.ForkResult{}, err
		}
		cleanTransientForkFiles(dstSnapMgr.ActiveDir())
		return core.ForkResult{
			CloneMode:      meta.CloneMode,
			SourceSnapshot: snapName,
			LocalSnapshot:  localName,
			SizeBytes:      meta.SizeBytes,
		}, nil
	}

	// Case B: Fork from live/active datadir (quiesce if this receiver is running).
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.running.Load() && s.snapMgr != nil &&
		filepath.Clean(filepath.Dir(s.opts.DataDir)) == filepath.Clean(filepath.Dir(req.SrcDataDir)) &&
		filepath.Clean(s.opts.DataDir) == filepath.Clean(req.SrcDataDir) {
		defer s.endQuiesce()
		hooks := s.quiesceHooksLocked()
		if hooks.Before != nil {
			if err := hooks.Before(ctx); err != nil {
				_ = s.recoverProcessAfterSnapshotErrLocked(ctx)
				return core.ForkResult{}, fmt.Errorf("quiesce source mysql for fork: %w", err)
			}
		}
		ver := s.displayVersion()
		if ver == "" {
			ver = srcSeries
		}
		meta, forkErr := dstSnapMgr.ImportAsActive(ctx, s.snapMgr.ActiveDir(), "fork-base", "mysql", ver, "Forked from live active state")
		var afterErr error
		if hooks.After != nil {
			afterErr = hooks.After(context.WithoutCancel(ctx))
		}
		if forkErr != nil {
			if afterErr != nil {
				return core.ForkResult{}, fmt.Errorf("fork mysql active state (%v); restart failed: %w", forkErr, afterErr)
			}
			return core.ForkResult{}, forkErr
		}
		if afterErr != nil {
			return core.ForkResult{}, fmt.Errorf("restart source mysql after fork: %w", afterErr)
		}
		cleanTransientForkFiles(dstSnapMgr.ActiveDir())
		return core.ForkResult{
			CloneMode:     meta.CloneMode,
			LocalSnapshot: "fork-base",
			SizeBytes:     meta.SizeBytes,
		}, nil
	}

	// Stopped source: clone directly if initialized.
	srcSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.SrcDataDir, srcSeries))
	if !isDataDirInitialized(srcSnapMgr.ActiveDir()) {
		return core.ForkResult{
			Skipped: true,
			Reason:  "source mysql data directory is not initialized",
		}, nil
	}
	meta, err := dstSnapMgr.ImportAsActive(ctx, srcSnapMgr.ActiveDir(), "fork-base", "mysql", srcSeries, "Forked from stopped active state")
	if err != nil {
		return core.ForkResult{}, err
	}
	cleanTransientForkFiles(dstSnapMgr.ActiveDir())
	return core.ForkResult{
		CloneMode:     meta.CloneMode,
		LocalSnapshot: "fork-base",
		SizeBytes:     meta.SizeBytes,
	}, nil
}

func cleanTransientForkFiles(activeDir string) {
	for _, name := range transientForkFiles {
		_ = os.Remove(filepath.Join(activeDir, name))
	}
}
