package postgres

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
	"postmaster.pid",
	"postmaster.opts",
	"server.crt",
	"server.key",
	"postgresql.conf",
	"pg_hba.conf",
}

// ForkFrom clones either a named snapshot (zero-downtime) or the active PGDATA directory
// into req.DstDataDir using CoW cloning when available, removing host-specific runtime files
// from the destination active directory so it boots cleanly on its own allocated port.
func (s *Service) ForkFrom(ctx context.Context, req core.ForkRequest) (core.ForkResult, error) {
	srcVer := optString(req.SrcOpts, "version", defaultPGVersion)
	dstVer := optString(req.DstOpts, "version", srcVer)
	srcMajor := majorVersionToken(srcVer)
	dstMajor := majorVersionToken(dstVer)
	if srcMajor == "" {
		srcMajor = defaultPGVersion
	}
	if dstMajor == "" {
		dstMajor = srcMajor
	}

	snapName := strings.TrimSpace(req.SnapshotName)
	dstSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.DstDataDir, dstMajor))

	// Case A: Fork from an immutable named snapshot (zero-downtime, safe while source is running).
	if snapName != "" {
		srcSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.SrcDataDir, srcMajor))
		snapMeta, err := srcSnapMgr.Get(snapName)
		if err != nil {
			return core.ForkResult{}, fmt.Errorf("postgres snapshot %q: %w", snapName, err)
		}
		srcSnapDir := filepath.Join(srcSnapMgr.SnapshotsDir(), snapName)
		if !isDataDirInitialized(srcSnapDir) {
			return core.ForkResult{}, fmt.Errorf("postgres snapshot %q is not an initialized PGDATA directory", snapName)
		}
		ver := snapMeta.Version
		if ver == "" {
			ver = srcMajor
		}
		localName := snapName
		if localName == snapshot.BackupSnapshotName {
			localName = "fork-base"
		}
		desc := fmt.Sprintf("Forked from snapshot %s", snapName)
		meta, err := dstSnapMgr.ImportAsActive(ctx, srcSnapDir, localName, "postgres", ver, desc)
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

	// Case B: Fork from live/active PGDATA (quiesce if this receiver is running).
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
				return core.ForkResult{}, fmt.Errorf("quiesce source postgres for fork: %w", err)
			}
		}
		ver := s.displayVersion()
		if ver == "" {
			ver = srcMajor
		}
		meta, forkErr := dstSnapMgr.ImportAsActive(ctx, s.snapMgr.ActiveDir(), "fork-base", "postgres", ver, "Forked from live active state")
		var afterErr error
		if hooks.After != nil {
			afterErr = hooks.After(context.WithoutCancel(ctx))
		}
		if forkErr != nil {
			if afterErr != nil {
				return core.ForkResult{}, fmt.Errorf("fork postgres active state (%v); restart failed: %w", forkErr, afterErr)
			}
			return core.ForkResult{}, forkErr
		}
		if afterErr != nil {
			return core.ForkResult{}, fmt.Errorf("restart source postgres after fork: %w", afterErr)
		}
		cleanTransientForkFiles(dstSnapMgr.ActiveDir())
		return core.ForkResult{
			CloneMode:     meta.CloneMode,
			LocalSnapshot: "fork-base",
			SizeBytes:     meta.SizeBytes,
		}, nil
	}

	// Stopped source: clone directly if initialized.
	srcSnapMgr := snapshot.NewManager(resolveVersionDataDir(req.SrcDataDir, srcMajor))
	if !isDataDirInitialized(srcSnapMgr.ActiveDir()) {
		return core.ForkResult{
			Skipped: true,
			Reason:  "source postgres data directory is not initialized",
		}, nil
	}
	meta, err := dstSnapMgr.ImportAsActive(ctx, srcSnapMgr.ActiveDir(), "fork-base", "postgres", srcMajor, "Forked from stopped active state")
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
