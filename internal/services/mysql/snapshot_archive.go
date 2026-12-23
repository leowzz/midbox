package mysql

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

// ResolveSnapshotArchive implements core.SnapshotArchiveProvider for portable export.
func (s *Service) ResolveSnapshotArchive(dataDir string, opts map[string]any, name string) (*core.SnapshotArchiveInfo, error) {
	ver := optString(opts, "version", defaultMySQLVersion)
	series := seriesToken(ver)
	if series == "" {
		series = defaultMySQLVersion
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, series))
	meta, err := snapMgr.Get(strings.TrimSpace(name))
	if err != nil {
		return nil, err
	}
	metaVer := meta.Version
	if metaVer == "" {
		metaVer = series
	}
	return &core.SnapshotArchiveInfo{
		SnapshotDir: filepath.Join(snapMgr.SnapshotsDir(), meta.Name),
		Engine:      "mysql",
		Version:     metaVer,
	}, nil
}

// ImportSnapshotArchive implements core.SnapshotArchiveProvider with series
// compatibility checks before committing the imported MySQL datadir snapshot.
func (s *Service) ImportSnapshotArchive(ctx context.Context, dataDir string, opts map[string]any, name, srcDir string, info core.SnapshotArchiveInfo, overwrite bool) (*core.SnapshotMeta, error) {
	targetVer := optString(opts, "version", defaultMySQLVersion)
	targetSeries := seriesToken(targetVer)
	if targetSeries == "" {
		targetSeries = defaultMySQLVersion
	}
	srcSeries := seriesToken(info.Version)
	if srcSeries != "" && srcSeries != targetSeries {
		return nil, fmt.Errorf("incompatible MySQL snapshot version: archive is MySQL %s, target namespace expects MySQL %s", srcSeries, targetSeries)
	}
	if !isDataDirInitialized(srcDir) {
		return nil, fmt.Errorf("imported MySQL snapshot directory is missing initialized InnoDB/mysql system files")
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, targetSeries))
	meta, err := snapMgr.ImportSnapshotDir(ctx, srcDir, strings.TrimSpace(name), "mysql", info.Version, "Imported portable snapshot", overwrite)
	if err != nil {
		return nil, err
	}
	return toCoreSnapshotMeta(meta), nil
}
