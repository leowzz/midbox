package postgres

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
	ver := optString(opts, "version", defaultPGVersion)
	major := majorVersionToken(ver)
	if major == "" {
		major = defaultPGVersion
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, major))
	meta, err := snapMgr.Get(strings.TrimSpace(name))
	if err != nil {
		return nil, err
	}
	exts, _ := parseExtensionList(opts["extensions"])
	metaVer := meta.Version
	if metaVer == "" {
		metaVer = major
	}
	return &core.SnapshotArchiveInfo{
		SnapshotDir: filepath.Join(snapMgr.SnapshotsDir(), meta.Name),
		Engine:      "postgres",
		Version:     metaVer,
		Extensions:  exts,
	}, nil
}

// ImportSnapshotArchive implements core.SnapshotArchiveProvider with major-version
// compatibility checks before committing the imported PGDATA snapshot.
func (s *Service) ImportSnapshotArchive(ctx context.Context, dataDir string, opts map[string]any, name, srcDir string, info core.SnapshotArchiveInfo, overwrite bool) (*core.SnapshotMeta, error) {
	targetVer := optString(opts, "version", defaultPGVersion)
	targetMajor := majorVersionToken(targetVer)
	if targetMajor == "" {
		targetMajor = defaultPGVersion
	}
	srcMajor := majorVersionToken(info.Version)
	if srcMajor != "" && srcMajor != targetMajor {
		return nil, fmt.Errorf("incompatible PostgreSQL snapshot version: archive is PG %s, target namespace expects PG %s", srcMajor, targetMajor)
	}
	if !isDataDirInitialized(srcDir) {
		return nil, fmt.Errorf("imported PostgreSQL snapshot directory is missing PG_VERSION")
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, targetMajor))
	meta, err := snapMgr.ImportSnapshotDir(ctx, srcDir, strings.TrimSpace(name), "postgres", info.Version, "Imported portable snapshot", overwrite)
	if err != nil {
		return nil, err
	}
	return toCoreSnapshotMeta(meta), nil
}
