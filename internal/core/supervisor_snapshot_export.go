package core

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/leo/midbox/internal/snapshot"
)

const exportManifestFile = "export_manifest.json"

// ExportedSnapshotManifest describes a portable .tar.gz world-snapshot archive.
type ExportedSnapshotManifest struct {
	FormatVersion  int                            `json:"format_version"`
	MidBoxVersion  string                         `json:"midbox_version"`
	Project        string                         `json:"project"`
	SnapshotName   string                         `json:"snapshot_name"`
	ExportedAt     time.Time                      `json:"exported_at"`
	WorldMeta      WorldSnapshotMeta              `json:"world_meta"`
	NativeServices map[string]SnapshotArchiveInfo `json:"native_services,omitempty"`
	SHA256         string                         `json:"sha256,omitempty"`
	SizeBytes      int64                          `json:"size_bytes,omitempty"`
	ArchivePath    string                         `json:"archive_path,omitempty"`
}

// ExportWorldSnapshot bundles a world snapshot (including native service snapshots,
// generic service dirs, mounted dirs, and state digests) into a portable .tar.gz archive.
func (s *Supervisor) ExportWorldSnapshot(ctx context.Context, project, name, outPath string) (*ExportedSnapshotManifest, error) {
	name = strings.TrimSpace(name)
	if err := validateWorldLookupName(name); err != nil {
		return nil, err
	}
	outPath = strings.TrimSpace(outPath)
	if outPath == "" {
		return nil, fmt.Errorf("output archive path is required")
	}

	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}
	root := worldSnapshotsRoot(cfg.DataDir, project)
	lk := worldSnapLock(root)
	lk.Lock()
	defer lk.Unlock()

	store, err := loadWorldMeta(root)
	if err != nil {
		return nil, err
	}
	meta, exists := store.Snapshots[name]
	if !exists {
		return nil, fmt.Errorf("world snapshot %q not found in project %q", name, project)
	}
	worldDir := filepath.Join(root, name)
	if info, err := os.Stat(worldDir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("world snapshot directory %q missing", name)
	}

	staging, err := os.MkdirTemp("", "midbox-export-*")
	if err != nil {
		return nil, fmt.Errorf("create export staging dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()

	// Clone world snapshot contents (services/, dirs/, state_digests.json) into staging/world.
	if _, err := snapshot.CloneDir(ctx, worldDir, filepath.Join(staging, "world")); err != nil {
		return nil, fmt.Errorf("stage world snapshot dir: %w", err)
	}

	nativeInfos := make(map[string]SnapshotArchiveInfo)
	for svcType, entry := range meta.Services {
		if entry.Mode != worldModeNative || entry.Empty || entry.NativeName == "" {
			continue
		}
		regMeta, ok := s.registry.Meta(svcType)
		if !ok {
			continue
		}
		provider := s.resolveArchiveProvider(project, svcType)
		if provider == nil {
			return nil, fmt.Errorf("service %s does not support portable snapshot export", svcType)
		}
		svcDataDir := filepath.Join(cfg.DataDir, project, svcType)
		info, err := provider.ResolveSnapshotArchive(svcDataDir, mergeDefaults(regMeta, proj.Services[svcType].Options), entry.NativeName)
		if err != nil {
			return nil, fmt.Errorf("resolve native snapshot %s (%s): %w", svcType, entry.NativeName, err)
		}
		dstNative := filepath.Join(staging, "native", svcType)
		if err := os.MkdirAll(filepath.Dir(dstNative), 0o755); err != nil {
			return nil, err
		}
		if _, err := snapshot.CloneDir(ctx, info.SnapshotDir, dstNative); err != nil {
			return nil, fmt.Errorf("stage native snapshot %s: %w", svcType, err)
		}
		// Strip host-specific SnapshotDir path from portable manifest.
		info.SnapshotDir = ""
		nativeInfos[svcType] = *info
	}

	manifest := ExportedSnapshotManifest{
		FormatVersion:  1,
		MidBoxVersion:  s.version,
		Project:        project,
		SnapshotName:   name,
		ExportedAt:     time.Now().UTC(),
		WorldMeta:      meta,
		NativeServices: nativeInfos,
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	absOut, err := filepath.Abs(outPath)
	if err != nil {
		return nil, err
	}
	sha, sz, err := snapshot.PackDirToTarGZ(ctx, staging, absOut, map[string][]byte{
		exportManifestFile: manifestBytes,
	})
	if err != nil {
		return nil, err
	}
	manifest.SHA256 = sha
	manifest.SizeBytes = sz
	manifest.ArchivePath = absOut
	return &manifest, nil
}

// ImportWorldSnapshot unpacks a portable .tar.gz archive, validates metadata and native
// engine compatibility, imports native snapshots, and registers the world snapshot.
func (s *Supervisor) ImportWorldSnapshot(ctx context.Context, project, archivePath, targetName string, overwrite bool) (*WorldSnapshotMeta, error) {
	archivePath = strings.TrimSpace(archivePath)
	if archivePath == "" {
		return nil, fmt.Errorf("archive path is required")
	}
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}

	staging, err := os.MkdirTemp("", "midbox-import-*")
	if err != nil {
		return nil, fmt.Errorf("create import staging dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(staging) }()

	if _, err := snapshot.UnpackTarGZ(ctx, archivePath, staging); err != nil {
		return nil, fmt.Errorf("unpack snapshot archive: %w", err)
	}
	rawManifest, err := os.ReadFile(filepath.Join(staging, exportManifestFile))
	if err != nil {
		return nil, fmt.Errorf("missing %s in archive: %w", exportManifestFile, err)
	}
	var manifest ExportedSnapshotManifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		return nil, fmt.Errorf("parse %s: %w", exportManifestFile, err)
	}
	if manifest.FormatVersion != 1 {
		return nil, fmt.Errorf("unsupported snapshot archive format_version %d", manifest.FormatVersion)
	}

	name := strings.TrimSpace(targetName)
	if name == "" {
		name = strings.TrimSpace(manifest.SnapshotName)
	}
	if err := validateWorldCreateName(name); err != nil {
		return nil, err
	}

	root := worldSnapshotsRoot(cfg.DataDir, project)
	lk := worldSnapLock(root)
	lk.Lock()
	defer lk.Unlock()

	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	store, err := loadWorldMeta(root)
	if err != nil {
		return nil, err
	}
	dstWorldDir := filepath.Join(root, name)
	_, metaExists := store.Snapshots[name]
	_, statErr := os.Stat(dstWorldDir)
	if (metaExists || statErr == nil) && !overwrite {
		return nil, fmt.Errorf("world snapshot %q already exists in project %q", name, project)
	}

	// Import native service snapshots (validating version compatibility before swapping).
	updatedServices := make(map[string]WorldServiceSnapshot, len(manifest.WorldMeta.Services))
	for k, v := range manifest.WorldMeta.Services {
		updatedServices[k] = v
	}
	for svcType, info := range manifest.NativeServices {
		regMeta, ok := s.registry.Meta(svcType)
		if !ok {
			return nil, fmt.Errorf("service %q required by snapshot archive is not registered", svcType)
		}
		provider := s.resolveArchiveProvider(project, svcType)
		if provider == nil {
			return nil, fmt.Errorf("service %q does not support portable snapshot import", svcType)
		}
		srcNativeDir := filepath.Join(staging, "native", svcType)
		svcDataDir := filepath.Join(cfg.DataDir, project, svcType)
		nativeMeta, err := provider.ImportSnapshotArchive(ctx, svcDataDir, mergeDefaults(regMeta, proj.Services[svcType].Options), name, srcNativeDir, info, overwrite)
		if err != nil {
			return nil, fmt.Errorf("import native snapshot for %s: %w", svcType, err)
		}
		entry := updatedServices[svcType]
		entry.Service = svcType
		entry.Mode = worldModeNative
		entry.NativeName = nativeMeta.Name
		entry.CloneMode = nativeMeta.CloneMode
		entry.SizeBytes = nativeMeta.SizeBytes
		updatedServices[svcType] = entry
	}

	// Commit world snapshot directory atomically.
	srcWorldDir := filepath.Join(staging, "world")
	tmpWorldDir := uniqueSiblingTemp(root, ".staging-import-world-")
	if dirHasEntries(srcWorldDir) {
		if _, err := snapshot.CloneDir(ctx, srcWorldDir, tmpWorldDir); err != nil {
			_ = os.RemoveAll(tmpWorldDir)
			return nil, err
		}
	} else {
		if err := os.MkdirAll(tmpWorldDir, 0o755); err != nil {
			return nil, err
		}
	}

	var replacedDir string
	if statErr == nil {
		replacedDir = uniqueSiblingTemp(root, ".replaced-import-world-")
		if err := os.Rename(dstWorldDir, replacedDir); err != nil {
			_ = os.RemoveAll(tmpWorldDir)
			return nil, err
		}
	}
	if err := os.Rename(tmpWorldDir, dstWorldDir); err != nil {
		_ = os.RemoveAll(tmpWorldDir)
		if replacedDir != "" {
			_ = os.Rename(replacedDir, dstWorldDir)
		}
		return nil, err
	}

	meta := manifest.WorldMeta
	meta.Name = name
	meta.Project = project
	meta.Active = false
	meta.System = false
	meta.Services = updatedServices
	store.Snapshots[name] = meta
	if err := saveWorldMeta(root, store); err != nil {
		_ = os.RemoveAll(dstWorldDir)
		if replacedDir != "" {
			_ = os.Rename(replacedDir, dstWorldDir)
		}
		return nil, err
	}
	if replacedDir != "" {
		_ = os.RemoveAll(replacedDir)
	}
	return &meta, nil
}

func (s *Supervisor) resolveArchiveProvider(project, svcType string) SnapshotArchiveProvider {
	_, liveSvc := s.serviceRuntimeState(project, svcType)
	if liveSvc != nil {
		if p, ok := liveSvc.(SnapshotArchiveProvider); ok {
			return p
		}
	}
	if probe, err := s.registry.New(svcType); err == nil {
		if p, ok := probe.(SnapshotArchiveProvider); ok {
			return p
		}
	}
	return nil
}
