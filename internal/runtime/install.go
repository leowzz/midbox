package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Install downloads and atomically installs the requested engine version into the local cache.
func (m *Manager) Install(ctx context.Context, engine, version string, progress func(downloaded, total int64)) (*Resolved, error) {
	var onProgress func(ProgressEvent)
	if progress != nil {
		onProgress = func(ev ProgressEvent) {
			if ev.Phase == PhaseDownloading {
				progress(ev.DownloadedBytes, ev.TotalBytes)
			}
		}
	}
	return m.installToCache(ctx, m.cacheDir, engine, version, "", onProgress)
}

// InstallWithProgress downloads (with HTTP Range resume support) and atomically installs
// the requested engine version into the local cache while streaming rich ProgressEvents.
func (m *Manager) InstallWithProgress(ctx context.Context, engine, version string, onProgress func(ProgressEvent)) (*Resolved, error) {
	return m.installToCache(ctx, m.cacheDir, engine, version, "", onProgress)
}

func (m *Manager) installToCache(ctx context.Context, cacheDir, engine, version, customURL string, onProgress func(ProgressEvent)) (*Resolved, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}

	major, fullVersion, downloadURL, err := m.resolveEngineDownloadURL(eng, customURL, version)
	if err != nil {
		return nil, err
	}

	lockKey := fmt.Sprintf("%s|%s|%s|%s", cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	// Avoid redundant download if a concurrent caller already installed it.
	if cached, ok := m.checkCache(cacheDir, eng, major); ok {
		return cached, nil
	}

	parentDir := filepath.Join(cacheDir, eng, major)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return nil, fmt.Errorf("create runtime cache dir %s: %w", parentDir, err)
	}
	// Clean orphaned temp staging/backup dirs while keeping resumable .partial-* files intact.
	cleanStaleTempEntries(parentDir)

	jarPath, err := m.downloadFileResumable(ctx, parentDir, eng, major, fullVersion, downloadURL, onProgress)
	if err != nil {
		return nil, err
	}

	if onProgress != nil {
		var archiveSize int64
		if fi, statErr := os.Stat(jarPath); statErr == nil {
			archiveSize = fi.Size()
		}
		onProgress(ProgressEvent{
			Engine:          eng,
			Version:         major,
			FullVersion:     fullVersion,
			Phase:           PhaseExtracting,
			URL:             downloadURL,
			DownloadedBytes: archiveSize,
			TotalBytes:      archiveSize,
			Percent:         100,
			UpdatedAt:       time.Now().UTC(),
		})
	}

	meta := installMeta{
		Engine:       eng,
		Version:      fullVersion,
		MajorVersion: major,
		Platform:     m.platformDirName(),
		SourceURL:    downloadURL,
		InstalledAt:  time.Now().UTC(),
	}

	resolved, err := m.stageAndSwap(ctx, cacheDir, parentDir, m.installDir(cacheDir, eng, major), jarPath, meta, SourceDownloaded)
	if err != nil {
		// If extraction failed (and wasn't merely context cancellation), discard the potentially
		// corrupted partial archive so the next retry starts fresh cleanly.
		if ctx.Err() == nil {
			removePartialFiles(parentDir, m.platformDirName())
		}
		return nil, err
	}

	removePartialFiles(parentDir, m.platformDirName())
	if onProgress != nil {
		onProgress(ProgressEvent{
			Engine:      eng,
			Version:     major,
			FullVersion: fullVersion,
			Phase:       PhaseDone,
			URL:         downloadURL,
			Percent:     100,
			UpdatedAt:   time.Now().UTC(),
		})
	}
	return resolved, nil
}

// ImportArchive imports a local runtime archive (.jar, .zip, .tar.xz/.txz, .tar.gz/.tgz)
// or local directory into the cache atomically.
func (m *Manager) ImportArchive(ctx context.Context, engine, version, archivePath string) (*Resolved, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(archivePath) == "" {
		return nil, fmt.Errorf("archive path is required")
	}

	major, storedVersion, err := resolveImportVersion(eng, version)
	if err != nil {
		return nil, err
	}

	lockKey := fmt.Sprintf("%s|%s|%s|%s", m.cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	parentDir := filepath.Join(m.cacheDir, eng, major)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return nil, fmt.Errorf("create runtime cache dir %s: %w", parentDir, err)
	}

	meta := installMeta{
		Engine:       eng,
		Version:      storedVersion,
		MajorVersion: major,
		Platform:     m.platformDirName(),
		InstalledAt:  time.Now().UTC(),
	}

	return m.stageAndSwap(ctx, m.cacheDir, parentDir, m.installDir(m.cacheDir, eng, major), filepath.Clean(archivePath), meta, SourceCache)
}

func (m *Manager) stageAndSwap(ctx context.Context, cacheDir, parentDir, targetDir, archivePath string, meta installMeta, source string) (*Resolved, error) {
	stagingDir, err := os.MkdirTemp(parentDir, ".staging-*")
	if err != nil {
		return nil, fmt.Errorf("create staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	if err := extractArchive(ctx, archivePath, stagingDir); err != nil {
		return nil, fmt.Errorf("extract runtime archive: %w", err)
	}

	requiredBins := requiredBinariesForEngine(meta.Engine, m.goos)
	if err := normalizeExtractedLayout(stagingDir, m.goos, requiredBins); err != nil {
		return nil, fmt.Errorf("validate extracted runtime: %w", err)
	}

	compactRuntimeDir(stagingDir, m.goos, m.goarch)

	if err := writeInstallMeta(filepath.Join(stagingDir, metaFileName), meta); err != nil {
		return nil, err
	}

	if err := atomicReplaceDir(stagingDir, targetDir, parentDir); err != nil {
		return nil, err
	}
	cleanupStaging = false
	_ = m.syncCachedRuntimeExtensions(cacheDir, meta.Engine, meta.MajorVersion)

	return &Resolved{
		Engine:      meta.Engine,
		Version:     meta.Version,
		BinDir:      filepath.Join(targetDir, "bin"),
		Source:      source,
		InstalledAt: meta.InstalledAt,
	}, nil
}

func resolveImportVersion(engine, version string) (major, stored string, err error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(version), "v")
	if trimmed == "" {
		major = defaultMajorForEngine(engine)
		return major, major, nil
	}
	major, err = resolveRequestedMajor(engine, trimmed)
	if err != nil || major == "" {
		return "", "", fmt.Errorf("%w: %q", ErrUnsupportedVersion, version)
	}
	return major, trimmed, nil
}

func writeInstallMeta(path string, meta installMeta) error {
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal runtime metadata: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write runtime metadata: %w", err)
	}
	return nil
}

func readInstallMeta(path string) (*installMeta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var meta installMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

func atomicReplaceDir(stagingDir, targetDir, parentDir string) error {
	if _, err := os.Stat(targetDir); errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(stagingDir, targetDir); err != nil {
			return fmt.Errorf("install runtime into %s: %w", targetDir, err)
		}
		return nil
	}

	backupDir := filepath.Join(parentDir, fmt.Sprintf(".backup-%d", time.Now().UnixNano()))
	if err := os.Rename(targetDir, backupDir); err != nil {
		return fmt.Errorf("backup existing runtime %s: %w", targetDir, err)
	}
	if err := os.Rename(stagingDir, targetDir); err != nil {
		_ = os.Rename(backupDir, targetDir)
		return fmt.Errorf("replace runtime %s: %w", targetDir, err)
	}
	_ = os.RemoveAll(backupDir)
	return nil
}

func cleanStaleTempEntries(parentDir string) {
	entries, err := os.ReadDir(parentDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".download-") || strings.HasPrefix(name, ".staging-") || strings.HasPrefix(name, ".backup-") {
			_ = os.RemoveAll(filepath.Join(parentDir, name))
		}
	}
}
