package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Install downloads and atomically installs the requested engine version into the local cache.
func (m *Manager) Install(ctx context.Context, engine, version string, progress func(downloaded, total int64)) (*Resolved, error) {
	return m.installToCache(ctx, m.cacheDir, engine, version, progress)
}

func (m *Manager) installToCache(ctx context.Context, cacheDir, engine, version string, progress func(downloaded, total int64)) (*Resolved, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}

	major, fullVersion, downloadURL, err := postgresArtifactURL(m.getBaseURL(), m.goos, m.goarch, version)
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
	// Clean any orphaned temp downloads/staging dirs left behind by interrupted runs
	// (safe because we hold the process-wide targetLock for this version).
	cleanStaleTempEntries(parentDir)

	tmpArchive, err := os.CreateTemp(parentDir, ".download-*.jar.tmp")
	if err != nil {
		return nil, fmt.Errorf("create temp download file: %w", err)
	}
	tmpArchivePath := tmpArchive.Name()
	defer os.Remove(tmpArchivePath)

	if err := m.downloadFile(ctx, downloadURL, tmpArchive, progress); err != nil {
		tmpArchive.Close()
		return nil, err
	}
	if err := tmpArchive.Close(); err != nil {
		return nil, fmt.Errorf("close downloaded archive: %w", err)
	}

	// Rename with .jar extension so extractArchive detects format cleanly.
	jarPath := strings.TrimSuffix(tmpArchivePath, ".tmp")
	if err := os.Rename(tmpArchivePath, jarPath); err != nil {
		return nil, fmt.Errorf("prepare downloaded archive: %w", err)
	}
	defer os.Remove(jarPath)

	meta := installMeta{
		Engine:       eng,
		Version:      fullVersion,
		MajorVersion: major,
		Platform:     m.platformDirName(),
		SourceURL:    downloadURL,
		InstalledAt:  time.Now().UTC(),
	}

	return m.stageAndSwap(ctx, parentDir, m.installDir(cacheDir, eng, major), jarPath, meta, SourceDownloaded)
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

	return m.stageAndSwap(ctx, parentDir, m.installDir(m.cacheDir, eng, major), filepath.Clean(archivePath), meta, SourceCache)
}

func (m *Manager) stageAndSwap(ctx context.Context, parentDir, targetDir, archivePath string, meta installMeta, source string) (*Resolved, error) {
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

	return &Resolved{
		Engine:      meta.Engine,
		Version:     meta.Version,
		BinDir:      filepath.Join(targetDir, "bin"),
		Source:      source,
		InstalledAt: meta.InstalledAt,
	}, nil
}

func (m *Manager) downloadFile(ctx context.Context, url string, dst io.Writer, progress func(downloaded, total int64)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("build download request: %w", err)
	}
	req.Header.Set("User-Agent", "midbox-runtime-manager/1.0")

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s failed with HTTP %d", url, resp.StatusCode)
	}

	total := resp.ContentLength
	var reader io.Reader = resp.Body
	if progress != nil {
		reader = &progressReader{
			r:        resp.Body,
			total:    total,
			callback: progress,
		}
	}

	if _, err := io.Copy(dst, reader); err != nil {
		return fmt.Errorf("read download stream from %s: %w", url, err)
	}
	return nil
}

type progressReader struct {
	r          io.Reader
	downloaded int64
	total      int64
	callback   func(downloaded, total int64)
}

func (p *progressReader) Read(buf []byte) (int, error) {
	n, err := p.r.Read(buf)
	if n > 0 {
		p.downloaded += int64(n)
		p.callback(p.downloaded, p.total)
	}
	return n, err
}

func resolveImportVersion(engine, version string) (major, stored string, err error) {
	trimmed := strings.TrimSpace(version)
	if trimmed == "" {
		major = postgresDefaultMajor()
		return major, major, nil
	}
	major, err = parseMajorVersion(trimmed)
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
