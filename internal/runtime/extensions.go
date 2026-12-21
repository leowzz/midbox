package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

var (
	validExtNameRe      = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	extDefaultVerRe     = regexp.MustCompile(`(?m)^\s*default_version\s*=\s*'([^']+)'`)
	pgExtAliasToControl = map[string]string{
		"pgvector": "vector",
	}
)

// ExtensionInfo describes a discovered built-in or overlay runtime extension.
type ExtensionInfo struct {
	Name         string    `json:"name"`
	Version      string    `json:"version,omitempty"`
	Source       string    `json:"source"` // "builtin" | "overlay"
	SourceURL    string    `json:"source_url,omitempty"`
	ControlPath  string    `json:"control_path,omitempty"`
	LibraryPaths []string  `json:"library_paths,omitempty"`
	InstalledAt  time.Time `json:"installed_at,omitempty"`
}

// ExtensionOverlay describes the overlay directory layout for a runtime major version.
type ExtensionOverlay struct {
	Engine       string          `json:"engine"`
	MajorVersion string          `json:"major_version"`
	Platform     string          `json:"platform"`
	ShareDir     string          `json:"share_dir"`
	LibDir       string          `json:"lib_dir"`
	Extensions   []ExtensionInfo `json:"extensions"`
}

type extensionInstallMeta struct {
	Name         string    `json:"name"`
	Version      string    `json:"version,omitempty"`
	Engine       string    `json:"engine"`
	MajorVersion string    `json:"major_version"`
	Platform     string    `json:"platform"`
	SourceURL    string    `json:"source_url,omitempty"`
	OverlayFiles []string  `json:"overlay_files"`
	SyncedFiles  []string  `json:"synced_files,omitempty"`
	InstalledAt  time.Time `json:"installed_at"`
}

// NormalizeExtensionName canonicalizes an extension name and maps common aliases (e.g. pgvector -> vector).
func NormalizeExtensionName(raw string) string {
	n := strings.ToLower(strings.TrimSpace(raw))
	if mapped, ok := pgExtAliasToControl[n]; ok {
		return mapped
	}
	return n
}

// NormalizeExtensionList deduplicates and canonicalizes a list of extension names.
func NormalizeExtensionList(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		n := NormalizeExtensionName(item)
		if n == "" {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	return out
}

func validateExtensionName(raw string) (string, error) {
	n := NormalizeExtensionName(raw)
	if !validExtNameRe.MatchString(n) {
		return "", fmt.Errorf("invalid extension name %q (must match ^[a-z0-9][a-z0-9_-]{0,63}$)", raw)
	}
	return n, nil
}

func (m *Manager) overlayRoot(cacheDir, engine, major string) string {
	return filepath.Join(cacheDir, "extensions", engine, major, m.platformDirName())
}

// OverlayDirs returns the overlay share directory (containing extension/*.control)
// and lib directory (containing native shared libraries) for an engine major version.
func (m *Manager) OverlayDirs(engine, version string) (shareDir, libDir string, err error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return "", "", err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return "", "", err
	}
	root := m.overlayRoot(m.cacheDir, eng, major)
	return filepath.Join(root, "share"), filepath.Join(root, "lib"), nil
}

// HasOverlayFiles reports whether dir exists and contains at least one file (recursively).
func HasOverlayFiles(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	found := false
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		found = true
		return fs.SkipAll
	})
	return found
}

// ProbePostgresPaths locates the share directory (parent of extension/*.control)
// and pkglibdir for a PostgreSQL binDir. It tries `pg_config` first and falls back
// to probing standard relative directory layouts.
func ProbePostgresPaths(ctx context.Context, binDir string) (shareDir, libDir string) {
	cleaned := filepath.Clean(binDir)
	pgCfg := filepath.Join(cleaned, "pg_config")
	if _, err := os.Stat(pgCfg); err != nil {
		pgCfg = filepath.Join(cleaned, "pg_config.exe")
	}
	if st, err := os.Stat(pgCfg); err == nil && !st.IsDir() {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		out, cmdErr := exec.CommandContext(probeCtx, pgCfg, "--sharedir", "--pkglibdir").Output()
		cancel()
		if cmdErr == nil {
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if len(lines) >= 2 {
				candShare := strings.TrimSpace(lines[0])
				candLib := strings.TrimSpace(lines[1])
				if info, err := os.Stat(candShare); err == nil && info.IsDir() {
					shareDir = candShare
				}
				if info, err := os.Stat(candLib); err == nil && info.IsDir() {
					libDir = candLib
				}
			}
		}
	}

	root := filepath.Dir(cleaned)
	if shareDir == "" {
		shareCandidates := []string{
			filepath.Join(root, "share"),
			filepath.Join(root, "share", "postgresql"),
		}
		if matches, err := filepath.Glob(filepath.Join(root, "share", "postgresql@*")); err == nil {
			shareCandidates = append(shareCandidates, matches...)
		}
		for _, cand := range shareCandidates {
			if info, err := os.Stat(filepath.Join(cand, "extension")); err == nil && info.IsDir() {
				shareDir = cand
				break
			}
		}
	}
	if libDir == "" {
		libCandidates := []string{
			filepath.Join(root, "lib"),
			filepath.Join(root, "lib", "postgresql"),
		}
		if matches, err := filepath.Glob(filepath.Join(root, "lib", "postgresql@*")); err == nil {
			libCandidates = append(libCandidates, matches...)
		}
		for _, cand := range libCandidates {
			if info, err := os.Stat(cand); err == nil && info.IsDir() {
				libDir = cand
				break
			}
		}
	}
	return shareDir, libDir
}

// DiscoverPostgresExtensions scans a PostgreSQL binDir's share/extension directory
// for available *.control extension descriptors.
func DiscoverPostgresExtensions(ctx context.Context, binDir string) ([]ExtensionInfo, string, string) {
	shareDir, libDir := ProbePostgresPaths(ctx, binDir)
	if shareDir == "" {
		return nil, shareDir, libDir
	}
	exts := scanControlDir(filepath.Join(shareDir, "extension"), "builtin")
	return exts, shareDir, libDir
}

func scanControlDir(extDir, source string) []ExtensionInfo {
	entries, err := os.ReadDir(extDir)
	if err != nil {
		return nil
	}
	out := make([]ExtensionInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".control") {
			continue
		}
		extName := strings.TrimSuffix(name, ".control")
		ctrlPath := filepath.Join(extDir, name)
		ver := parseControlDefaultVersion(ctrlPath)
		var modTime time.Time
		if info, err := entry.Info(); err == nil {
			modTime = info.ModTime().UTC()
		}
		out = append(out, ExtensionInfo{
			Name:        strings.ToLower(extName),
			Version:     ver,
			Source:      source,
			ControlPath: ctrlPath,
			InstalledAt: modTime,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func parseControlDefaultVersion(ctrlPath string) string {
	data, err := os.ReadFile(ctrlPath)
	if err != nil {
		return ""
	}
	if m := extDefaultVerRe.FindSubmatch(data); len(m) >= 2 {
		return strings.TrimSpace(string(m[1]))
	}
	return ""
}

func (m *Manager) listOverlayExtensions(cacheDir, engine, major string) []ExtensionInfo {
	root := m.overlayRoot(cacheDir, engine, major)
	installedDir := filepath.Join(root, "installed")
	byName := make(map[string]ExtensionInfo)

	if entries, err := os.ReadDir(installedDir); err == nil {
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(installedDir, entry.Name()))
			if err != nil {
				continue
			}
			var meta extensionInstallMeta
			if err := json.Unmarshal(raw, &meta); err != nil || meta.Name == "" {
				continue
			}
			ctrlPath := filepath.Join(root, "share", "extension", meta.Name+".control")
			var libs []string
			for _, rel := range meta.OverlayFiles {
				if strings.HasPrefix(rel, "lib/") {
					libs = append(libs, filepath.Join(root, filepath.FromSlash(rel)))
				}
			}
			byName[meta.Name] = ExtensionInfo{
				Name:         meta.Name,
				Version:      meta.Version,
				Source:       "overlay",
				SourceURL:    meta.SourceURL,
				ControlPath:  ctrlPath,
				LibraryPaths: libs,
				InstalledAt:  meta.InstalledAt,
			}
		}
	}

	// Also pick up any manually dropped .control files in overlay/share/extension.
	for _, info := range scanControlDir(filepath.Join(root, "share", "extension"), "overlay") {
		if _, exists := byName[info.Name]; !exists {
			byName[info.Name] = info
		}
	}

	out := make([]ExtensionInfo, 0, len(byName))
	for _, info := range byName {
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ListExtensions merges built-in extensions (from binDir or the resolved runtime)
// with overlay extensions for the requested engine and major version.
func (m *Manager) ListExtensions(ctx context.Context, engine, version, binDir string) ([]ExtensionInfo, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return nil, err
	}

	merged := make(map[string]ExtensionInfo)
	targetBin := strings.TrimSpace(binDir)
	if targetBin == "" {
		if res, stErr := m.Status(eng, major); stErr == nil && res != nil {
			targetBin = res.BinDir
		}
	}
	if targetBin != "" {
		builtins, _, _ := DiscoverPostgresExtensions(ctx, targetBin)
		for _, info := range builtins {
			merged[info.Name] = info
		}
	}
	for _, info := range m.listOverlayExtensions(m.cacheDir, eng, major) {
		merged[info.Name] = info
	}

	out := make([]ExtensionInfo, 0, len(merged))
	for _, info := range merged {
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// ImportExtension extracts an extension archive (.tar.gz/.tgz/.tar.xz/.txz/.zip)
// or directory into the versioned overlay directory and syncs it into any cached runtime.
func (m *Manager) ImportExtension(ctx context.Context, engine, version, name, fromPath string) (*ExtensionInfo, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(fromPath) == "" {
		return nil, fmt.Errorf("extension source path is required")
	}

	root := m.overlayRoot(m.cacheDir, eng, major)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create extension overlay dir %s: %w", root, err)
	}
	stagingDir, err := os.MkdirTemp(root, ".staging-ext-*")
	if err != nil {
		return nil, fmt.Errorf("create extension staging dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(stagingDir) }()

	if err := extractArchive(ctx, filepath.Clean(fromPath), stagingDir); err != nil {
		return nil, fmt.Errorf("extract extension archive: %w", err)
	}

	var controlFiles []string
	var sqlFiles []string
	var libFiles []string
	walkErr := filepath.WalkDir(stagingDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		lower := strings.ToLower(d.Name())
		switch {
		case strings.HasSuffix(lower, ".control"):
			controlFiles = append(controlFiles, p)
		case strings.HasSuffix(lower, ".sql"):
			sqlFiles = append(sqlFiles, p)
		case strings.HasSuffix(lower, ".so"), strings.HasSuffix(lower, ".dylib"), strings.HasSuffix(lower, ".dll"), strings.HasSuffix(lower, ".bc"):
			libFiles = append(libFiles, p)
		}
		return nil
	})
	if walkErr != nil {
		return nil, fmt.Errorf("scan extracted extension files: %w", walkErr)
	}
	if len(controlFiles) == 0 {
		return nil, fmt.Errorf("no PostgreSQL .control file found in %q", fromPath)
	}

	extName := strings.TrimSpace(name)
	if extName == "" {
		if len(controlFiles) == 1 {
			extName = strings.TrimSuffix(filepath.Base(controlFiles[0]), ".control")
		} else {
			sort.Strings(controlFiles)
			extName = strings.TrimSuffix(filepath.Base(controlFiles[0]), ".control")
		}
	}
	extName, err = validateExtensionName(extName)
	if err != nil {
		return nil, err
	}

	lockKey := fmt.Sprintf("ext|%s|%s|%s|%s", m.cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	shareExtDir := filepath.Join(root, "share", "extension")
	libDir := filepath.Join(root, "lib")
	installedDir := filepath.Join(root, "installed")
	for _, d := range []string{shareExtDir, libDir, installedDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("create overlay dir %s: %w", d, err)
		}
	}

	var overlayFiles []string
	var extVersion string
	for _, src := range append(controlFiles, sqlFiles...) {
		base := filepath.Base(src)
		dst := filepath.Join(shareExtDir, base)
		if err := copyFileAtomic(src, dst, 0o644); err != nil {
			return nil, fmt.Errorf("install extension file %s: %w", base, err)
		}
		overlayFiles = append(overlayFiles, "share/extension/"+base)
		if strings.EqualFold(base, extName+".control") {
			extVersion = parseControlDefaultVersion(dst)
		}
	}
	if extVersion == "" {
		extVersion = parseControlDefaultVersion(filepath.Join(shareExtDir, strings.ToLower(filepath.Base(controlFiles[0]))))
	}

	var installedLibPaths []string
	for _, src := range libFiles {
		base := filepath.Base(src)
		dst := filepath.Join(libDir, base)
		if err := copyFileAtomic(src, dst, 0o755); err != nil {
			return nil, fmt.Errorf("install extension library %s: %w", base, err)
		}
		overlayFiles = append(overlayFiles, "lib/"+base)
		installedLibPaths = append(installedLibPaths, dst)
	}
	sort.Strings(overlayFiles)
	sort.Strings(installedLibPaths)

	meta := extensionInstallMeta{
		Name:         extName,
		Version:      extVersion,
		Engine:       eng,
		MajorVersion: major,
		Platform:     m.platformDirName(),
		OverlayFiles: overlayFiles,
		InstalledAt:  time.Now().UTC(),
	}

	// Sync into cached runtime (essential for PG < 18 which lacks extension_control_path).
	if synced, syncErr := m.syncOverlayFilesToCachedRuntime(m.cacheDir, eng, major, root, overlayFiles); syncErr == nil {
		meta.SyncedFiles = synced
	}

	if err := fsutil.WriteJSONAtomic(filepath.Join(installedDir, extName+".json"), meta, 0o644); err != nil {
		return nil, fmt.Errorf("write extension metadata: %w", err)
	}

	return &ExtensionInfo{
		Name:         extName,
		Version:      extVersion,
		Source:       "overlay",
		ControlPath:  filepath.Join(shareExtDir, extName+".control"),
		LibraryPaths: installedLibPaths,
		InstalledAt:  meta.InstalledAt,
	}, nil
}

// InstallExtension downloads an extension archive from customURL (or MIDBOX_RUNTIME_EXT_BASE_URL)
// and imports it into the versioned overlay directory.
func (m *Manager) InstallExtension(ctx context.Context, engine, version, name, customURL string) (*ExtensionInfo, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return nil, err
	}
	extName, err := validateExtensionName(name)
	if err != nil {
		return nil, err
	}

	downloadURL, err := resolveExtensionDownloadURL(eng, major, extName, m.goos, m.goarch, customURL)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build extension download request: %w", err)
	}
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download extension %s from %s: %w", extName, downloadURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download extension %s returned HTTP %d (%s)", extName, resp.StatusCode, downloadURL)
	}

	tmpFile, err := os.CreateTemp("", "midbox-ext-*"+archiveExtOrDefault(downloadURL))
	if err != nil {
		return nil, fmt.Errorf("create temp extension archive: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	if _, err := io.Copy(tmpFile, resp.Body); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("save extension archive: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("close extension archive: %w", err)
	}

	info, err := m.ImportExtension(ctx, eng, major, extName, tmpPath)
	if err != nil {
		return nil, err
	}

	metaPath := filepath.Join(m.overlayRoot(m.cacheDir, eng, major), "installed", extName+".json")
	if raw, readErr := os.ReadFile(metaPath); readErr == nil {
		var meta extensionInstallMeta
		if json.Unmarshal(raw, &meta) == nil {
			meta.SourceURL = downloadURL
			_ = fsutil.WriteJSONAtomic(metaPath, meta, 0o644)
		}
	}
	return info, nil
}

// RemoveExtension deletes an installed overlay extension and any files synced into cached runtimes.
func (m *Manager) RemoveExtension(engine, version, name string) error {
	eng, err := validateEngine(engine)
	if err != nil {
		return err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return err
	}
	extName, err := validateExtensionName(name)
	if err != nil {
		return err
	}

	lockKey := fmt.Sprintf("ext|%s|%s|%s|%s", m.cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	root := m.overlayRoot(m.cacheDir, eng, major)
	metaPath := filepath.Join(root, "installed", extName+".json")
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("extension %s is not installed in overlay for %s %s: %w", extName, eng, major, os.ErrNotExist)
		}
		return err
	}
	var meta extensionInstallMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return fmt.Errorf("parse extension metadata %s: %w", metaPath, err)
	}
	for _, rel := range meta.OverlayFiles {
		_ = os.Remove(filepath.Join(root, filepath.FromSlash(rel)))
	}
	for _, syncedPath := range meta.SyncedFiles {
		_ = os.Remove(syncedPath)
	}
	return os.Remove(metaPath)
}

// SyncCachedRuntimeExtensions copies all overlay extension files into a cached runtime
// directory (ensuring PG 16/17 cached binaries can load overlay extensions without PG 18 GUCs).
func (m *Manager) SyncCachedRuntimeExtensions(engine, version string) error {
	eng, err := validateEngine(engine)
	if err != nil {
		return err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return err
	}
	return m.syncCachedRuntimeExtensions(m.cacheDir, eng, major)
}

func (m *Manager) syncCachedRuntimeExtensions(cacheDir, engine, major string) error {
	root := m.overlayRoot(cacheDir, engine, major)
	installedDir := filepath.Join(root, "installed")
	entries, err := os.ReadDir(installedDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		metaPath := filepath.Join(installedDir, entry.Name())
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			continue
		}
		var meta extensionInstallMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			continue
		}
		synced, syncErr := m.syncOverlayFilesToCachedRuntime(cacheDir, engine, major, root, meta.OverlayFiles)
		if syncErr != nil {
			return syncErr
		}
		if len(synced) > 0 {
			meta.SyncedFiles = synced
			_ = fsutil.WriteJSONAtomic(metaPath, meta, 0o644)
		}
	}
	return nil
}

func (m *Manager) syncOverlayFilesToCachedRuntime(cacheDir, engine, major, overlayRoot string, relFiles []string) ([]string, error) {
	if len(relFiles) == 0 {
		return nil, nil
	}
	targetDir := m.installDir(cacheDir, engine, major)
	binDir := filepath.Join(targetDir, "bin")
	if err := validateBinDir(binDir, m.goos, requiredBinariesForEngine(engine, m.goos)); err != nil {
		return nil, nil
	}
	shareDir, libDir := ProbePostgresPaths(context.Background(), binDir)
	if shareDir == "" {
		shareDir = filepath.Join(targetDir, "share")
	}
	if libDir == "" {
		libDir = filepath.Join(targetDir, "lib")
	}
	var synced []string
	for _, rel := range relFiles {
		src := filepath.Join(overlayRoot, filepath.FromSlash(rel))
		var dst string
		var mode fs.FileMode = 0o644
		switch {
		case strings.HasPrefix(rel, "share/extension/"):
			dst = filepath.Join(shareDir, "extension", filepath.Base(rel))
		case strings.HasPrefix(rel, "lib/"):
			dst = filepath.Join(libDir, filepath.Base(rel))
			mode = 0o755
		default:
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return synced, err
		}
		if err := copyFileAtomic(src, dst, mode); err != nil {
			return synced, err
		}
		synced = append(synced, dst)
	}
	return synced, nil
}

func resolveExtensionDownloadURL(engine, major, name, goos, goarch, customURL string) (string, error) {
	target := postgresPlatformArtifacts[goos+"/"+goarch]
	if target == "" {
		target = goos + "-" + goarch
	}
	raw := strings.TrimSpace(customURL)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("MIDBOX_RUNTIME_EXT_BASE_URL"))
	}
	if raw == "" {
		return "", fmt.Errorf("no extension URL configured; pass --url <archive-url>, set MIDBOX_RUNTIME_EXT_BASE_URL, or run 'midbox runtime ext import %s --version %s --name %s --from <archive|dir>'", engine, major, name)
	}
	expanded := strings.NewReplacer(
		"{engine}", engine,
		"{major}", major,
		"{name}", name,
		"{target}", target,
		"{os}", goos,
		"{arch}", goarch,
	).Replace(raw)
	if isDirectArchiveURL(expanded) {
		return expanded, nil
	}
	base := strings.TrimRight(expanded, "/")
	return fmt.Sprintf("%s/%s/%s-%s%s-%s.tar.gz", base, name, name, engine, major, target), nil
}

func copyFileAtomic(src, dst string, mode fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	data, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	return fsutil.AtomicWriteFile(dst, data, mode)
}

func parseMajorInt(version string) int {
	m, err := parseMajorVersion(version)
	if err != nil || m == "" {
		return 0
	}
	n, _ := strconv.Atoi(m)
	return n
}
