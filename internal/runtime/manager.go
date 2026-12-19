package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	globalTargetLocksMu sync.Mutex
	globalTargetLocks   = make(map[string]*sync.Mutex)
)

// Manager resolves, caches, downloads, imports, and removes native runtimes.
type Manager struct {
	cacheDir     string
	baseURL      string
	httpClient   *http.Client
	goos         string
	goarch       string
	lookPath     func(file string) (string, error)
	probeVersion func(ctx context.Context, binPath string) (string, error)

	mu sync.Mutex
}

// NewManager creates a runtime Manager backed by cacheDir.
// When cacheDir is empty, DefaultCacheDir() is used.
func NewManager(cacheDir string) *Manager {
	dir := strings.TrimSpace(cacheDir)
	if dir == "" {
		dir = DefaultCacheDir()
	}
	baseURL := strings.TrimSpace(os.Getenv("MIDBOX_RUNTIME_BASE_URL"))
	if baseURL == "" {
		baseURL = DefaultRuntimeBaseURL
	}
	return &Manager{
		cacheDir:     filepath.Clean(dir),
		baseURL:      strings.TrimRight(baseURL, "/"),
		httpClient:   &http.Client{Timeout: 10 * time.Minute},
		goos:         goruntime.GOOS,
		goarch:       goruntime.GOARCH,
		lookPath:     exec.LookPath,
		probeVersion: defaultProbeVersion,
	}
}

// CacheDir returns the root directory used for cached runtimes.
func (m *Manager) CacheDir() string {
	return m.cacheDir
}

// SetBaseURL overrides the runtime download base URL (useful for mirrors and tests).
func (m *Manager) SetBaseURL(baseURL string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" {
		m.baseURL = DefaultRuntimeBaseURL
		return
	}
	m.baseURL = trimmed
}

// ResolveDownloadInfo returns the resolved major version, full version, download URL,
// and target install directory for the requested engine/version and optional custom URL.
func (m *Manager) ResolveDownloadInfo(engine, version, customURL string) (major, fullVersion, downloadURL, targetDir string, err error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return "", "", "", "", err
	}
	major, fullVersion, downloadURL, err = resolvePostgresDownloadURL(m.getBaseURL(), customURL, m.goos, m.goarch, version)
	if err != nil {
		return "", "", "", "", err
	}
	return major, fullVersion, downloadURL, m.installDir(m.cacheDir, eng, major), nil
}

func (m *Manager) getBaseURL() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.baseURL
}

func (m *Manager) targetLock(key string) *sync.Mutex {
	globalTargetLocksMu.Lock()
	defer globalTargetLocksMu.Unlock()
	lk, ok := globalTargetLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		globalTargetLocks[key] = lk
	}
	return lk
}

func (m *Manager) platformDirName() string {
	return m.goos + "-" + m.goarch
}

func (m *Manager) installDir(cacheDir, engine, major string) string {
	return filepath.Join(cacheDir, engine, major, m.platformDirName())
}

// Resolve locates a runtime according to priority:
//  1. spec.BinaryDir -> Source "explicit"
//  2. local cache    -> Source "cache"
//  3. system PATH    -> Source "system"
//  4. auto-download  -> Source "downloaded" (when spec.AutoDownload is true)
func (m *Manager) Resolve(ctx context.Context, spec Spec) (*Resolved, error) {
	engine, err := validateEngine(spec.Engine)
	if err != nil {
		return nil, err
	}

	// 1. Explicit binary directory.
	if binDir := strings.TrimSpace(spec.BinaryDir); binDir != "" {
		return m.resolveExplicit(ctx, engine, spec.Version, binDir)
	}

	cacheDir := m.cacheDir
	if override := strings.TrimSpace(spec.CacheDir); override != "" {
		cacheDir = filepath.Clean(override)
	}

	requestedMajor := ""
	cacheMajor := postgresDefaultMajor()
	if strings.TrimSpace(spec.Version) != "" {
		major, err := resolveRequestedMajor(engine, spec.Version)
		if err != nil {
			return nil, err
		}
		requestedMajor = major
		cacheMajor = major
	}

	// 2. Local cache.
	if res, ok := m.checkCache(cacheDir, engine, cacheMajor); ok {
		return res, nil
	}

	// 3. System PATH detection.
	if res, ok := m.detectSystem(ctx, engine, requestedMajor); ok {
		return res, nil
	}

	// 4. Optional auto-download.
	if spec.AutoDownload {
		return m.installToCache(ctx, cacheDir, engine, spec.Version, spec.DownloadURL, spec.OnProgress)
	}

	return nil, fmt.Errorf("%w: %s %s not found in cache (%s) or system PATH", ErrNotFound, engine, cacheMajor, cacheDir)
}

// Status performs a non-downloading check of local cache and system PATH.
// It returns (nil, nil) if the runtime is valid but not currently installed.
func (m *Manager) Status(engine, version string) (*Resolved, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	requestedMajor := ""
	cacheMajor := postgresDefaultMajor()
	if strings.TrimSpace(version) != "" {
		major, err := resolveRequestedMajor(eng, version)
		if err != nil {
			return nil, err
		}
		requestedMajor = major
		cacheMajor = major
	}

	if res, ok := m.checkCache(m.cacheDir, eng, cacheMajor); ok {
		return res, nil
	}
	if res, ok := m.detectSystem(context.Background(), eng, requestedMajor); ok {
		return res, nil
	}
	return nil, nil
}

// ListInstalled returns all cached runtimes for engine (or all engines if empty),
// ordered from newest major version to oldest.
func (m *Manager) ListInstalled(engine string) ([]Resolved, error) {
	var engines []string
	if strings.TrimSpace(engine) != "" {
		eng, err := validateEngine(engine)
		if err != nil {
			return nil, err
		}
		engines = []string{eng}
	} else {
		entries, err := os.ReadDir(m.cacheDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return []Resolved{}, nil
			}
			return nil, fmt.Errorf("read cache dir %s: %w", m.cacheDir, err)
		}
		for _, e := range entries {
			if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
				engines = append(engines, e.Name())
			}
		}
	}

	results := make([]Resolved, 0)
	for _, eng := range engines {
		engDir := filepath.Join(m.cacheDir, eng)
		versionDirs, err := os.ReadDir(engDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read engine cache dir %s: %w", engDir, err)
		}
		for _, vd := range versionDirs {
			if !vd.IsDir() || strings.HasPrefix(vd.Name(), ".") {
				continue
			}
			if res, ok := m.checkCache(m.cacheDir, eng, vd.Name()); ok {
				results = append(results, *res)
			}
		}
	}

	sort.Slice(results, func(i, j int) bool {
		if results[i].Engine != results[j].Engine {
			return results[i].Engine < results[j].Engine
		}
		mi, _ := parseMajorVersion(results[i].Version)
		mj, _ := parseMajorVersion(results[j].Version)
		ni, errI := strconv.Atoi(mi)
		nj, errJ := strconv.Atoi(mj)
		if errI == nil && errJ == nil && ni != nj {
			return ni > nj
		}
		return results[i].Version > results[j].Version
	})

	return results, nil
}

// Remove deletes a cached runtime for the current platform.
func (m *Manager) Remove(engine, version string) error {
	eng, err := validateEngine(engine)
	if err != nil {
		return err
	}
	major, err := parseMajorVersion(version)
	if err != nil || major == "" {
		return fmt.Errorf("%w: %q", ErrUnsupportedVersion, version)
	}

	lockKey := fmt.Sprintf("%s|%s|%s|%s", m.cacheDir, eng, major, m.platformDirName())
	lk := m.targetLock(lockKey)
	lk.Lock()
	defer lk.Unlock()

	targetDir := m.installDir(m.cacheDir, eng, major)
	if _, err := os.Stat(targetDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("runtime %s/%s not installed: %w", eng, major, os.ErrNotExist)
		}
		return err
	}
	if err := os.RemoveAll(targetDir); err != nil {
		return fmt.Errorf("remove runtime %s/%s: %w", eng, major, err)
	}

	// Best-effort cleanup of empty major version directory.
	majorDir := filepath.Dir(targetDir)
	if entries, err := os.ReadDir(majorDir); err == nil && len(entries) == 0 {
		_ = os.Remove(majorDir)
	}
	return nil
}

func (m *Manager) resolveExplicit(ctx context.Context, engine, requestedVersion, binDir string) (*Resolved, error) {
	cleaned := filepath.Clean(binDir)
	requiredBins := requiredBinariesForEngine(engine, m.goos)
	if err := validateBinDir(cleaned, m.goos, requiredBins); err != nil {
		return nil, err
	}

	pgBin := filepath.Join(cleaned, binaryName("postgres", m.goos))
	var installedAt time.Time
	if st, err := os.Stat(pgBin); err == nil {
		installedAt = st.ModTime().UTC()
	}

	ver := strings.TrimSpace(requestedVersion)
	if out, err := m.probeVersion(ctx, pgBin); err == nil {
		if parsedFull, _, ok := parsePostgresVersionOutput(out); ok {
			ver = parsedFull
		}
	}
	if ver == "" {
		ver = "unknown"
	}

	return &Resolved{
		Engine:      engine,
		Version:     ver,
		BinDir:      cleaned,
		Source:      SourceExplicit,
		InstalledAt: installedAt,
	}, nil
}

func (m *Manager) checkCache(cacheDir, engine, major string) (*Resolved, bool) {
	targetDir := m.installDir(cacheDir, engine, major)
	binDir := filepath.Join(targetDir, "bin")
	requiredBins := requiredBinariesForEngine(engine, m.goos)
	if err := validateBinDir(binDir, m.goos, requiredBins); err != nil {
		return nil, false
	}

	res := &Resolved{
		Engine:  engine,
		Version: major,
		BinDir:  binDir,
		Source:  SourceCache,
	}

	if meta, err := readInstallMeta(filepath.Join(targetDir, metaFileName)); err == nil {
		if meta.Version != "" {
			res.Version = meta.Version
		}
		res.InstalledAt = meta.InstalledAt
	} else if st, statErr := os.Stat(binDir); statErr == nil {
		res.InstalledAt = st.ModTime().UTC()
	}

	return res, true
}

func (m *Manager) detectSystem(ctx context.Context, engine, requestedMajor string) (*Resolved, bool) {
	if engine != EnginePostgres || m.lookPath == nil {
		return nil, false
	}
	pgPath, err := m.lookPath(binaryName("postgres", m.goos))
	if err != nil || strings.TrimSpace(pgPath) == "" {
		return nil, false
	}

	binDir := filepath.Dir(pgPath)
	requiredBins := requiredBinariesForEngine(engine, m.goos)
	if err := validateBinDir(binDir, m.goos, requiredBins); err != nil {
		// Fallback to symlink target directory (e.g. Homebrew keg links).
		resolvedPath, symErr := filepath.EvalSymlinks(pgPath)
		if symErr != nil {
			return nil, false
		}
		binDir = filepath.Dir(resolvedPath)
		if err := validateBinDir(binDir, m.goos, requiredBins); err != nil {
			return nil, false
		}
		pgPath = filepath.Join(binDir, binaryName("postgres", m.goos))
	}

	out, err := m.probeVersion(ctx, pgPath)
	if err != nil {
		return nil, false
	}
	fullVer, majorVer, ok := parsePostgresVersionOutput(out)
	if !ok {
		return nil, false
	}
	if requestedMajor != "" && majorVer != requestedMajor {
		return nil, false
	}

	var installedAt time.Time
	if st, err := os.Stat(pgPath); err == nil {
		installedAt = st.ModTime().UTC()
	}

	return &Resolved{
		Engine:      engine,
		Version:     fullVer,
		BinDir:      binDir,
		Source:      SourceSystem,
		InstalledAt: installedAt,
	}, true
}

func defaultProbeVersion(ctx context.Context, binPath string) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, binPath, "--version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func requiredBinariesForEngine(engine, goos string) []string {
	switch engine {
	case EnginePostgres:
		return postgresRequiredBinaries(goos)
	default:
		return nil
	}
}

func resolveRequestedMajor(engine, version string) (string, error) {
	switch engine {
	case EnginePostgres:
		if strings.TrimSpace(version) == "" {
			return postgresDefaultMajor(), nil
		}
		major, err := parseMajorVersion(version)
		if err != nil {
			return "", err
		}
		return major, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedEngine, engine)
	}
}
