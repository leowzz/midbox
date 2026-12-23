package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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
	cacheDir       string
	baseURL        string
	mysqlBaseURL   string
	livekitBaseURL string
	httpClient     *http.Client
	goos           string
	goarch         string
	lookPath       func(file string) (string, error)
	probeVersion   func(ctx context.Context, binPath string) (string, error)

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
	mysqlBaseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("MIDBOX_MYSQL_BASE_URL")), "/")
	livekitBaseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("MIDBOX_LIVEKIT_BASE_URL")), "/")
	return &Manager{
		cacheDir:       filepath.Clean(dir),
		baseURL:        strings.TrimRight(baseURL, "/"),
		mysqlBaseURL:   mysqlBaseURL,
		livekitBaseURL: livekitBaseURL,
		httpClient:     &http.Client{Timeout: 10 * time.Minute},
		goos:           goruntime.GOOS,
		goarch:         goruntime.GOARCH,
		lookPath:       exec.LookPath,
		probeVersion:   defaultProbeVersion,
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
		m.mysqlBaseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("MIDBOX_MYSQL_BASE_URL")), "/")
		m.livekitBaseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("MIDBOX_LIVEKIT_BASE_URL")), "/")
		return
	}
	m.baseURL = trimmed
	m.mysqlBaseURL = trimmed
	m.livekitBaseURL = trimmed
}

// ResolveDownloadInfo returns the resolved major version, full version, download URL,
// and target install directory for the requested engine/version and optional custom URL.
func (m *Manager) ResolveDownloadInfo(engine, version, customURL string) (major, fullVersion, downloadURL, targetDir string, err error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return "", "", "", "", err
	}
	major, fullVersion, downloadURL, err = m.resolveEngineDownloadURL(eng, customURL, version)
	if err != nil {
		return "", "", "", "", err
	}
	return major, fullVersion, downloadURL, m.installDir(m.cacheDir, eng, major), nil
}

func (m *Manager) resolveEngineDownloadURL(engine, customURL, version string) (major, fullVersion, downloadURL string, err error) {
	switch engine {
	case EnginePostgres:
		return resolvePostgresDownloadURL(m.getBaseURL(), customURL, m.goos, m.goarch, version)
	case EngineMySQL:
		return resolveMySQLDownloadURL(m.getMySQLBaseURL(), customURL, m.goos, m.goarch, version)
	case EngineLiveKit:
		return resolveLiveKitDownloadURL(m.getLiveKitBaseURL(), customURL, m.goos, m.goarch, version)
	default:
		return "", "", "", fmt.Errorf("%w: %q", ErrUnsupportedEngine, engine)
	}
}

func (m *Manager) getMySQLBaseURL() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mysqlBaseURL
}

func (m *Manager) getLiveKitBaseURL() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.livekitBaseURL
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
//  3. system PATH    -> Source "system" (and well-known OS locations)
//  4. auto-download  -> Source "downloaded" (when spec.AutoDownload is true)
//
// When spec.RequiredExtensions is non-empty, candidates missing required extensions
// are skipped in favor of later candidates that satisfy them (e.g. a system PostgreSQL
// installation with pgvector installed).
func (m *Manager) Resolve(ctx context.Context, spec Spec) (*Resolved, error) {
	engine, err := validateEngine(spec.Engine)
	if err != nil {
		return nil, err
	}
	reqExts := NormalizeExtensionList(spec.RequiredExtensions)

	cacheDir := m.cacheDir
	if override := strings.TrimSpace(spec.CacheDir); override != "" {
		cacheDir = filepath.Clean(override)
	}

	// 1. Explicit binary directory.
	if binDir := strings.TrimSpace(spec.BinaryDir); binDir != "" {
		res, err := m.resolveExplicit(ctx, engine, spec.Version, binDir)
		if err != nil {
			return nil, err
		}
		major := requestedOrResolvedMajor(engine, spec.Version, res.Version)
		if missing := m.enrichAndCheckExtensions(ctx, cacheDir, res, major, reqExts); len(missing) > 0 {
			return nil, missingExtensionsError(engine, major, res, missing)
		}
		return res, nil
	}

	requestedMajor := ""
	cacheMajor := defaultMajorForEngine(engine)
	if strings.TrimSpace(spec.Version) != "" {
		major, err := resolveRequestedMajor(engine, spec.Version)
		if err != nil {
			return nil, err
		}
		requestedMajor = major
		cacheMajor = major
	}

	var firstIncomplete *Resolved
	var firstMissing []string

	// 2. Local cache.
	if res, ok := m.checkCache(cacheDir, engine, cacheMajor); ok {
		if len(reqExts) > 0 {
			_ = m.syncCachedRuntimeExtensions(cacheDir, engine, cacheMajor)
		}
		missing := m.enrichAndCheckExtensions(ctx, cacheDir, res, cacheMajor, reqExts)
		if len(missing) == 0 {
			return res, nil
		}
		firstIncomplete = res
		firstMissing = missing
	}

	// 3. System PATH detection (+ well-known distro dirs when using default LookPath).
	for _, res := range m.detectSystemCandidates(ctx, engine, requestedMajor) {
		resMajor := requestedOrResolvedMajor(engine, requestedMajor, res.Version)
		missing := m.enrichAndCheckExtensions(ctx, cacheDir, res, resMajor, reqExts)
		if len(missing) == 0 {
			return res, nil
		}
		if firstIncomplete == nil {
			firstIncomplete = res
			firstMissing = missing
		}
	}

	// 4. Optional auto-download (skip only if a matching runtime already exists locally and lacks extensions).
	if spec.AutoDownload && firstIncomplete == nil {
		res, err := m.installToCache(ctx, cacheDir, engine, spec.Version, spec.DownloadURL, spec.OnProgress)
		if err != nil {
			return nil, err
		}
		if len(reqExts) > 0 {
			_ = m.syncCachedRuntimeExtensions(cacheDir, engine, cacheMajor)
		}
		missing := m.enrichAndCheckExtensions(ctx, cacheDir, res, cacheMajor, reqExts)
		if len(missing) > 0 {
			return nil, missingExtensionsError(engine, cacheMajor, res, missing)
		}
		return res, nil
	}

	if firstIncomplete != nil && len(firstMissing) > 0 {
		return nil, missingExtensionsError(engine, cacheMajor, firstIncomplete, firstMissing)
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
	cacheMajor := defaultMajorForEngine(eng)
	if strings.TrimSpace(version) != "" {
		major, err := resolveRequestedMajor(eng, version)
		if err != nil {
			return nil, err
		}
		requestedMajor = major
		cacheMajor = major
	}

	if res, ok := m.checkCache(m.cacheDir, eng, cacheMajor); ok {
		m.enrichAndCheckExtensions(context.Background(), m.cacheDir, res, cacheMajor, nil)
		return res, nil
	}
	if res, ok := m.detectSystem(context.Background(), eng, requestedMajor); ok {
		resMajor := requestedOrResolvedMajor(eng, requestedMajor, res.Version)
		m.enrichAndCheckExtensions(context.Background(), m.cacheDir, res, resMajor, nil)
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
		return compareVersionDesc(results[i].Version, results[j].Version)
	})

	return results, nil
}

// Remove deletes a cached runtime for the current platform.
func (m *Manager) Remove(engine, version string) error {
	eng, err := validateEngine(engine)
	if err != nil {
		return err
	}
	if strings.TrimSpace(version) == "" {
		return fmt.Errorf("%w: %q", ErrUnsupportedVersion, version)
	}
	major, err := resolveRequestedMajor(eng, version)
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

	primaryBin := filepath.Join(cleaned, primaryBinaryForEngine(engine, m.goos))
	var installedAt time.Time
	if st, err := os.Stat(primaryBin); err == nil {
		installedAt = st.ModTime().UTC()
	}

	ver := strings.TrimSpace(requestedVersion)
	if out, err := m.probeVersion(ctx, primaryBin); err == nil {
		if parsedFull, _, ok := parseVersionOutputForEngine(engine, out); ok {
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
	cands := m.detectSystemCandidates(ctx, engine, requestedMajor)
	if len(cands) == 0 {
		return nil, false
	}
	return cands[0], true
}

func (m *Manager) detectSystemCandidates(ctx context.Context, engine, requestedMajor string) []*Resolved {
	if m.lookPath == nil {
		return nil
	}
	primaryBinName := primaryBinaryForEngine(engine, m.goos)
	if primaryBinName == "" {
		return nil
	}
	seenDirs := make(map[string]struct{})
	var out []*Resolved

	addCandidate := func(binPath string) {
		binDir := filepath.Dir(binPath)
		requiredBins := requiredBinariesForEngine(engine, m.goos)
		if err := validateBinDir(binDir, m.goos, requiredBins); err != nil {
			resolvedPath, symErr := filepath.EvalSymlinks(binPath)
			if symErr != nil {
				return
			}
			binDir = filepath.Dir(resolvedPath)
			if err := validateBinDir(binDir, m.goos, requiredBins); err != nil {
				return
			}
			binPath = filepath.Join(binDir, primaryBinName)
		}
		cleanBin := filepath.Clean(binDir)
		if _, dup := seenDirs[cleanBin]; dup {
			return
		}
		seenDirs[cleanBin] = struct{}{}

		probeOut, err := m.probeVersion(ctx, binPath)
		if err != nil {
			return
		}
		fullVer, majorVer, ok := parseVersionOutputForEngine(engine, probeOut)
		if !ok {
			return
		}
		if requestedMajor != "" && majorVer != requestedMajor {
			return
		}
		var installedAt time.Time
		if st, err := os.Stat(binPath); err == nil {
			installedAt = st.ModTime().UTC()
		}
		out = append(out, &Resolved{
			Engine:      engine,
			Version:     fullVer,
			BinDir:      cleanBin,
			Source:      SourceSystem,
			InstalledAt: installedAt,
		})
	}

	if binPath, err := m.lookPath(primaryBinName); err == nil && strings.TrimSpace(binPath) != "" {
		addCandidate(binPath)
	}

	// Scan well-known OS package dirs only when using real exec.LookPath so mocked tests stay isolated.
	if isDefaultLookPath(m.lookPath) {
		for _, dir := range wellKnownBinDirsForEngine(engine, requestedMajor, m.goos) {
			binPath := filepath.Join(dir, primaryBinName)
			if st, err := os.Stat(binPath); err == nil && !st.IsDir() {
				addCandidate(binPath)
			}
		}
	}
	return out
}

func isDefaultLookPath(fn func(string) (string, error)) bool {
	if fn == nil {
		return false
	}
	return reflect.ValueOf(fn).Pointer() == reflect.ValueOf(exec.LookPath).Pointer()
}

func wellKnownPostgresBinDirs(major, goos string) []string {
	switch goos {
	case "darwin":
		return []string{
			"/opt/homebrew/opt/postgresql@" + major + "/bin",
			"/usr/local/opt/postgresql@" + major + "/bin",
		}
	case "linux":
		return []string{
			"/usr/lib/postgresql/" + major + "/bin",
			"/usr/pgsql-" + major + "/bin",
		}
	default:
		return nil
	}
}

func (m *Manager) enrichAndCheckExtensions(ctx context.Context, cacheDir string, res *Resolved, major string, required []string) []string {
	if res == nil || res.Engine != EnginePostgres {
		return nil
	}
	builtins, shareDir, libDir := DiscoverPostgresExtensions(ctx, res.BinDir)
	res.ShareDir = shareDir
	res.LibDir = libDir

	avail := make(map[string]struct{}, len(builtins))
	for _, info := range builtins {
		avail[info.Name] = struct{}{}
	}

	overlayRoot := m.overlayRoot(cacheDir, res.Engine, major)
	ovShare := filepath.Join(overlayRoot, "share")
	ovLib := filepath.Join(overlayRoot, "lib")
	majorNum := parseMajorInt(major)
	supportsOverlay := majorNum >= 18 || res.Source == SourceCache || res.Source == SourceDownloaded
	if supportsOverlay {
		if HasOverlayFiles(ovShare) {
			res.OverlayShareDir = ovShare
		}
		if HasOverlayFiles(ovLib) {
			res.OverlayLibDir = ovLib
		}
		for _, info := range m.listOverlayExtensions(cacheDir, res.Engine, major) {
			avail[info.Name] = struct{}{}
		}
	}

	if len(avail) > 0 {
		names := make([]string, 0, len(avail))
		for name := range avail {
			names = append(names, name)
		}
		sort.Strings(names)
		res.Extensions = names
	}

	var missing []string
	for _, req := range required {
		if _, ok := avail[req]; !ok {
			missing = append(missing, req)
		}
	}
	return missing
}

func requestedOrResolvedMajor(engine, requested, resolved string) string {
	if m, err := resolveRequestedMajor(engine, resolved); err == nil && m != "" {
		return m
	}
	if m, err := resolveRequestedMajor(engine, requested); err == nil && m != "" {
		return m
	}
	return defaultMajorForEngine(engine)
}

func missingExtensionsError(engine, major string, res *Resolved, missing []string) error {
	return fmt.Errorf(
		"%w: %s %s runtime (%s, bin_dir=%s) is missing [%s]; import with 'midbox runtime ext import %s --version %s --name %s --from <archive|dir>' or install the extension into a system PostgreSQL %s installation",
		ErrMissingExtensions, engine, major, res.Source, res.BinDir, strings.Join(missing, ", "), engine, major, missing[0], major,
	)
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
	case EngineMySQL:
		return mysqlRequiredBinaries(goos)
	case EngineLiveKit:
		return livekitRequiredBinaries(goos)
	default:
		return nil
	}
}

func defaultMajorForEngine(engine string) string {
	switch engine {
	case EnginePostgres:
		return postgresDefaultMajor()
	case EngineMySQL:
		return mysqlDefaultSeries()
	case EngineLiveKit:
		return livekitDefaultMajor()
	default:
		return ""
	}
}

func primaryBinaryForEngine(engine, goos string) string {
	switch engine {
	case EnginePostgres:
		return binaryName("postgres", goos)
	case EngineMySQL:
		return binaryName("mysqld", goos)
	case EngineLiveKit:
		return binaryName("livekit-server", goos)
	default:
		return ""
	}
}

func parseVersionOutputForEngine(engine, output string) (full string, major string, ok bool) {
	switch engine {
	case EnginePostgres:
		return parsePostgresVersionOutput(output)
	case EngineMySQL:
		return parseMySQLVersionOutput(output)
	case EngineLiveKit:
		return parseLiveKitVersionOutput(output)
	default:
		return "", "", false
	}
}

func wellKnownBinDirsForEngine(engine, major, goos string) []string {
	switch engine {
	case EnginePostgres:
		if major == "" {
			return nil
		}
		return wellKnownPostgresBinDirs(major, goos)
	case EngineMySQL:
		return wellKnownMySQLBinDirs(major, goos)
	case EngineLiveKit:
		switch goos {
		case "darwin":
			return []string{"/opt/homebrew/bin", "/usr/local/bin"}
		case "linux":
			return []string{"/usr/local/bin", "/usr/bin"}
		default:
			return nil
		}
	default:
		return nil
	}
}

func resolveRequestedMajor(engine, version string) (string, error) {
	switch engine {
	case EnginePostgres, EngineLiveKit:
		if strings.TrimSpace(version) == "" {
			return defaultMajorForEngine(engine), nil
		}
		trimmed := strings.TrimPrefix(strings.TrimSpace(version), "v")
		major, err := parseMajorVersion(trimmed)
		if err != nil {
			return "", err
		}
		return major, nil
	case EngineMySQL:
		return parseMySQLSeries(version)
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedEngine, engine)
	}
}

func compareVersionDesc(a, b string) bool {
	pa := parseNumericSegments(a)
	pb := parseNumericSegments(b)
	n := len(pa)
	if len(pb) < n {
		n = len(pb)
	}
	for i := 0; i < n; i++ {
		if pa[i] != pb[i] {
			return pa[i] > pb[i]
		}
	}
	if len(pa) != len(pb) {
		return len(pa) > len(pb)
	}
	return a > b
}

func parseNumericSegments(v string) []int {
	v = strings.TrimPrefix(strings.TrimSpace(v), "v")
	if idx := strings.IndexAny(v, "-+ "); idx > 0 {
		v = v[:idx]
	}
	parts := strings.Split(v, ".")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil {
			break
		}
		out = append(out, n)
	}
	return out
}
