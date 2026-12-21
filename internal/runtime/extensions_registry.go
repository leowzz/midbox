package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

const defaultPGXNBaseURL = "https://api.pgxn.org"

// RemoteExtensionEntry describes an extension available from the curated catalog or PGXN.
type RemoteExtensionEntry struct {
	Name            string   `json:"name"`
	DisplayName     string   `json:"display_name,omitempty"`
	Aliases         []string `json:"aliases,omitempty"`
	Dist            string   `json:"dist,omitempty"`
	Version         string   `json:"version,omitempty"`
	Summary         string   `json:"summary"`
	Category        string   `json:"category,omitempty"`
	Homepage        string   `json:"homepage,omitempty"`
	Author          string   `json:"author,omitempty"`
	Source          string   `json:"source"`         // "curated" | "pgxn"
	InstallMethod   string   `json:"install_method"` // "prebuilt" | "pgxs" | "unavailable"
	Installable     bool     `json:"installable"`
	Installed       bool     `json:"installed"`
	RequiresPreload bool     `json:"requires_preload,omitempty"`
	PreloadLibrary  string   `json:"preload_library,omitempty"`
}

// RemoteExtensionSearchResult is returned by SearchRemoteExtensions.
type RemoteExtensionSearchResult struct {
	Engine        string                 `json:"engine"`
	Version       string                 `json:"version"`
	Platform      string                 `json:"platform"`
	Query         string                 `json:"query"`
	PGXSAvailable bool                   `json:"pgxs_available"`
	PGXSHint      string                 `json:"pgxs_hint,omitempty"`
	PGXNError     string                 `json:"pgxn_error,omitempty"`
	Items         []RemoteExtensionEntry `json:"items"`
}

// RemoteExtensionInstallRequest describes a one-click remote extension installation.
type RemoteExtensionInstallRequest struct {
	Name      string `json:"name"`
	Dist      string `json:"dist,omitempty"`
	Version   string `json:"version,omitempty"`
	CustomURL string `json:"url,omitempty"`
}

// RemoteExtensionInstallResult describes the outcome of InstallRemoteExtension.
type RemoteExtensionInstallResult struct {
	Extension       *ExtensionInfo `json:"extension"`
	Version         string         `json:"version"`
	BuildMethod     string         `json:"build_method"` // "prebuilt" | "pgxs"
	SourceURL       string         `json:"source_url,omitempty"`
	RequiresPreload bool           `json:"requires_preload,omitempty"`
	PreloadLibrary  string         `json:"preload_library,omitempty"`
}

func pgxnBaseURL() string {
	if raw := strings.TrimSpace(os.Getenv("MIDBOX_PGXN_BASE_URL")); raw != "" {
		return strings.TrimRight(raw, "/")
	}
	return defaultPGXNBaseURL
}

// ProbePGXS checks whether local PGXS compilation (pg_config + make + C compiler) is available.
func (m *Manager) ProbePGXS(ctx context.Context, engine, version, binDir string) (bool, string) {
	if m.goos == "windows" {
		return false, "PGXS source compilation is only available on macOS and Linux; on Windows use a prebuilt archive URL or local import."
	}
	targetBin := strings.TrimSpace(binDir)
	if targetBin == "" {
		if res, err := m.Status(engine, version); err == nil && res != nil {
			targetBin = res.BinDir
		}
	}
	if targetBin == "" {
		return false, "PostgreSQL runtime is not downloaded yet; start or install the runtime first to enable PGXS compilation."
	}
	pgConfig := filepath.Join(targetBin, binaryName("pg_config", m.goos))
	if _, err := os.Stat(pgConfig); err != nil {
		return false, fmt.Sprintf("pg_config not found in %s", targetBin)
	}
	if _, err := exec.LookPath("make"); err != nil {
		return false, "GNU make not found in PATH"
	}
	hasCC := false
	for _, cc := range []string{"cc", "clang", "gcc"} {
		if _, err := exec.LookPath(cc); err == nil {
			hasCC = true
			break
		}
	}
	if !hasCC {
		return false, "C compiler (cc/clang/gcc) not found in PATH"
	}
	if m.goos == "darwin" {
		if _, err := exec.LookPath("xcrun"); err != nil {
			return false, "Xcode Command Line Tools (xcrun) not found in PATH"
		}
	}
	return true, ""
}

// SearchRemoteExtensions searches curated popular extensions and optionally queries PGXN live.
func (m *Manager) SearchRemoteExtensions(
	ctx context.Context,
	engine, version, binDir, query string,
	includePGXN bool,
) (*RemoteExtensionSearchResult, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return nil, err
	}

	pgxsOK, pgxsHint := m.ProbePGXS(ctx, eng, major, binDir)
	installedSet := make(map[string]struct{})
	if localExts, err := m.ListExtensions(ctx, eng, major, binDir); err == nil {
		for _, e := range localExts {
			installedSet[strings.ToLower(e.Name)] = struct{}{}
		}
	}

	q := strings.ToLower(strings.TrimSpace(query))
	byName := make(map[string]RemoteExtensionEntry)
	order := make([]string, 0, len(curatedPGExtensions))

	for _, spec := range curatedPGExtensions {
		if q != "" && !matchesCuratedQuery(spec, q) {
			continue
		}
		method := "unavailable"
		if spec.PrebuiltURL != nil && spec.PrebuiltURL(major, m.goos, m.goarch) != "" {
			method = "prebuilt"
		} else if spec.Dist != "" && pgxsOK {
			method = "pgxs"
		}
		_, isInstalled := installedSet[strings.ToLower(spec.Name)]
		entry := RemoteExtensionEntry{
			Name:            spec.Name,
			DisplayName:     spec.DisplayName,
			Aliases:         spec.Aliases,
			Dist:            spec.Dist,
			Version:         spec.FallbackVersion,
			Summary:         spec.Summary,
			Category:        spec.Category,
			Homepage:        spec.Homepage,
			Source:          "curated",
			InstallMethod:   method,
			Installable:     method != "unavailable",
			Installed:       isInstalled,
			RequiresPreload: spec.RequiresPreload,
			PreloadLibrary:  spec.PreloadLibrary,
		}
		byName[spec.Name] = entry
		order = append(order, spec.Name)
	}

	var pgxnErrMsg string
	if includePGXN && q != "" {
		hits, pgxnErr := m.searchPGXN(ctx, q)
		if pgxnErr != nil {
			pgxnErrMsg = pgxnErr.Error()
		} else {
			for _, hit := range hits {
				norm := NormalizeExtensionName(hit.Extension)
				if norm == "" {
					norm = NormalizeExtensionName(hit.Dist)
				}
				if norm == "" {
					continue
				}
				if existing, ok := byName[norm]; ok {
					if hit.Version != "" {
						existing.Version = hit.Version
					}
					if existing.Dist == "" {
						existing.Dist = hit.Dist
					}
					if existing.Author == "" {
						existing.Author = hit.UserName
					}
					byName[norm] = existing
					continue
				}
				method := "unavailable"
				if pgxsOK && hit.Dist != "" {
					method = "pgxs"
				}
				_, isInstalled := installedSet[strings.ToLower(norm)]
				byName[norm] = RemoteExtensionEntry{
					Name:          norm,
					DisplayName:   hit.Extension,
					Dist:          hit.Dist,
					Version:       hit.Version,
					Summary:       strings.TrimSpace(hit.Abstract),
					Homepage:      fmt.Sprintf("https://pgxn.org/dist/%s/", url.PathEscape(hit.Dist)),
					Author:        hit.UserName,
					Source:        "pgxn",
					InstallMethod: method,
					Installable:   method != "unavailable",
					Installed:     isInstalled,
				}
				order = append(order, norm)
			}
		}
	}

	items := make([]RemoteExtensionEntry, 0, len(order))
	for _, k := range order {
		items = append(items, byName[k])
	}

	return &RemoteExtensionSearchResult{
		Engine:        eng,
		Version:       major,
		Platform:      m.platformDirName(),
		Query:         strings.TrimSpace(query),
		PGXSAvailable: pgxsOK,
		PGXSHint:      pgxsHint,
		PGXNError:     pgxnErrMsg,
		Items:         items,
	}, nil
}

type pgxnSearchResponse struct {
	Hits []pgxnSearchHit `json:"hits"`
}

type pgxnSearchHit struct {
	Extension string `json:"extension"`
	Dist      string `json:"dist"`
	Version   string `json:"version"`
	Abstract  string `json:"abstract"`
	UserName  string `json:"user_name"`
}

func (m *Manager) searchPGXN(ctx context.Context, query string) ([]pgxnSearchHit, error) {
	searchCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	endpoint := fmt.Sprintf("%s/search/extensions?q=%s&l=20", pgxnBaseURL(), url.QueryEscape(query))
	req, err := http.NewRequestWithContext(searchCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("PGXN search unavailable: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("PGXN search returned HTTP %d", resp.StatusCode)
	}
	var payload pgxnSearchResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode PGXN search response: %w", err)
	}
	return payload.Hits, nil
}

type pgxnDistResponse struct {
	Version  string `json:"version"`
	Releases struct {
		Stable []struct {
			Version string `json:"version"`
		} `json:"stable"`
		Testing []struct {
			Version string `json:"version"`
		} `json:"testing"`
	} `json:"releases"`
}

func (m *Manager) resolvePGXNDownloadURL(ctx context.Context, dist, requestedVersion string) (downloadURL, resolvedVersion string, err error) {
	d := strings.ToLower(strings.TrimSpace(dist))
	if d == "" {
		return "", "", fmt.Errorf("PGXN distribution name is required")
	}
	ver := strings.TrimSpace(requestedVersion)
	if ver == "" {
		metaCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		metaURL := fmt.Sprintf("%s/dist/%s.json", pgxnBaseURL(), url.PathEscape(d))
		req, reqErr := http.NewRequestWithContext(metaCtx, http.MethodGet, metaURL, nil)
		if reqErr != nil {
			return "", "", reqErr
		}
		resp, doErr := m.httpClient.Do(req)
		if doErr != nil {
			return "", "", fmt.Errorf("query PGXN dist %q: %w", d, doErr)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", "", fmt.Errorf("PGXN dist %q not found (HTTP %d)", d, resp.StatusCode)
		}
		var meta pgxnDistResponse
		if decErr := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&meta); decErr != nil {
			return "", "", fmt.Errorf("decode PGXN dist %q: %w", d, decErr)
		}
		if len(meta.Releases.Stable) > 0 && meta.Releases.Stable[0].Version != "" {
			ver = meta.Releases.Stable[0].Version
		} else if meta.Version != "" {
			ver = meta.Version
		} else if len(meta.Releases.Testing) > 0 && meta.Releases.Testing[0].Version != "" {
			ver = meta.Releases.Testing[0].Version
		}
		if ver == "" {
			return "", "", fmt.Errorf("no release version found on PGXN for %q", d)
		}
	}
	u := fmt.Sprintf("%s/dist/%s/%s/%s-%s.zip",
		pgxnBaseURL(), url.PathEscape(d), url.PathEscape(ver), url.PathEscape(d), url.PathEscape(ver))
	return u, ver, nil
}

// InstallRemoteExtension installs an extension from a direct URL, curated prebuilt binary,
// or PGXN source archive (compiled automatically via PGXS against the managed PostgreSQL runtime).
func (m *Manager) InstallRemoteExtension(
	ctx context.Context,
	engine, version, binDir string,
	req RemoteExtensionInstallRequest,
) (*RemoteExtensionInstallResult, error) {
	eng, err := validateEngine(engine)
	if err != nil {
		return nil, err
	}
	major, err := resolveRequestedMajor(eng, version)
	if err != nil {
		return nil, err
	}
	extName, err := validateExtensionName(req.Name)
	if err != nil {
		return nil, err
	}

	curated, hasCurated := findCuratedPGExtension(extName)
	if hasCurated && curated.Name != "" {
		extName = curated.Name
	}

	// 1. Direct URL or MIDBOX_RUNTIME_EXT_BASE_URL
	customURL := strings.TrimSpace(req.CustomURL)
	if customURL != "" {
		info, method, err := m.downloadAndInstallArchive(ctx, eng, major, binDir, extName, customURL, false)
		if err != nil {
			return nil, err
		}
		return &RemoteExtensionInstallResult{
			Extension:       info,
			Version:         major,
			BuildMethod:     method,
			SourceURL:       customURL,
			RequiresPreload: curated.RequiresPreload,
			PreloadLibrary:  curated.PreloadLibrary,
		}, nil
	}

	// 2. Curated prebuilt binary if available for (major, os, arch)
	if hasCurated && curated.PrebuiltURL != nil {
		if prebuilt := curated.PrebuiltURL(major, m.goos, m.goarch); prebuilt != "" {
			info, method, err := m.downloadAndInstallArchive(ctx, eng, major, binDir, extName, prebuilt, false)
			if err == nil {
				return &RemoteExtensionInstallResult{
					Extension:       info,
					Version:         major,
					BuildMethod:     method,
					SourceURL:       prebuilt,
					RequiresPreload: curated.RequiresPreload,
					PreloadLibrary:  curated.PreloadLibrary,
				}, nil
			}
			// If prebuilt download fails and we have a PGXN dist + PGXS, fall through to PGXS build.
			if curated.Dist == "" {
				return nil, err
			}
		}
	}

	// 3. PGXN distribution (built via PGXS against the managed runtime)
	dist := strings.TrimSpace(req.Dist)
	if dist == "" && hasCurated {
		dist = curated.Dist
	}
	if dist == "" {
		dist = extName
	}
	pgxnURL, _, err := m.resolvePGXNDownloadURL(ctx, dist, req.Version)
	if err != nil {
		return nil, err
	}
	info, method, err := m.downloadAndInstallArchive(ctx, eng, major, binDir, extName, pgxnURL, true)
	if err != nil {
		return nil, err
	}
	return &RemoteExtensionInstallResult{
		Extension:       info,
		Version:         major,
		BuildMethod:     method,
		SourceURL:       pgxnURL,
		RequiresPreload: curated.RequiresPreload,
		PreloadLibrary:  curated.PreloadLibrary,
	}, nil
}

func (m *Manager) downloadAndInstallArchive(
	ctx context.Context,
	engine, major, binDir, extName, downloadURL string,
	preferPGXS bool,
) (*ExtensionInfo, string, error) {
	dlCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return nil, "", fmt.Errorf("build extension download request: %w", err)
	}
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("download extension %s from %s: %w", extName, downloadURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("download extension %s returned HTTP %d (%s)", extName, resp.StatusCode, downloadURL)
	}

	tmpDir, err := os.MkdirTemp("", "midbox-ext-build-*")
	if err != nil {
		return nil, "", fmt.Errorf("create temp workspace: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	archivePath := filepath.Join(tmpDir, "archive"+archiveExtOrDefault(downloadURL))
	f, err := os.Create(archivePath)
	if err != nil {
		return nil, "", fmt.Errorf("create temp archive: %w", err)
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		_ = f.Close()
		return nil, "", fmt.Errorf("save extension archive: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, "", fmt.Errorf("close extension archive: %w", err)
	}

	extractDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(extractDir, 0o755); err != nil {
		return nil, "", err
	}
	if err := extractArchive(ctx, archivePath, extractDir); err != nil {
		return nil, "", fmt.Errorf("extract extension archive: %w", err)
	}

	hasSharedLib, hasMakefile := inspectExtractedExtension(extractDir)
	needsBuild := false
	if preferPGXS {
		needsBuild = hasMakefile
	} else if !hasSharedLib && hasMakefile {
		needsBuild = true
	}

	importSource := extractDir
	buildMethod := "prebuilt"
	if needsBuild {
		stageDir, buildErr := m.buildPGXSSource(ctx, engine, major, binDir, extractDir)
		if buildErr != nil {
			return nil, "", buildErr
		}
		importSource = stageDir
		buildMethod = "pgxs"
	}

	info, err := m.ImportExtension(ctx, engine, major, extName, importSource)
	if err != nil {
		return nil, "", err
	}

	metaPath := filepath.Join(m.overlayRoot(m.cacheDir, engine, major), "installed", info.Name+".json")
	if raw, readErr := os.ReadFile(metaPath); readErr == nil {
		var meta extensionInstallMeta
		if json.Unmarshal(raw, &meta) == nil {
			meta.SourceURL = downloadURL
			_ = fsutil.WriteJSONAtomic(metaPath, meta, 0o644)
		}
	}
	return info, buildMethod, nil
}

func inspectExtractedExtension(root string) (hasSharedLib bool, hasMakefile bool) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		base := d.Name()
		lower := strings.ToLower(base)
		if base == "Makefile" || base == "GNUmakefile" {
			hasMakefile = true
		}
		if strings.HasSuffix(lower, ".so") || strings.HasSuffix(lower, ".dylib") || strings.HasSuffix(lower, ".dll") {
			hasSharedLib = true
		}
		return nil
	})
	return hasSharedLib, hasMakefile
}

func (m *Manager) buildPGXSSource(ctx context.Context, engine, major, binDir, extractDir string) (string, error) {
	ok, hint := m.ProbePGXS(ctx, engine, major, binDir)
	if !ok {
		return "", fmt.Errorf("cannot compile extension via PGXS: %s", hint)
	}
	targetBin := strings.TrimSpace(binDir)
	if targetBin == "" {
		res, err := m.Status(engine, major)
		if err != nil || res == nil {
			return "", fmt.Errorf("cannot locate PostgreSQL %s runtime bin directory", major)
		}
		targetBin = res.BinDir
	}
	pgConfig := filepath.Join(targetBin, binaryName("pg_config", m.goos))
	makeDir, err := findMakefileDir(extractDir)
	if err != nil {
		return "", err
	}

	baseArgs := []string{
		"-C", makeDir,
		"PG_CONFIG=" + pgConfig,
		"with_llvm=no",
		"OPTFLAGS=",
	}
	if m.goos == "darwin" {
		if sdkBytes, sdkErr := exec.CommandContext(ctx, "xcrun", "--show-sdk-path").Output(); sdkErr == nil {
			if sdk := strings.TrimSpace(string(sdkBytes)); sdk != "" {
				baseArgs = append(baseArgs, "PG_SYSROOT="+sdk)
			}
		}
	}

	buildCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()

	// Build
	var buildOut bytes.Buffer
	buildCmd := exec.CommandContext(buildCtx, "make", baseArgs...)
	buildCmd.Stdout = &buildOut
	buildCmd.Stderr = &buildOut
	if err := buildCmd.Run(); err != nil {
		return "", fmt.Errorf("PGXS make failed: %w\n%s", err, tailString(buildOut.String(), 1200))
	}

	// Stage install into isolated DESTDIR
	stageDir := filepath.Join(filepath.Dir(extractDir), "pgxs-stage")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return "", err
	}
	installArgs := append(append([]string(nil), baseArgs...), "install", "DESTDIR="+stageDir)
	var installOut bytes.Buffer
	installCmd := exec.CommandContext(buildCtx, "make", installArgs...)
	installCmd.Stdout = &installOut
	installCmd.Stderr = &installOut
	if err := installCmd.Run(); err != nil {
		return "", fmt.Errorf("PGXS make install failed: %w\n%s", err, tailString(installOut.String(), 1200))
	}
	return stageDir, nil
}

func findMakefileDir(root string) (string, error) {
	var candidates []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		depth := strings.Count(rel, string(filepath.Separator))
		if d.IsDir() {
			if depth > 2 {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() == "Makefile" || d.Name() == "GNUmakefile" {
			candidates = append(candidates, filepath.Dir(p))
		}
		return nil
	})
	if len(candidates) == 0 {
		return "", fmt.Errorf("no Makefile found in source archive (only PGXS Makefile extensions can be built from source)")
	}
	sort.Slice(candidates, func(i, j int) bool { return len(candidates[i]) < len(candidates[j]) })
	return candidates[0], nil
}

func tailString(s string, maxChars int) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= maxChars {
		return trimmed
	}
	return "…" + trimmed[len(trimmed)-maxChars:]
}
