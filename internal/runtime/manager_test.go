package runtime

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func createMockBinDir(t *testing.T, dir, version string, executable bool) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	mode := fs.FileMode(0o644)
	if executable {
		mode = 0o755
	}
	pgScript := "#!/bin/sh\necho \"postgres (PostgreSQL) " + version + "\"\n"
	initdbScript := "#!/bin/sh\necho \"initdb (PostgreSQL) " + version + "\"\n"
	if err := os.WriteFile(filepath.Join(dir, "postgres"), []byte(pgScript), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "initdb"), []byte(initdbScript), mode); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestDefaultCacheDirAndSupportedVersions(t *testing.T) {
	t.Run("env override", func(t *testing.T) {
		custom := filepath.Join(t.TempDir(), "custom-runtimes")
		t.Setenv("MIDBOX_RUNTIME_DIR", custom)
		if got := DefaultCacheDir(); got != custom {
			t.Fatalf("DefaultCacheDir() = %q, want %q", got, custom)
		}
	})

	t.Run("default home path", func(t *testing.T) {
		t.Setenv("MIDBOX_RUNTIME_DIR", "")
		got := DefaultCacheDir()
		if !strings.HasSuffix(got, filepath.Join(".midbox", "runtimes")) {
			t.Fatalf("unexpected DefaultCacheDir() = %q", got)
		}
	})

	t.Run("supported versions", func(t *testing.T) {
		got := SupportedVersions("postgres")
		want := []string{"18", "17", "16"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("SupportedVersions(postgres) = %v, want %v", got, want)
		}
		// Ensure callers cannot mutate internal slice.
		got[0] = "99"
		if !reflect.DeepEqual(SupportedVersions("POSTGRES"), want) {
			t.Fatalf("SupportedVersions mutated unexpectedly")
		}
		if gotMySQL := SupportedVersions("mysql"); !reflect.DeepEqual(gotMySQL, []string{"8.4", "8.0", "5.7"}) {
			t.Fatalf("SupportedVersions(mysql) = %v, want [8.4 8.0 5.7]", gotMySQL)
		}
		if unknown := SupportedVersions("oracle"); unknown != nil {
			t.Fatalf("SupportedVersions(oracle) = %v, want nil", unknown)
		}
	})
}

func TestPostgresCatalogURLsAndVersionParsing(t *testing.T) {
	cases := []struct {
		goos, goarch, req string
		wantMajor         string
		wantFull          string
		wantTarget        string
	}{
		{"darwin", "arm64", "18", "18", "18.7.0", "aarch64-apple-darwin"},
		{"darwin", "amd64", "17", "17", "17.12.0", "x86_64-apple-darwin"},
		{"linux", "amd64", "16", "16", "16.16.0", "x86_64-unknown-linux-gnu"},
		{"linux", "arm64", "", "18", "18.7.0", "aarch64-unknown-linux-gnu"},
		{"windows", "amd64", "18.6.0", "18", "18.6.0", "x86_64-pc-windows-msvc"},
		{"windows", "arm64", "17", "17", "17.12.0", "aarch64-pc-windows-msvc"},
	}

	for _, tc := range cases {
		major, full, url, err := postgresArtifactURL("https://example.test/releases", tc.goos, tc.goarch, tc.req)
		if err != nil {
			t.Fatalf("postgresArtifactURL(%s/%s, %q) err = %v", tc.goos, tc.goarch, tc.req, err)
		}
		if major != tc.wantMajor || full != tc.wantFull {
			t.Fatalf("got (%s, %s), want (%s, %s)", major, full, tc.wantMajor, tc.wantFull)
		}
		wantURL := "https://example.test/releases/" + tc.wantFull + "/postgresql-" + tc.wantFull + "-" + tc.wantTarget + ".tar.gz"
		if url != wantURL {
			t.Fatalf("url = %q, want %q", url, wantURL)
		}
	}

	// Custom direct archive URL, template URL, and mirror prefix URL.
	if _, _, u, err := resolvePostgresDownloadURL("", "https://cdn.example.com/custom-pg17.tar.gz?token=abc", "darwin", "arm64", "17"); err != nil || u != "https://cdn.example.com/custom-pg17.tar.gz?token=abc" {
		t.Fatalf("direct custom URL = (%q, %v)", u, err)
	}
	if _, _, u, err := resolvePostgresDownloadURL("", "https://cdn.example.com/pg/{major}/postgresql-{version}-{target}.tar.xz", "darwin", "arm64", "17"); err != nil || u != "https://cdn.example.com/pg/17/postgresql-17.12.0-aarch64-apple-darwin.tar.xz" {
		t.Fatalf("template custom URL = (%q, %v)", u, err)
	}
	if _, _, u, err := resolvePostgresDownloadURL("", "https://mirror.example.com/gh/releases/download/", "darwin", "arm64", "16"); err != nil || u != "https://mirror.example.com/gh/releases/download/16.16.0/postgresql-16.16.0-aarch64-apple-darwin.tar.gz" {
		t.Fatalf("mirror prefix URL = (%q, %v)", u, err)
	}

	if _, _, _, err := postgresArtifactURL("", "freebsd", "amd64", "18"); !errors.Is(err, ErrUnsupportedPlatform) {
		t.Fatalf("expected ErrUnsupportedPlatform, got %v", err)
	}
	if _, _, _, err := postgresArtifactURL("", "linux", "amd64", "14"); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
	}

	verCases := []struct {
		out       string
		wantFull  string
		wantMajor string
		wantOK    bool
	}{
		{"postgres (PostgreSQL) 18.7\n", "18.7", "18", true},
		{"postgres (PostgreSQL) 17.4 (Homebrew)\n", "17.4", "17", true},
		{"postgres (PostgreSQL) 16.16 (Ubuntu 16.16-1.pgdg22.04+1)", "16.16", "16", true},
		{"postgres (PostgreSQL) 18beta1", "18beta1", "18", true},
		{"not a version", "", "", false},
	}
	for _, vc := range verCases {
		full, major, ok := parsePostgresVersionOutput(vc.out)
		if ok != vc.wantOK || full != vc.wantFull || major != vc.wantMajor {
			t.Fatalf("parsePostgresVersionOutput(%q) = (%q, %q, %v), want (%q, %q, %v)",
				vc.out, full, major, ok, vc.wantFull, vc.wantMajor, vc.wantOK)
		}
	}
}

func TestInstallDownloadCacheStatusListRemove(t *testing.T) {
	jar18 := buildMockPostgresTarGZ(t, "18.7.0")
	jar16 := buildMockPostgresTarGZ(t, "16.16.0")

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/18.7.0/postgresql-18.7.0-aarch64-apple-darwin.tar.gz":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(jar18)
		case "/16.16.0/postgresql-16.16.0-aarch64-apple-darwin.tar.gz":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(jar16)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.SetBaseURL(srv.URL)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(string) (string, error) { return "", errors.New("not in path") }

	if mgr.CacheDir() != cacheDir {
		t.Fatalf("CacheDir() = %q, want %q", mgr.CacheDir(), cacheDir)
	}

	// Initially not installed.
	st, err := mgr.Status("postgres", "18")
	if err != nil || st != nil {
		t.Fatalf("Status before install = (%v, %v), want (nil, nil)", st, err)
	}

	// Install PG 18 with progress tracking.
	var lastDownloaded, lastTotal int64
	var progressCalls int
	res18, err := mgr.Install(context.Background(), "postgres", "18", func(downloaded, total int64) {
		progressCalls++
		lastDownloaded = downloaded
		lastTotal = total
	})
	if err != nil {
		t.Fatalf("Install(18): %v", err)
	}
	if res18.Engine != "postgres" || res18.Version != "18.7.0" || res18.Source != SourceDownloaded {
		t.Fatalf("unexpected resolved 18: %+v", res18)
	}
	wantBinDir := filepath.Join(cacheDir, "postgres", "18", "darwin-arm64", "bin")
	if res18.BinDir != wantBinDir {
		t.Fatalf("BinDir = %q, want %q", res18.BinDir, wantBinDir)
	}
	if progressCalls == 0 || lastDownloaded != int64(len(jar18)) || lastTotal != int64(len(jar18)) {
		t.Fatalf("progress mismatch: calls=%d downloaded=%d total=%d want=%d", progressCalls, lastDownloaded, lastTotal, len(jar18))
	}

	// Verify symlink preserved inside cache.
	linkTarget, err := os.Readlink(filepath.Join(cacheDir, "postgres", "18", "darwin-arm64", "lib", "libpq.dylib"))
	if err != nil || linkTarget != "libpq.5.dylib" {
		t.Fatalf("expected symlink libpq.dylib -> libpq.5.dylib, got (%q, %v)", linkTarget, err)
	}

	// Subsequent Resolve should hit cache with zero additional HTTP calls.
	hitsBefore := hits.Load()
	cachedRes, err := mgr.Resolve(context.Background(), Spec{
		Engine:       "postgres",
		Version:      "18",
		AutoDownload: true,
	})
	if err != nil {
		t.Fatalf("Resolve cached: %v", err)
	}
	if cachedRes.Source != SourceCache || cachedRes.Version != "18.7.0" {
		t.Fatalf("expected cache hit, got %+v", cachedRes)
	}
	if hits.Load() != hitsBefore {
		t.Fatalf("expected zero HTTP hits on cache hit, got %d", hits.Load()-hitsBefore)
	}

	// Install PG 16 and verify ListInstalled ordering (newest first: 18, 16).
	if _, err := mgr.Install(context.Background(), "postgres", "16", nil); err != nil {
		t.Fatalf("Install(16): %v", err)
	}
	installed, err := mgr.ListInstalled("postgres")
	if err != nil {
		t.Fatalf("ListInstalled: %v", err)
	}
	if len(installed) != 2 || installed[0].Version != "18.7.0" || installed[1].Version != "16.16.0" {
		t.Fatalf("unexpected ListInstalled: %+v", installed)
	}

	// Remove PG 18.
	if err := mgr.Remove("postgres", "18"); err != nil {
		t.Fatalf("Remove(18): %v", err)
	}
	stAfter, err := mgr.Status("postgres", "18")
	if err != nil || stAfter != nil {
		t.Fatalf("Status after Remove = (%v, %v), want (nil, nil)", stAfter, err)
	}
	if err := mgr.Remove("postgres", "18"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist on second Remove, got %v", err)
	}
}

func TestResolvePriorityAndSystemDetection(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	explicitDir := createMockBinDir(t, filepath.Join(t.TempDir(), "explicit-bin"), "17.9", true)
	systemDir := createMockBinDir(t, filepath.Join(t.TempDir(), "system-bin"), "17.4", true)

	mgr := NewManager(cacheDir)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(file string) (string, error) {
		if file == "postgres" {
			return filepath.Join(systemDir, "postgres"), nil
		}
		return "", errors.New("not found")
	}
	mgr.probeVersion = func(ctx context.Context, binPath string) (string, error) {
		if strings.HasPrefix(binPath, explicitDir) {
			return "postgres (PostgreSQL) 17.9\n", nil
		}
		return "postgres (PostgreSQL) 17.4 (Homebrew)\n", nil
	}

	// 1. Explicit BinaryDir wins.
	res, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "18", BinaryDir: explicitDir})
	if err != nil {
		t.Fatalf("Resolve explicit: %v", err)
	}
	if res.Source != SourceExplicit || res.BinDir != explicitDir || res.Version != "17.9" {
		t.Fatalf("unexpected explicit result: %+v", res)
	}

	// Invalid explicit dir returns error (no fallback).
	badDir := createMockBinDir(t, filepath.Join(t.TempDir(), "bad-bin"), "17.0", false)
	if _, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "17", BinaryDir: badDir}); !errors.Is(err, ErrInvalidBinaryDir) {
		t.Fatalf("expected ErrInvalidBinaryDir for non-executable binary dir, got %v", err)
	}

	// 2. System PATH matches requested major 17.
	sysRes, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "17", AutoDownload: false})
	if err != nil {
		t.Fatalf("Resolve system 17: %v", err)
	}
	if sysRes.Source != SourceSystem || sysRes.Version != "17.4" || sysRes.BinDir != systemDir {
		t.Fatalf("unexpected system result: %+v", sysRes)
	}

	// System PATH matches any version when spec.Version is empty.
	anyRes, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "", AutoDownload: false})
	if err != nil {
		t.Fatalf("Resolve system any: %v", err)
	}
	if anyRes.Source != SourceSystem || anyRes.Version != "17.4" {
		t.Fatalf("unexpected system any result: %+v", anyRes)
	}

	// System PATH does NOT match requested major 18 -> ErrNotFound when AutoDownload=false.
	if _, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "18", AutoDownload: false}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for PG 18 with only system PG 17, got %v", err)
	}

	// Cache beats system PATH once PG 17 is cached.
	cachedSrc := createMockBinDir(t, filepath.Join(t.TempDir(), "import-17"), "17.12.0", true)
	if _, err := mgr.ImportArchive(ctx, "postgres", "17", cachedSrc); err != nil {
		t.Fatalf("ImportArchive dir: %v", err)
	}
	cacheRes, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "17"})
	if err != nil {
		t.Fatalf("Resolve cache over system: %v", err)
	}
	if cacheRes.Source != SourceCache {
		t.Fatalf("expected cache priority over system, got %+v", cacheRes)
	}

	// Spec.CacheDir override works independently of Manager.CacheDir.
	altCache := t.TempDir()
	tgz18 := buildMockPostgresTarGZ(t, "18.7.0")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(tgz18)
	}))
	defer srv.Close()
	mgr.SetBaseURL(srv.URL)
	altRes, err := mgr.Resolve(ctx, Spec{Engine: "postgres", Version: "18", AutoDownload: true, CacheDir: altCache})
	if err != nil {
		t.Fatalf("Resolve altCache: %v", err)
	}
	if !strings.HasPrefix(altRes.BinDir, altCache) || altRes.Source != SourceDownloaded {
		t.Fatalf("expected download into altCache, got %+v", altRes)
	}
}

func TestImportArchiveFormats(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"

	// 1. .tar.gz with top-level wrapper dir.
	tgzBytes := compressGZ(t, buildTarBytes(t, []tarTestEntry{
		{Name: "pg-17/bin/postgres", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
		{Name: "pg-17/bin/initdb", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
	}))
	tgzPath := filepath.Join(t.TempDir(), "pg17.tar.gz")
	if err := os.WriteFile(tgzPath, tgzBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	resTgz, err := mgr.ImportArchive(ctx, "postgres", "17", tgzPath)
	if err != nil {
		t.Fatalf("ImportArchive tar.gz: %v", err)
	}
	if resTgz.Source != SourceCache || resTgz.Version != "17" {
		t.Fatalf("unexpected tar.gz import: %+v", resTgz)
	}

	// 2. .txz direct archive.
	txzBytes := compressXZ(t, buildTarBytes(t, []tarTestEntry{
		{Name: "bin/postgres", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
		{Name: "bin/initdb", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
	}))
	txzPath := filepath.Join(t.TempDir(), "pg16.txz")
	if err := os.WriteFile(txzPath, txzBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	resTxz, err := mgr.ImportArchive(ctx, "postgres", "16.16.0", txzPath)
	if err != nil {
		t.Fatalf("ImportArchive txz: %v", err)
	}
	if resTxz.Version != "16.16.0" {
		t.Fatalf("unexpected txz import: %+v", resTxz)
	}

	// 3. Plain .zip (without embedded .txz) with executable permissions.
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	for _, name := range []string{"bin/postgres", "bin/initdb"} {
		hdr := &zip.FileHeader{Name: name}
		hdr.SetMode(0o755)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte("#!/bin/sh\n"))
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	zipPath := filepath.Join(t.TempDir(), "pg18.zip")
	if err := os.WriteFile(zipPath, zipBuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	resZip, err := mgr.ImportArchive(ctx, "postgres", "18", zipPath)
	if err != nil {
		t.Fatalf("ImportArchive zip: %v", err)
	}
	if resZip.BinDir != filepath.Join(cacheDir, "postgres", "18", "darwin-arm64", "bin") {
		t.Fatalf("unexpected zip BinDir: %q", resZip.BinDir)
	}

	// 4. Replace existing PG 18 with a .jar archive atomically.
	jarPath := filepath.Join(t.TempDir(), "pg18.jar")
	if err := os.WriteFile(jarPath, buildMockZonkyJAR(t, "18.7.0"), 0o644); err != nil {
		t.Fatal(err)
	}
	resJar, err := mgr.ImportArchive(ctx, "postgres", "18.7.0", jarPath)
	if err != nil {
		t.Fatalf("ImportArchive jar replace: %v", err)
	}
	if resJar.Version != "18.7.0" {
		t.Fatalf("expected replaced version 18.7.0, got %+v", resJar)
	}
}

func TestConcurrentInstallSingleDownload(t *testing.T) {
	tgz18 := buildMockPostgresTarGZ(t, "18.7.0")
	var downloads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		time.Sleep(40 * time.Millisecond)
		_, _ = w.Write(tgz18)
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.SetBaseURL(srv.URL)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(string) (string, error) { return "", errors.New("not in path") }

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	sources := make(chan string, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := mgr.Resolve(context.Background(), Spec{
				Engine:       "postgres",
				Version:      "18",
				AutoDownload: true,
			})
			if err != nil {
				errs <- err
				return
			}
			sources <- res.Source
		}()
	}
	wg.Wait()
	close(errs)
	close(sources)

	for err := range errs {
		t.Fatalf("concurrent Resolve error: %v", err)
	}
	if downloads.Load() != 1 {
		t.Fatalf("expected exactly 1 HTTP download under concurrency, got %d", downloads.Load())
	}

	var downloadedCount, cacheCount int
	for s := range sources {
		switch s {
		case SourceDownloaded:
			downloadedCount++
		case SourceCache:
			cacheCount++
		default:
			t.Fatalf("unexpected source %q", s)
		}
	}
	if downloadedCount != 1 || cacheCount != workers-1 {
		t.Fatalf("expected 1 downloaded and %d cached, got downloaded=%d cached=%d", workers-1, downloadedCount, cacheCount)
	}

	// Ensure no leftover staging or temp download artifacts remain.
	majorDir := filepath.Join(cacheDir, "postgres", "18")
	entries, err := os.ReadDir(majorDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			t.Fatalf("leftover temp entry found: %s", e.Name())
		}
	}
}
