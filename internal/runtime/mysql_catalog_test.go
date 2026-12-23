package runtime

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
)

func TestResolveMySQLDownloadURLAllPlatforms(t *testing.T) {
	cases := []struct {
		goos       string
		goarch     string
		reqVer     string
		wantSeries string
		wantVer    string
		wantFile   string
	}{
		{
			goos: "darwin", goarch: "arm64", reqVer: "8.4",
			wantSeries: "8.4", wantVer: "8.4.8",
			wantFile: "mysql-8.4.8-macos15-arm64.tar.gz",
		},
		{
			goos: "darwin", goarch: "amd64", reqVer: "8",
			wantSeries: "8.4", wantVer: "8.4.8",
			wantFile: "mysql-8.4.8-macos15-x86_64.tar.gz",
		},
		{
			goos: "linux", goarch: "amd64", reqVer: "8.4",
			wantSeries: "8.4", wantVer: "8.4.8",
			wantFile: "mysql-8.4.8-linux-glibc2.28-x86_64-minimal.tar.xz",
		},
		{
			goos: "linux", goarch: "arm64", reqVer: "8.4",
			wantSeries: "8.4", wantVer: "8.4.8",
			wantFile: "mysql-8.4.8-linux-glibc2.28-aarch64.tar.xz",
		},
		{
			goos: "windows", goarch: "amd64", reqVer: "8.4",
			wantSeries: "8.4", wantVer: "8.4.8",
			wantFile: "mysql-8.4.8-winx64.zip",
		},
		{
			goos: "darwin", goarch: "arm64", reqVer: "8.0",
			wantSeries: "8.0", wantVer: "8.0.44",
			wantFile: "mysql-8.0.44-macos15-arm64.tar.gz",
		},
		{
			goos: "linux", goarch: "amd64", reqVer: "8.0",
			wantSeries: "8.0", wantVer: "8.0.44",
			wantFile: "mysql-8.0.44-linux-glibc2.17-x86_64-minimal.tar.xz",
		},
		{
			goos: "windows", goarch: "amd64", reqVer: "8.0.40",
			wantSeries: "8.0", wantVer: "8.0.40",
			wantFile: "mysql-8.0.40-winx64.zip",
		},
		{
			goos: "darwin", goarch: "arm64", reqVer: "5.7",
			wantSeries: "5.7", wantVer: "5.7.31",
			wantFile: "mysql-5.7.31-macos10.14-x86_64.tar.gz",
		},
		{
			goos: "darwin", goarch: "amd64", reqVer: "5",
			wantSeries: "5.7", wantVer: "5.7.31",
			wantFile: "mysql-5.7.31-macos10.14-x86_64.tar.gz",
		},
		{
			goos: "linux", goarch: "amd64", reqVer: "5.7",
			wantSeries: "5.7", wantVer: "5.7.44",
			wantFile: "mysql-5.7.44-linux-glibc2.12-x86_64.tar.gz",
		},
		{
			goos: "windows", goarch: "amd64", reqVer: "5.7",
			wantSeries: "5.7", wantVer: "5.7.44",
			wantFile: "mysql-5.7.44-winx64.zip",
		},
	}

	for _, tc := range cases {
		series, full, u, err := resolveMySQLDownloadURL("", "", tc.goos, tc.goarch, tc.reqVer)
		if err != nil {
			t.Fatalf("%s/%s (%s) unexpected error: %v", tc.goos, tc.goarch, tc.reqVer, err)
		}
		wantURL := DefaultMySQLBaseURL + "/mysql-" + tc.wantSeries + "/" + tc.wantFile
		if series != tc.wantSeries || full != tc.wantVer || u != wantURL {
			t.Fatalf("%s/%s (%s): got series=%q full=%q url=%q, want series=%q full=%q url=%q",
				tc.goos, tc.goarch, tc.reqVer, series, full, u, tc.wantSeries, tc.wantVer, wantURL)
		}
	}

	// MySQL 5.7 has no official Oracle linux/arm64 build unless overrideURL is a direct archive.
	_, _, _, err := resolveMySQLDownloadURL("", "", "linux", "arm64", "5.7")
	if !errors.Is(err, ErrUnsupportedPlatform) {
		t.Fatalf("expected ErrUnsupportedPlatform for mysql 5.7 linux/arm64, got %v", err)
	}
	series, _, directURL, err := resolveMySQLDownloadURL("", "https://mirror.internal/mysql-5.7.44-linux-arm64.tar.gz", "linux", "arm64", "5.7")
	if err != nil || series != "5.7" || directURL != "https://mirror.internal/mysql-5.7.44-linux-arm64.tar.gz" {
		t.Fatalf("expected direct archive override to succeed on linux/arm64 5.7, got series=%q url=%q err=%v", series, directURL, err)
	}

	// Custom mirror prefix expansion.
	_, _, mirrorURL, err := resolveMySQLDownloadURL("", "https://mirror.internal/mysql", "linux", "amd64", "8.4")
	if err != nil || mirrorURL != "https://mirror.internal/mysql/mysql-8.4.8-linux-glibc2.28-x86_64-minimal.tar.xz" {
		t.Fatalf("unexpected mirror URL: %q err=%v", mirrorURL, err)
	}

	// Unsupported version rejection.
	if _, _, _, err := resolveMySQLDownloadURL("", "", "linux", "amd64", "5.6"); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion for 5.6, got %v", err)
	}
	if _, _, _, err := resolveMySQLDownloadURL("", "", "linux", "amd64", "../8.4"); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion for traversal input, got %v", err)
	}
}

func TestParseMySQLVersionOutput(t *testing.T) {
	cases := []struct {
		out        string
		wantFull   string
		wantSeries string
		wantOK     bool
	}{
		{
			out:        "mysqld  Ver 8.4.8 for macos15 on arm64 (MySQL Community Server - GPL)\n",
			wantFull:   "8.4.8",
			wantSeries: "8.4",
			wantOK:     true,
		},
		{
			out:        "/usr/local/mysql/bin/mysqld  Ver 8.0.44 for Linux on x86_64 (MySQL Community Server - GPL)",
			wantFull:   "8.0.44",
			wantSeries: "8.0",
			wantOK:     true,
		},
		{
			out:        "mysqld  Ver 5.7.31 for macos10.14 on x86_64 (MySQL Community Server (GPL))",
			wantFull:   "5.7.31",
			wantSeries: "5.7",
			wantOK:     true,
		},
		{
			out:    "mysqld  Ver 10.11.6-MariaDB for debian-linux-gnu on x86_64",
			wantOK: false,
		},
		{
			out:    "mysqld  Ver 5.6.51 for Linux on x86_64",
			wantOK: false,
		},
	}

	for _, tc := range cases {
		full, series, ok := parseMySQLVersionOutput(tc.out)
		if ok != tc.wantOK || full != tc.wantFull || series != tc.wantSeries {
			t.Fatalf("parseMySQLVersionOutput(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.out, full, series, ok, tc.wantFull, tc.wantSeries, tc.wantOK)
		}
	}
}

func TestMySQLImportListResolveAndRemove(t *testing.T) {
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)

	makeArchive := func(name, rootDir, ver string) string {
		archivePath := filepath.Join(t.TempDir(), name)
		f, err := os.Create(archivePath)
		if err != nil {
			t.Fatalf("create archive: %v", err)
		}
		gw := gzip.NewWriter(f)
		tw := tar.NewWriter(gw)
		binEntry := rootDir + "/bin/" + binaryName("mysqld", goruntime.GOOS)
		payload := []byte("#!/bin/sh\necho 'mysqld  Ver " + ver + " for Linux on x86_64 (MySQL Community Server - GPL)'\n")
		if err := tw.WriteHeader(&tar.Header{
			Name: binEntry,
			Mode: 0o755,
			Size: int64(len(payload)),
		}); err != nil {
			t.Fatalf("write tar header: %v", err)
		}
		if _, err := tw.Write(payload); err != nil {
			t.Fatalf("write tar body: %v", err)
		}
		_ = tw.Close()
		_ = gw.Close()
		_ = f.Close()
		return archivePath
	}

	ctx := context.Background()
	res84, err := mgr.ImportArchive(ctx, EngineMySQL, "8.4.8", makeArchive("mysql-8.4.tar.gz", "mysql-8.4.8-macos15-arm64", "8.4.8"))
	if err != nil {
		t.Fatalf("ImportArchive mysql 8.4: %v", err)
	}
	res80, err := mgr.ImportArchive(ctx, EngineMySQL, "8.0.44", makeArchive("mysql-8.0.tar.gz", "mysql-8.0.44-macos15-arm64", "8.0.44"))
	if err != nil {
		t.Fatalf("ImportArchive mysql 8.0: %v", err)
	}
	res57, err := mgr.ImportArchive(ctx, EngineMySQL, "5.7.31", makeArchive("mysql-5.7.tar.gz", "mysql-5.7.31-macos10.14-x86_64", "5.7.31"))
	if err != nil {
		t.Fatalf("ImportArchive mysql 5.7: %v", err)
	}

	if !strings.Contains(filepath.ToSlash(res84.BinDir), "/mysql/8.4/") {
		t.Fatalf("expected 8.4 slot dir, got %s", res84.BinDir)
	}
	if !strings.Contains(filepath.ToSlash(res80.BinDir), "/mysql/8.0/") {
		t.Fatalf("expected 8.0 slot dir, got %s", res80.BinDir)
	}
	if !strings.Contains(filepath.ToSlash(res57.BinDir), "/mysql/5.7/") {
		t.Fatalf("expected 5.7 slot dir, got %s", res57.BinDir)
	}

	listed, err := mgr.ListInstalled(EngineMySQL)
	if err != nil || len(listed) != 3 {
		t.Fatalf("ListInstalled mysql unexpected: %+v err=%v", listed, err)
	}
	// Verify descending version order: 8.4.8 > 8.0.44 > 5.7.31.
	if listed[0].Version != "8.4.8" || listed[1].Version != "8.0.44" || listed[2].Version != "5.7.31" {
		t.Fatalf("expected descending order [8.4.8, 8.0.44, 5.7.31], got [%s, %s, %s]",
			listed[0].Version, listed[1].Version, listed[2].Version)
	}

	// Resolve shorthand "8" -> 8.4, "5" -> 5.7, explicit "8.0" -> 8.0.
	r8, err := mgr.Resolve(ctx, Spec{Engine: EngineMySQL, Version: "8"})
	if err != nil || r8.Version != "8.4.8" {
		t.Fatalf("Resolve mysql 8: got %+v err=%v", r8, err)
	}
	r80, err := mgr.Resolve(ctx, Spec{Engine: EngineMySQL, Version: "8.0"})
	if err != nil || r80.Version != "8.0.44" {
		t.Fatalf("Resolve mysql 8.0: got %+v err=%v", r80, err)
	}
	r5, err := mgr.Resolve(ctx, Spec{Engine: EngineMySQL, Version: "5"})
	if err != nil || r5.Version != "5.7.31" {
		t.Fatalf("Resolve mysql 5: got %+v err=%v", r5, err)
	}

	if err := mgr.Remove(EngineMySQL, "8.0"); err != nil {
		t.Fatalf("Remove mysql 8.0: %v", err)
	}
	listedAfter, err := mgr.ListInstalled(EngineMySQL)
	if err != nil || len(listedAfter) != 2 {
		t.Fatalf("expected 2 remaining mysql versions, got %+v err=%v", listedAfter, err)
	}
}
