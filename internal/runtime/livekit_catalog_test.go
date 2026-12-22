package runtime

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
)

func TestResolveLiveKitDownloadURLAllPlatforms(t *testing.T) {
	cases := []struct {
		goos      string
		goarch    string
		reqVer    string
		wantMajor string
		wantVer   string
		wantSub   string
	}{
		{
			goos: "darwin", goarch: "arm64", reqVer: "1",
			wantMajor: "1", wantVer: "1.14.1",
			wantSub: "https://ghcr.io/v2/homebrew/core/livekit/blobs/sha256:52b4edad",
		},
		{
			goos: "darwin", goarch: "amd64", reqVer: "1",
			wantMajor: "1", wantVer: "1.12.0",
			wantSub: "https://ghcr.io/v2/homebrew/core/livekit/blobs/sha256:9001d3c4",
		},
		{
			goos: "linux", goarch: "amd64", reqVer: "1",
			wantMajor: "1", wantVer: "1.14.1",
			wantSub: "https://github.com/livekit/livekit/releases/download/v1.14.1/livekit_1.14.1_linux_amd64.tar.gz",
		},
		{
			goos: "linux", goarch: "arm64", reqVer: "1.13.11",
			wantMajor: "1", wantVer: "1.13.11",
			wantSub: "https://github.com/livekit/livekit/releases/download/v1.13.11/livekit_1.13.11_linux_arm64.tar.gz",
		},
		{
			goos: "windows", goarch: "amd64", reqVer: "1",
			wantMajor: "1", wantVer: "1.14.1",
			wantSub: "https://github.com/livekit/livekit/releases/download/v1.14.1/livekit_1.14.1_windows_amd64.zip",
		},
		{
			goos: "windows", goarch: "arm64", reqVer: "1",
			wantMajor: "1", wantVer: "1.14.1",
			wantSub: "https://github.com/livekit/livekit/releases/download/v1.14.1/livekit_1.14.1_windows_arm64.zip",
		},
	}

	for _, tc := range cases {
		major, full, url, err := resolveLiveKitDownloadURL("", "", tc.goos, tc.goarch, tc.reqVer)
		if err != nil {
			t.Fatalf("%s/%s (%s) unexpected error: %v", tc.goos, tc.goarch, tc.reqVer, err)
		}
		if major != tc.wantMajor || full != tc.wantVer || !strings.Contains(url, tc.wantSub) {
			t.Fatalf("%s/%s: got major=%q full=%q url=%q", tc.goos, tc.goarch, major, full, url)
		}
	}

	// Custom override URL template expansion.
	_, _, overrideURL, err := resolveLiveKitDownloadURL("", "https://mirror.internal/lk/{version}/livekit-{os}-{arch}{ext}", "linux", "amd64", "1")
	if err != nil {
		t.Fatalf("override URL error: %v", err)
	}
	if overrideURL != "https://mirror.internal/lk/1.14.1/livekit-linux-amd64.tar.gz" {
		t.Fatalf("unexpected override URL: %q", overrideURL)
	}
}

func TestPGVectorPrebuiltURLsIncludeWindowsPG17And18(t *testing.T) {
	spec, ok := findCuratedPGExtension("vector")
	if !ok {
		t.Fatalf("expected curated pgvector extension")
	}
	for _, major := range []string{"16", "17", "18"} {
		u := spec.PrebuiltURL(major, "windows", "amd64")
		want := "vector.v1.0.0-pg" + major + ".zip"
		if !strings.Contains(u, want) {
			t.Fatalf("expected windows/amd64 PG %s prebuilt URL containing %q, got %q", major, want, u)
		}
	}
}

func TestParseLiveKitVersionOutput(t *testing.T) {
	full, major, ok := parseLiveKitVersionOutput("livekit-server version 1.14.1\n")
	if !ok || full != "1.14.1" || major != "1" {
		t.Fatalf("unexpected parse result: full=%q major=%q ok=%v", full, major, ok)
	}
	if _, _, ok := parseLiveKitVersionOutput("no version here"); ok {
		t.Fatalf("expected parse failure for invalid output")
	}
}

func TestLiveKitImportListAndRemove(t *testing.T) {
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)

	// Build a tarball matching Homebrew bottle 2-level layout: livekit/1.14.1/bin/livekit-server
	archivePath := filepath.Join(t.TempDir(), "livekit-bottle.tar.gz")
	f, err := os.Create(archivePath)
	if err != nil {
		t.Fatalf("create archive: %v", err)
	}
	gw := gzip.NewWriter(f)
	tw := tar.NewWriter(gw)
	binEntry := "livekit/1.14.1/bin/" + binaryName("livekit-server", goruntime.GOOS)
	payload := []byte("#!/bin/sh\necho 'livekit-server version 1.14.1'\n")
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

	ctx := context.Background()
	res, err := mgr.ImportArchive(ctx, EngineLiveKit, "1.14.1", archivePath)
	if err != nil {
		t.Fatalf("ImportArchive livekit: %v", err)
	}
	if res.Engine != EngineLiveKit || res.Version != "1.14.1" {
		t.Fatalf("unexpected resolved livekit: %+v", res)
	}

	listed, err := mgr.ListInstalled(EngineLiveKit)
	if err != nil || len(listed) != 1 || listed[0].Engine != EngineLiveKit {
		t.Fatalf("ListInstalled livekit unexpected: %+v err=%v", listed, err)
	}

	resolved, err := mgr.Resolve(ctx, Spec{Engine: EngineLiveKit, Version: "1", AutoDownload: false})
	if err != nil || resolved.Source != SourceCache {
		t.Fatalf("Resolve cached livekit unexpected: %+v err=%v", resolved, err)
	}

	if err := mgr.Remove(EngineLiveKit, "1"); err != nil {
		t.Fatalf("Remove livekit: %v", err)
	}
	listedAfter, err := mgr.ListInstalled(EngineLiveKit)
	if err != nil || len(listedAfter) != 0 {
		t.Fatalf("expected empty list after remove, got %+v err=%v", listedAfter, err)
	}
}
