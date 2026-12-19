package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResumableDownloadPauseResumeAndProgress(t *testing.T) {
	jar := buildMockPostgresTarGZ(t, "17.12.0")
	// Pad a realistic payload? buildFakePostgresJar is a valid zip/jar; make sure it's large enough
	// to pause mid-stream cleanly by streaming in small chunks on the first request.
	var requestCount atomic.Int32
	var receivedRange atomic.Value
	midwayHit := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requestCount.Add(1)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"pg-17-12-0"`)

		rangeHdr := r.Header.Get("Range")
		if rangeHdr != "" {
			receivedRange.Store(rangeHdr)
			offsetStr := strings.TrimSuffix(strings.TrimPrefix(rangeHdr, "bytes="), "-")
			offset, err := strconv.ParseInt(offsetStr, 10, 64)
			if err != nil || offset < 0 || offset >= int64(len(jar)) {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(jar)))
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			remain := jar[offset:]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, len(jar)-1, len(jar)))
			w.Header().Set("Content-Length", strconv.Itoa(len(remain)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(remain)
			return
		}

		// First attempt: send roughly half, flush, signal midway, then pause until client cancels.
		half := len(jar) / 2
		w.Header().Set("Content-Length", strconv.Itoa(len(jar)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(jar[:half])
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if n == 1 {
			select {
			case midwayHit <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			return
		}
		_, _ = w.Write(jar[half:])
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.SetBaseURL(srv.URL)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(string) (string, error) { return "", errors.New("not in path") }

	// 1. Start download and pause mid-stream.
	ctx1, cancel1 := context.WithCancel(context.Background())
	var gotConnecting, gotDownloading bool
	var capturedURL string
	done1 := make(chan error, 1)
	go func() {
		_, err := mgr.Resolve(ctx1, Spec{
			Engine:       "postgres",
			Version:      "17",
			AutoDownload: true,
			OnProgress: func(ev ProgressEvent) {
				if ev.URL != "" {
					capturedURL = ev.URL
				}
				if ev.Phase == PhaseConnecting {
					gotConnecting = true
				}
				if ev.Phase == PhaseDownloading {
					gotDownloading = true
				}
			},
		})
		done1 <- err
	}()

	select {
	case <-midwayHit:
		// Give reader a moment to flush the first chunk to disk before cancelling.
		time.Sleep(40 * time.Millisecond)
		cancel1()
	case <-time.After(5 * time.Second):
		cancel1()
		t.Fatal("timed out waiting for first chunk")
	}

	if err := <-done1; err == nil {
		t.Fatal("expected paused download to return error")
	}
	if !gotConnecting || !gotDownloading || capturedURL == "" {
		t.Fatalf("expected connecting/downloading events with URL, got connecting=%v downloading=%v url=%q", gotConnecting, gotDownloading, capturedURL)
	}

	// Verify partial archive is persisted and inspectable.
	partial, err := mgr.InspectPartial("postgres", "17")
	if err != nil {
		t.Fatalf("InspectPartial: %v", err)
	}
	if partial == nil || partial.DownloadedBytes <= 0 || partial.DownloadedBytes >= int64(len(jar)) {
		t.Fatalf("expected partial bytes between 0 and %d, got %+v", len(jar), partial)
	}
	if partial.TotalBytes != int64(len(jar)) || partial.URL != capturedURL || !partial.Resumable {
		t.Fatalf("unexpected partial metadata: %+v", partial)
	}

	// 2. Resume download and verify Range request + resumed progress + clean install.
	var sawResumed, sawExtracting, sawDone bool
	res, err := mgr.Resolve(context.Background(), Spec{
		Engine:       "postgres",
		Version:      "17",
		AutoDownload: true,
		OnProgress: func(ev ProgressEvent) {
			if ev.Phase == PhaseDownloading && ev.Resumed {
				sawResumed = true
			}
			if ev.Phase == PhaseExtracting {
				sawExtracting = true
			}
			if ev.Phase == PhaseDone {
				sawDone = true
			}
		},
	})
	if err != nil {
		t.Fatalf("resumed Resolve failed: %v", err)
	}
	if res.Source != SourceDownloaded || res.Version != "17.12.0" {
		t.Fatalf("unexpected resolved result: %+v", res)
	}
	wantRange := fmt.Sprintf("bytes=%d-", partial.DownloadedBytes)
	if gotRange, _ := receivedRange.Load().(string); gotRange != wantRange {
		t.Fatalf("Range header = %q, want %q", gotRange, wantRange)
	}
	if !sawResumed || !sawExtracting || !sawDone {
		t.Fatalf("missing expected progress phases: resumed=%v extracting=%v done=%v", sawResumed, sawExtracting, sawDone)
	}

	// Verify partial files are cleaned up after successful installation.
	afterPartial, err := mgr.InspectPartial("postgres", "17")
	if err != nil || afterPartial != nil {
		t.Fatalf("expected partial files cleaned after install, got (%+v, %v)", afterPartial, err)
	}
}

func TestResumableDownloadFallback200AndDiscard(t *testing.T) {
	jar := buildMockPostgresTarGZ(t, "16.16.0")

	// Server ignores Range and always returns 200 OK.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(jar)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(jar)
	}))
	defer srv.Close()

	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.SetBaseURL(srv.URL)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(string) (string, error) { return "", errors.New("not in path") }

	// Seed a fake partial file matching the URL.
	major, fullVersion, downloadURL, err := postgresArtifactURL(srv.URL, "darwin", "arm64", "16")
	if err != nil {
		t.Fatalf("postgresArtifactURL: %v", err)
	}
	parentDir := fmt.Sprintf("%s/postgres/%s", cacheDir, major)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(partialArchivePath(parentDir, "darwin-arm64", ".tar.gz"), jar[:128], 0o644); err != nil {
		t.Fatalf("write partial: %v", err)
	}
	writePartialMeta(partialMetaPath(parentDir, "darwin-arm64"), partialMeta{
		Engine:       "postgres",
		MajorVersion: major,
		FullVersion:  fullVersion,
		Platform:     "darwin-arm64",
		URL:          downloadURL,
		ArchiveExt:   ".tar.gz",
		TotalBytes:   int64(len(jar)),
	})

	// Test DiscardPartial first.
	if err := mgr.DiscardPartial("postgres", "16"); err != nil {
		t.Fatalf("DiscardPartial: %v", err)
	}
	if p, err := mgr.InspectPartial("postgres", "16"); err != nil || p != nil {
		t.Fatalf("expected nil partial after discard, got (%+v, %v)", p, err)
	}

	// Re-seed partial and verify 200 OK fallback installs cleanly without corrupting archive.
	if err := os.WriteFile(partialArchivePath(parentDir, "darwin-arm64", ".tar.gz"), jar[:128], 0o644); err != nil {
		t.Fatalf("write partial: %v", err)
	}
	writePartialMeta(partialMetaPath(parentDir, "darwin-arm64"), partialMeta{
		Engine:       "postgres",
		MajorVersion: major,
		FullVersion:  fullVersion,
		Platform:     "darwin-arm64",
		URL:          downloadURL,
		ArchiveExt:   ".tar.gz",
		TotalBytes:   int64(len(jar)),
	})

	res, err := mgr.Resolve(context.Background(), Spec{
		Engine:       "postgres",
		Version:      "16",
		AutoDownload: true,
	})
	if err != nil {
		t.Fatalf("Resolve with 200 fallback failed: %v", err)
	}
	if res.Version != "16.16.0" || res.Source != SourceDownloaded {
		t.Fatalf("unexpected resolved result: %+v", res)
	}
}

func TestCustomDownloadURLDirectArchive(t *testing.T) {
	jar := buildMockZonkyJAR(t, "17.12.0")
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Length", strconv.Itoa(len(jar)))
		_, _ = w.Write(jar)
	}))
	defer srv.Close()

	mgr := NewManager(t.TempDir())
	mgr.goos = "darwin"
	mgr.goarch = "arm64"
	mgr.lookPath = func(string) (string, error) { return "", errors.New("not in path") }

	customURL := srv.URL + "/my-mirror/pg17-custom.jar"
	res, err := mgr.Resolve(context.Background(), Spec{
		Engine:       "postgres",
		Version:      "17",
		DownloadURL:  customURL,
		AutoDownload: true,
	})
	if err != nil {
		t.Fatalf("Resolve with custom direct URL failed: %v", err)
	}
	if gotPath != "/my-mirror/pg17-custom.jar" {
		t.Fatalf("requested path = %q, want /my-mirror/pg17-custom.jar", gotPath)
	}
	if res.Source != SourceDownloaded || res.Version != "17.12.0" {
		t.Fatalf("unexpected resolved result: %+v", res)
	}
}
