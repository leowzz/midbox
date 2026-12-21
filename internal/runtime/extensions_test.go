package runtime

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeMockExtensionControl(t *testing.T, shareExtDir, name, version string) {
	t.Helper()
	if err := os.MkdirAll(shareExtDir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "comment = 'mock extension'\ndefault_version = '" + version + "'\nmodule_pathname = '$libdir/" + name + "'\n"
	if err := os.WriteFile(filepath.Join(shareExtDir, name+".control"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(shareExtDir, name+"--"+version+".sql"), []byte("-- sql\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func buildMockExtTarGZ(t *testing.T, archivePath string, files map[string]string) {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for name, body := range files {
		hdr := &tar.Header{
			Name: name,
			Mode: 0o644,
			Size: int64(len(body)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(archivePath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestExtensionOverlayImportListAndRemove(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)

	// Install a mock cached PG 17 runtime so we verify PG < 18 sync and cleanup.
	cachedRoot := mgr.installDir(cacheDir, EnginePostgres, "17")
	cachedBin := createMockBinDir(t, filepath.Join(cachedRoot, "bin"), "17.12", true)
	writeMockExtensionControl(t, filepath.Join(cachedRoot, "share", "extension"), "plpgsql", "1.0")

	// Import pgvector archive (using alias "pgvector" -> canonical "vector").
	archive := filepath.Join(t.TempDir(), "pgvector.tar.gz")
	buildMockExtTarGZ(t, archive, map[string]string{
		"share/extension/vector.control":    "default_version = '0.8.0'\n",
		"share/extension/vector--0.8.0.sql": "CREATE TYPE vector;\n",
		"lib/vector.so":                     "fake-so-bytes",
	})
	info, err := mgr.ImportExtension(ctx, EnginePostgres, "17", "pgvector", archive)
	if err != nil {
		t.Fatalf("ImportExtension failed: %v", err)
	}
	if info.Name != "vector" || info.Version != "0.8.0" || info.Source != "overlay" {
		t.Fatalf("unexpected ExtensionInfo: %+v", info)
	}

	// Verify file synced into cached PG 17 share/extension & lib.
	if _, err := os.Stat(filepath.Join(cachedRoot, "share", "extension", "vector.control")); err != nil {
		t.Fatalf("expected vector.control synced to cached PG 17: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cachedRoot, "lib", "vector.so")); err != nil {
		t.Fatalf("expected vector.so synced to cached PG 17: %v", err)
	}

	// ListExtensions merges builtin + overlay.
	exts, err := mgr.ListExtensions(ctx, EnginePostgres, "17", cachedBin)
	if err != nil {
		t.Fatalf("ListExtensions failed: %v", err)
	}
	var names []string
	for _, e := range exts {
		names = append(names, e.Name)
	}
	if !reflect.DeepEqual(names, []string{"plpgsql", "vector"}) {
		t.Fatalf("ListExtensions names = %v, want [plpgsql vector]", names)
	}

	// RemoveExtension cleans both overlay and synced cached files.
	if err := mgr.RemoveExtension(EnginePostgres, "17", "vector"); err != nil {
		t.Fatalf("RemoveExtension failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cachedRoot, "share", "extension", "vector.control")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected synced vector.control removed, err=%v", err)
	}
}

func TestExtensionOverlayRejectsPathTraversal(t *testing.T) {
	mgr := NewManager(t.TempDir())
	archive := filepath.Join(t.TempDir(), "evil.tar.gz")
	buildMockExtTarGZ(t, archive, map[string]string{
		"../evil.control": "default_version = '1.0'\n",
	})
	if _, err := mgr.ImportExtension(context.Background(), EnginePostgres, "18", "evil", archive); err == nil {
		t.Fatalf("expected path traversal archive to be rejected")
	}
}

func TestResolveFallsThroughToSystemWithRequiredExtensions(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)

	// Cached PG 18 WITHOUT vector extension.
	cachedRoot := mgr.installDir(cacheDir, EnginePostgres, "18")
	createMockBinDir(t, filepath.Join(cachedRoot, "bin"), "18.7", true)
	writeMockExtensionControl(t, filepath.Join(cachedRoot, "share", "extension"), "plpgsql", "1.0")

	// System PG 18 WITH vector extension.
	sysRoot := t.TempDir()
	sysBin := createMockBinDir(t, filepath.Join(sysRoot, "bin"), "18.6", true)
	writeMockExtensionControl(t, filepath.Join(sysRoot, "share", "extension"), "vector", "1.0.0")
	mgr.lookPath = func(file string) (string, error) {
		if file == binaryName("postgres", mgr.goos) {
			return filepath.Join(sysBin, file), nil
		}
		return "", errors.New("not found")
	}

	res, err := mgr.Resolve(ctx, Spec{
		Engine:             EnginePostgres,
		Version:            "18",
		AutoDownload:       false,
		RequiredExtensions: []string{"pgvector"},
	})
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if res.Source != SourceSystem || res.BinDir != sysBin {
		t.Fatalf("expected fallthrough to system PG with vector, got source=%s bin=%s", res.Source, res.BinDir)
	}

	// Requiring a nonexistent extension yields ErrMissingExtensions with actionable hint.
	_, err = mgr.Resolve(ctx, Spec{
		Engine:             EnginePostgres,
		Version:            "18",
		AutoDownload:       false,
		RequiredExtensions: []string{"no_such_ext"},
	})
	if !errors.Is(err, ErrMissingExtensions) {
		t.Fatalf("expected ErrMissingExtensions, got %v", err)
	}
	if !strings.Contains(err.Error(), "runtime ext import") {
		t.Fatalf("expected remediation hint in error, got %q", err.Error())
	}
}
