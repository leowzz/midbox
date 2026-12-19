package runtime

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ulikunitz/xz"
)

type tarTestEntry struct {
	Name     string
	Typeflag byte
	Body     string
	Mode     int64
	Linkname string
}

func buildTarBytes(t *testing.T, entries []tarTestEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		mode := e.Mode
		if mode == 0 {
			if e.Typeflag == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		tf := e.Typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.Name,
			Typeflag: tf,
			Mode:     mode,
			Size:     int64(len(e.Body)),
			Linkname: e.Linkname,
		}
		if tf == tar.TypeDir || tf == tar.TypeSymlink || tf == tar.TypeLink {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.Name, err)
		}
		if tf == tar.TypeReg && len(e.Body) > 0 {
			if _, err := tw.Write([]byte(e.Body)); err != nil {
				t.Fatalf("write tar body %s: %v", e.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	return buf.Bytes()
}

func compressXZ(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	xw, err := xz.NewWriter(&buf)
	if err != nil {
		t.Fatalf("new xz writer: %v", err)
	}
	if _, err := xw.Write(data); err != nil {
		t.Fatalf("write xz: %v", err)
	}
	if err := xw.Close(); err != nil {
		t.Fatalf("close xz: %v", err)
	}
	return buf.Bytes()
}

func compressGZ(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("write gzip: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	return buf.Bytes()
}

func buildMockPostgresTarGZ(t *testing.T, pgVersion string) []byte {
	t.Helper()
	return compressGZ(t, buildTarBytes(t, []tarTestEntry{
		{Name: "bin/postgres", Typeflag: tar.TypeReg, Body: "#!/bin/sh\necho 'postgres (PostgreSQL) " + pgVersion + "'\n", Mode: 0o755},
		{Name: "bin/initdb", Typeflag: tar.TypeReg, Body: "#!/bin/sh\necho 'initdb (PostgreSQL) " + pgVersion + "'\n", Mode: 0o755},
		{Name: "lib/libpq.5.dylib", Typeflag: tar.TypeReg, Body: "fake-dylib", Mode: 0o644},
		{Name: "lib/libpq.dylib", Typeflag: tar.TypeSymlink, Linkname: "libpq.5.dylib", Mode: 0o777},
	}))
}

func buildMockZonkyJAR(t *testing.T, pgVersion string) []byte {
	t.Helper()
	pgScript := "#!/bin/sh\necho \"postgres (PostgreSQL) " + pgVersion + "\"\n"
	initdbScript := "#!/bin/sh\necho \"initdb (PostgreSQL) " + pgVersion + "\"\n"
	txzBytes := compressXZ(t, buildTarBytes(t, []tarTestEntry{
		{Name: "bin/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "bin/postgres", Typeflag: tar.TypeReg, Body: pgScript, Mode: 0o755},
		{Name: "bin/initdb", Typeflag: tar.TypeReg, Body: initdbScript, Mode: 0o755},
		{Name: "lib/", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "lib/libpq.5.dylib", Typeflag: tar.TypeReg, Body: "mock-dylib", Mode: 0o644},
		{Name: "lib/libpq.dylib", Typeflag: tar.TypeSymlink, Linkname: "libpq.5.dylib"},
		{Name: "share/postgresql/postgres.bki", Typeflag: tar.TypeReg, Body: "# bki", Mode: 0o644},
	}))

	var jarBuf bytes.Buffer
	zw := zip.NewWriter(&jarBuf)

	mf, err := zw.Create("META-INF/MANIFEST.MF")
	if err != nil {
		t.Fatalf("create manifest: %v", err)
	}
	_, _ = mf.Write([]byte("Manifest-Version: 1.0\n"))

	txzEntry, err := zw.Create("postgres-darwin-arm_64.txz")
	if err != nil {
		t.Fatalf("create txz entry: %v", err)
	}
	if _, err := txzEntry.Write(txzBytes); err != nil {
		t.Fatalf("write txz entry: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close jar: %v", err)
	}
	return jarBuf.Bytes()
}

func TestExtractZipSlipAndSymlinkTraversalBlocked(t *testing.T) {
	ctx := context.Background()

	t.Run("tar relative escape", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "../escaped.txt", Typeflag: tar.TypeReg, Body: "pwned", Mode: 0o644},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "escapes") {
			t.Fatalf("expected path escape error, got: %v", err)
		}
	})

	t.Run("tar absolute path", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "/tmp/evil.txt", Typeflag: tar.TypeReg, Body: "pwned", Mode: 0o644},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "absolute") {
			t.Fatalf("expected absolute path error, got: %v", err)
		}
	})

	t.Run("tar symlink escape", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "lib/bad", Typeflag: tar.TypeSymlink, Linkname: "../../outside"},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "unsafe symlink") {
			t.Fatalf("expected unsafe symlink error, got: %v", err)
		}
	})

	t.Run("tar absolute symlink", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "lib/bad", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "unsafe symlink") {
			t.Fatalf("expected unsafe symlink error, got: %v", err)
		}
	})

	t.Run("tar hardlink escape", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "bin/evil", Typeflag: tar.TypeLink, Linkname: "../outside"},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "unsafe hardlink") {
			t.Fatalf("expected unsafe hardlink error, got: %v", err)
		}
	})

	t.Run("zip relative escape", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		w, _ := zw.Create("../evil.txt")
		_, _ = w.Write([]byte("pwned"))
		_ = zw.Close()

		zipPath := filepath.Join(t.TempDir(), "evil.zip")
		if err := os.WriteFile(zipPath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		err := extractArchive(ctx, zipPath, t.TempDir())
		if err == nil || !strings.Contains(err.Error(), "escapes") {
			t.Fatalf("expected zip-slip error, got: %v", err)
		}
	})

	t.Run("zip symlink escape", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		hdr := &zip.FileHeader{Name: "bin/link"}
		hdr.SetMode(fs.ModeSymlink | 0o777)
		w, _ := zw.CreateHeader(hdr)
		_, _ = w.Write([]byte("../../etc/passwd"))
		_ = zw.Close()

		zipPath := filepath.Join(t.TempDir(), "evil-sym.zip")
		if err := os.WriteFile(zipPath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		err := extractArchive(ctx, zipPath, t.TempDir())
		if err == nil || !strings.Contains(err.Error(), "unsafe zip symlink") {
			t.Fatalf("expected unsafe zip symlink error, got: %v", err)
		}
	})

	t.Run("tar chained symlink escape", func(t *testing.T) {
		tarBytes := buildTarBytes(t, []tarTestEntry{
			{Name: "sub/", Typeflag: tar.TypeDir, Mode: 0o755},
			{Name: "sub/link", Typeflag: tar.TypeSymlink, Linkname: ".."},
			{Name: "sub/link/escape", Typeflag: tar.TypeSymlink, Linkname: "../outside"},
		})
		dest := t.TempDir()
		err := extractTar(ctx, bytes.NewReader(tarBytes), dest)
		if err == nil || !strings.Contains(err.Error(), "unsafe symlink") {
			t.Fatalf("expected chained unsafe symlink error, got: %v", err)
		}
		if _, statErr := os.Lstat(filepath.Join(dest, "escape")); !os.IsNotExist(statErr) {
			t.Fatalf("escaping symlink was created on disk")
		}
	})

	t.Run("zip chained symlink escape", func(t *testing.T) {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)

		h1 := &zip.FileHeader{Name: "sub/link"}
		h1.SetMode(fs.ModeSymlink | 0o777)
		w1, _ := zw.CreateHeader(h1)
		_, _ = w1.Write([]byte(".."))

		h2 := &zip.FileHeader{Name: "sub/link/escape"}
		h2.SetMode(fs.ModeSymlink | 0o777)
		w2, _ := zw.CreateHeader(h2)
		_, _ = w2.Write([]byte("../outside"))

		_ = zw.Close()

		zipPath := filepath.Join(t.TempDir(), "chained-sym.zip")
		if err := os.WriteFile(zipPath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		dest := t.TempDir()
		err := extractArchive(ctx, zipPath, dest)
		if err == nil || !strings.Contains(err.Error(), "unsafe zip symlink") {
			t.Fatalf("expected chained unsafe zip symlink error, got: %v", err)
		}
		if _, statErr := os.Lstat(filepath.Join(dest, "escape")); !os.IsNotExist(statErr) {
			t.Fatalf("escaping zip symlink was created on disk")
		}
	})
}

func TestExtractPermissionsSymlinksAndHoisting(t *testing.T) {
	ctx := context.Background()
	tarBytes := buildTarBytes(t, []tarTestEntry{
		{Name: "pgsql/bin/postgres", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
		{Name: "pgsql/bin/initdb", Typeflag: tar.TypeReg, Body: "#!/bin/sh\n", Mode: 0o755},
		{Name: "pgsql/lib/libpq.5.dylib", Typeflag: tar.TypeReg, Body: "data", Mode: 0o644},
		{Name: "pgsql/lib/libpq.dylib", Typeflag: tar.TypeSymlink, Linkname: "libpq.5.dylib"},
	})
	tgzPath := filepath.Join(t.TempDir(), "pg.tar.gz")
	if err := os.WriteFile(tgzPath, compressGZ(t, tarBytes), 0o644); err != nil {
		t.Fatal(err)
	}

	dest := t.TempDir()
	if err := extractArchive(ctx, tgzPath, dest); err != nil {
		t.Fatalf("extractArchive: %v", err)
	}
	if err := normalizeExtractedLayout(dest, "darwin", postgresRequiredBinaries("darwin")); err != nil {
		t.Fatalf("normalizeExtractedLayout: %v", err)
	}

	pgInfo, err := os.Stat(filepath.Join(dest, "bin", "postgres"))
	if err != nil {
		t.Fatalf("stat postgres: %v", err)
	}
	if pgInfo.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable bit on postgres, got %o", pgInfo.Mode().Perm())
	}

	linkTarget, err := os.Readlink(filepath.Join(dest, "lib", "libpq.dylib"))
	if err != nil {
		t.Fatalf("readlink libpq.dylib: %v", err)
	}
	if linkTarget != "libpq.5.dylib" {
		t.Fatalf("expected symlink target libpq.5.dylib, got %q", linkTarget)
	}
}
