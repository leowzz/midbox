package snapshot

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPackAndUnpackTarGZRoundTrip(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	_ = os.MkdirAll(filepath.Join(src, "nested"), 0o755)
	_ = os.WriteFile(filepath.Join(src, "nested", "data.txt"), []byte("hello-portable"), 0o644)

	archive := filepath.Join(t.TempDir(), "snap.tar.gz")
	packSHA, sz, err := PackDirToTarGZ(ctx, src, archive, map[string][]byte{
		"export_manifest.json": []byte(`{"format_version":1}`),
	})
	if err != nil {
		t.Fatalf("PackDirToTarGZ failed: %v", err)
	}
	if packSHA == "" || sz <= 0 {
		t.Fatalf("unexpected pack result sha=%q size=%d", packSHA, sz)
	}

	dst := t.TempDir()
	unpackSHA, err := UnpackTarGZ(ctx, archive, dst)
	if err != nil {
		t.Fatalf("UnpackTarGZ failed: %v", err)
	}
	if unpackSHA != packSHA {
		t.Fatalf("sha mismatch: pack=%s unpack=%s", packSHA, unpackSHA)
	}
	b, _ := os.ReadFile(filepath.Join(dst, "nested", "data.txt"))
	if string(b) != "hello-portable" {
		t.Fatalf("restored content = %q, want hello-portable", string(b))
	}
	mb, _ := os.ReadFile(filepath.Join(dst, "export_manifest.json"))
	if string(mb) != `{"format_version":1}` {
		t.Fatalf("manifest content = %q", string(mb))
	}
}

func TestUnpackTarGZRejectsTraversal(t *testing.T) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape.txt", Mode: 0o644, Size: 3, Typeflag: tar.TypeReg})
	_, _ = tw.Write([]byte("bad"))
	_ = tw.Close()
	_ = gw.Close()

	archive := filepath.Join(t.TempDir(), "evil.tar.gz")
	_ = os.WriteFile(archive, buf.Bytes(), 0o644)
	if _, err := UnpackTarGZ(context.Background(), archive, t.TempDir()); err == nil {
		t.Fatalf("expected path traversal archive to be rejected")
	}
}
