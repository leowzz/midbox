package runtime

import (
	"bytes"
	"debug/macho"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func buildMockMachOSlice(cpu macho.Cpu, payload []byte) []byte {
	// 32-byte 64-bit little-endian Mach-O header with 0 load commands.
	var hdr [32]byte
	binary.LittleEndian.PutUint32(hdr[0:4], macho.Magic64)
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(cpu))
	binary.LittleEndian.PutUint32(hdr[8:12], 0)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(macho.TypeDylib))
	// Ncmd, Cmdsz, Flags, Reserved remain 0.
	out := make([]byte, 0, len(hdr)+len(payload))
	out = append(out, hdr[:]...)
	out = append(out, payload...)
	return out
}

func buildMockMachOFatBinary(slices []struct {
	cpu  macho.Cpu
	data []byte
}) []byte {
	const fatHdrSize = 8
	const archHdrSize = 20
	headerLen := fatHdrSize + len(slices)*archHdrSize
	// Align first slice to 64 bytes.
	offset := ((headerLen + 63) / 64) * 64

	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.BigEndian, uint32(macho.MagicFat))
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(slices)))

	offsets := make([]int, len(slices))
	cur := offset
	for i, s := range slices {
		offsets[i] = cur
		_ = binary.Write(&buf, binary.BigEndian, uint32(s.cpu))
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))
		_ = binary.Write(&buf, binary.BigEndian, uint32(cur))
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(s.data)))
		_ = binary.Write(&buf, binary.BigEndian, uint32(6))
		cur += ((len(s.data) + 63) / 64) * 64
	}

	for i, s := range slices {
		for buf.Len() < offsets[i] {
			buf.WriteByte(0)
		}
		buf.Write(s.data)
	}
	return buf.Bytes()
}

func TestCompactRuntimeDirDedupeAndThin(t *testing.T) {
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	libDir := filepath.Join(root, "lib")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}

	armSlice := buildMockMachOSlice(macho.CpuArm64, bytes.Repeat([]byte("A"), 2048))
	amdSlice := buildMockMachOSlice(macho.CpuAmd64, bytes.Repeat([]byte("X"), 2048))
	fatBytes := buildMockMachOFatBinary([]struct {
		cpu  macho.Cpu
		data []byte
	}{
		{cpu: macho.CpuAmd64, data: amdSlice},
		{cpu: macho.CpuArm64, data: armSlice},
	})

	// Three identical flattened copies of a fat dylib (mirrors Zonky macOS archives).
	for _, name := range []string{"libicudata.dylib", "libicudata.68.dylib", "libicudata.68.2.dylib"} {
		if err := os.WriteFile(filepath.Join(libDir, name), fatBytes, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Two identical binaries inside bin/ should be thinned, but NOT deduplicated into symlinks.
	for _, name := range []string{"postgres", "initdb"} {
		if err := os.WriteFile(filepath.Join(binDir, name), fatBytes, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Plain text file (non-Mach-O) should stay untouched.
	plainPath := filepath.Join(libDir, "README.txt")
	if err := os.WriteFile(plainPath, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	stats := compactRuntimeDir(root, "darwin", "arm64")
	if stats.FilesDeduplicated != 2 {
		t.Fatalf("FilesDeduplicated = %d, want 2", stats.FilesDeduplicated)
	}
	// 1 canonical libicudata.68.2.dylib + 2 binaries in bin/ = 3 thinned files.
	if stats.FilesThinned != 3 {
		t.Fatalf("FilesThinned = %d, want 3", stats.FilesThinned)
	}
	wantSaved := int64(2*len(fatBytes)) + int64(3*(len(fatBytes)-len(armSlice)))
	if stats.BytesSaved != wantSaved {
		t.Fatalf("BytesSaved = %d, want %d", stats.BytesSaved, wantSaved)
	}

	// Longest versioned filename remains canonical and contains only the arm64 slice.
	canonicalPath := filepath.Join(libDir, "libicudata.68.2.dylib")
	st, err := os.Lstat(canonicalPath)
	if err != nil || !st.Mode().IsRegular() {
		t.Fatalf("canonical file should stay regular, got mode=%v err=%v", st.Mode(), err)
	}
	gotCanonical, err := os.ReadFile(canonicalPath)
	if err != nil || !bytes.Equal(gotCanonical, armSlice) {
		t.Fatalf("canonical file content mismatch after thinning (len=%d want=%d err=%v)", len(gotCanonical), len(armSlice), err)
	}

	// Shorter aliases are relative symlinks resolving to the thinned arm64 slice.
	for _, alias := range []string{"libicudata.dylib", "libicudata.68.dylib"} {
		aliasPath := filepath.Join(libDir, alias)
		target, err := os.Readlink(aliasPath)
		if err != nil || target != "libicudata.68.2.dylib" {
			t.Fatalf("%s symlink = (%q, %v), want libicudata.68.2.dylib", alias, target, err)
		}
		gotAlias, err := os.ReadFile(aliasPath)
		if err != nil || !bytes.Equal(gotAlias, armSlice) {
			t.Fatalf("reading through symlink %s failed or mismatched", alias)
		}
	}

	// bin/ executables must remain regular files (never symlinked), thinned to arm64, executable.
	for _, name := range []string{"postgres", "initdb"} {
		p := filepath.Join(binDir, name)
		fi, err := os.Lstat(p)
		if err != nil || !fi.Mode().IsRegular() || fi.Mode()&0o111 == 0 {
			t.Fatalf("bin/%s mode=%v err=%v, want regular executable", name, fi.Mode(), err)
		}
		gotBin, err := os.ReadFile(p)
		if err != nil || !bytes.Equal(gotBin, armSlice) {
			t.Fatalf("bin/%s content mismatch after thinning", name)
		}
	}

	// Compaction must be idempotent on subsequent runs.
	second := compactRuntimeDir(root, "darwin", "arm64")
	if second.FilesDeduplicated != 0 || second.FilesThinned != 0 || second.BytesSaved != 0 {
		t.Fatalf("expected idempotent second compact, got %+v", second)
	}
}

func TestThinMachOSkippedOnNonDarwin(t *testing.T) {
	root := t.TempDir()
	armSlice := buildMockMachOSlice(macho.CpuArm64, bytes.Repeat([]byte("A"), 512))
	amdSlice := buildMockMachOSlice(macho.CpuAmd64, bytes.Repeat([]byte("X"), 512))
	fatBytes := buildMockMachOFatBinary([]struct {
		cpu  macho.Cpu
		data []byte
	}{
		{cpu: macho.CpuAmd64, data: amdSlice},
		{cpu: macho.CpuArm64, data: armSlice},
	})
	filePath := filepath.Join(root, "libsample.dylib")
	if err := os.WriteFile(filePath, fatBytes, 0o755); err != nil {
		t.Fatal(err)
	}

	stats := compactRuntimeDir(root, "linux", "arm64")
	if stats.FilesThinned != 0 || stats.BytesSaved != 0 {
		t.Fatalf("expected no thinning on linux, got %+v", stats)
	}
	got, err := os.ReadFile(filePath)
	if err != nil || !bytes.Equal(got, fatBytes) {
		t.Fatalf("expected fat file unchanged on linux")
	}
}

func TestManagerCompactExistingCache(t *testing.T) {
	cacheDir := t.TempDir()
	mgr := NewManager(cacheDir)
	mgr.goos = "darwin"
	mgr.goarch = "arm64"

	installDir := filepath.Join(cacheDir, "postgres", "17", "darwin-arm64")
	binDir := filepath.Join(installDir, "bin")
	libDir := filepath.Join(installDir, "lib")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, b := range []string{"postgres", "initdb"} {
		if err := os.WriteFile(filepath.Join(binDir, b), []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeInstallMeta(filepath.Join(installDir, metaFileName), installMeta{
		Engine:       "postgres",
		Version:      "17.6.0",
		MajorVersion: "17",
		Platform:     "darwin-arm64",
	}); err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("D"), 4096)
	if err := os.WriteFile(filepath.Join(libDir, "libfoo.1.dylib"), payload, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "libfoo.dylib"), payload, 0o755); err != nil {
		t.Fatal(err)
	}

	stats, err := mgr.Compact("postgres")
	if err != nil {
		t.Fatalf("Compact(postgres): %v", err)
	}
	if stats.Directories != 1 || stats.FilesDeduplicated != 1 || stats.BytesSaved != int64(len(payload)) {
		t.Fatalf("unexpected compact stats: %+v", stats)
	}
	target, err := os.Readlink(filepath.Join(libDir, "libfoo.dylib"))
	if err != nil || target != "libfoo.1.dylib" {
		t.Fatalf("expected libfoo.dylib -> libfoo.1.dylib, got (%q, %v)", target, err)
	}
}
