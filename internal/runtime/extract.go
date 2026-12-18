package runtime

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"

	"github.com/ulikunitz/xz"
)

type deferredHardlink struct {
	target string
	link   string
}

func extractArchive(ctx context.Context, archivePath, destDir string) error {
	info, err := os.Stat(archivePath)
	if err != nil {
		return fmt.Errorf("stat archive %q: %w", archivePath, err)
	}
	if info.IsDir() {
		return copyDirectory(ctx, archivePath, destDir)
	}

	lower := strings.ToLower(archivePath)
	switch {
	case strings.HasSuffix(lower, ".jar"), strings.HasSuffix(lower, ".zip"):
		return extractZipOrEmbeddedTarXZ(ctx, archivePath, destDir)
	case strings.HasSuffix(lower, ".tar.xz"), strings.HasSuffix(lower, ".txz"):
		return extractTarXZFile(ctx, archivePath, destDir)
	case strings.HasSuffix(lower, ".tar.gz"), strings.HasSuffix(lower, ".tgz"):
		return extractTarGZFile(ctx, archivePath, destDir)
	default:
		return fmt.Errorf("unsupported archive format %q (supported: .jar, .zip, .tar.xz, .txz, .tar.gz, .tgz, or directory)", filepath.Base(archivePath))
	}
}

func extractZipOrEmbeddedTarXZ(ctx context.Context, archivePath, destDir string) error {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return fmt.Errorf("open zip/jar %q: %w", archivePath, err)
	}
	defer zr.Close()

	// Zonky embedded-postgres JARs bundle a .txz / .tar.xz payload inside the ZIP.
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		lowerName := strings.ToLower(f.Name)
		if strings.HasSuffix(lowerName, ".txz") || strings.HasSuffix(lowerName, ".tar.xz") {
			rc, err := f.Open()
			if err != nil {
				return fmt.Errorf("open embedded archive %q: %w", f.Name, err)
			}
			defer rc.Close()
			return extractTarXZStream(ctx, rc, destDir)
		}
	}

	return extractZip(ctx, zr.File, destDir)
}

func extractTarXZFile(ctx context.Context, archivePath, destDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("open tar.xz %q: %w", archivePath, err)
	}
	defer f.Close()
	return extractTarXZStream(ctx, f, destDir)
}

// extractTarXZStream decompresses an XZ stream and feeds the resulting tar stream into
// MidBox's pure-Go extractTar (preserving all path-traversal and symlink guards).
// Uses native `xz -dc` when available on PATH for ~50x faster decompression (especially
// under `go test -race` / `make dev`), falling back seamlessly to pure-Go ulikunitz/xz.
func extractTarXZStream(ctx context.Context, r io.Reader, destDir string) error {
	if xzBin, err := exec.LookPath("xz"); err == nil && xzBin != "" {
		cmd := exec.CommandContext(ctx, xzBin, "-dc")
		cmd.Stdin = bufio.NewReaderSize(r, 256*1024)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.StdoutPipe()
		if err == nil {
			if startErr := cmd.Start(); startErr == nil {
				tarErr := extractTar(ctx, bufio.NewReaderSize(stdout, 256*1024), destDir)
				if tarErr != nil {
					_ = stdout.Close()
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					return tarErr
				}
				if waitErr := cmd.Wait(); waitErr != nil {
					if msg := strings.TrimSpace(stderr.String()); msg != "" {
						return fmt.Errorf("xz decompress failed: %w: %s", waitErr, msg)
					}
					return fmt.Errorf("xz decompress failed: %w", waitErr)
				}
				return nil
			}
		}
	}

	xr, err := xz.NewReader(bufio.NewReaderSize(r, 256*1024))
	if err != nil {
		return fmt.Errorf("init xz reader: %w", err)
	}
	return extractTar(ctx, bufio.NewReaderSize(xr, 256*1024), destDir)
}

func extractTarGZFile(ctx context.Context, archivePath, destDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("open tar.gz %q: %w", archivePath, err)
	}
	defer f.Close()

	gr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("init gzip reader: %w", err)
	}
	defer gr.Close()
	return extractTar(ctx, gr, destDir)
}

func extractTar(ctx context.Context, r io.Reader, destDir string) error {
	tr := tar.NewReader(r)
	var hardlinks []deferredHardlink

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar header: %w", err)
		}

		// Skip PAX global/extended metadata headers.
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeGNULongName || hdr.Typeflag == tar.TypeGNULongLink {
			continue
		}

		target, skip, err := safeJoin(destDir, hdr.Name)
		if err != nil {
			return err
		}
		if skip {
			continue
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			mode := dirMode(hdr.FileInfo().Mode().Perm())
			if err := os.MkdirAll(target, mode); err != nil {
				return fmt.Errorf("create dir %q: %w", hdr.Name, err)
			}

		case tar.TypeReg, tar.TypeRegA:
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			mode := fileMode(hdr.FileInfo().Mode().Perm())
			if err := writeFileFromReader(target, tr, mode); err != nil {
				return fmt.Errorf("extract file %q: %w", hdr.Name, err)
			}

		case tar.TypeSymlink:
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			if err := validateSymlink(destDir, target, hdr.Linkname); err != nil {
				return fmt.Errorf("unsafe symlink %q -> %q: %w", hdr.Name, hdr.Linkname, err)
			}
			_ = os.Remove(target)
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return fmt.Errorf("create symlink %q: %w", hdr.Name, err)
			}

		case tar.TypeLink:
			linkTarget, skipTarget, err := safeJoin(destDir, hdr.Linkname)
			if err != nil || skipTarget {
				return fmt.Errorf("unsafe hardlink %q -> %q", hdr.Name, hdr.Linkname)
			}
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			hardlinks = append(hardlinks, deferredHardlink{target: linkTarget, link: target})
		}
	}

	destReal, err := filepath.EvalSymlinks(destDir)
	if err != nil {
		return err
	}
	for _, hl := range hardlinks {
		targetReal, err := filepath.EvalSymlinks(hl.target)
		if err != nil {
			return fmt.Errorf("resolve hardlink target %q: %w", hl.target, err)
		}
		rel, err := filepath.Rel(destReal, targetReal)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("unsafe hardlink target %q escapes destination", hl.target)
		}
		_ = os.Remove(hl.link)
		if err := os.Link(hl.target, hl.link); err != nil {
			return fmt.Errorf("create hardlink %q -> %q: %w", hl.link, hl.target, err)
		}
	}
	return nil
}

func extractZip(ctx context.Context, files []*zip.File, destDir string) error {
	for _, zf := range files {
		if err := ctx.Err(); err != nil {
			return err
		}

		target, skip, err := safeJoin(destDir, zf.Name)
		if err != nil {
			return err
		}
		if skip {
			continue
		}

		mode := zf.Mode()
		switch {
		case zf.FileInfo().IsDir():
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			if err := os.MkdirAll(target, dirMode(mode.Perm())); err != nil {
				return fmt.Errorf("create zip dir %q: %w", zf.Name, err)
			}

		case mode&os.ModeSymlink != 0:
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			rc, err := zf.Open()
			if err != nil {
				return fmt.Errorf("open zip symlink %q: %w", zf.Name, err)
			}
			linkBytes, readErr := io.ReadAll(io.LimitReader(rc, 4096))
			rc.Close()
			if readErr != nil {
				return fmt.Errorf("read zip symlink %q: %w", zf.Name, readErr)
			}
			linkTarget := string(linkBytes)
			if err := validateSymlink(destDir, target, linkTarget); err != nil {
				return fmt.Errorf("unsafe zip symlink %q -> %q: %w", zf.Name, linkTarget, err)
			}
			_ = os.Remove(target)
			if err := os.Symlink(linkTarget, target); err != nil {
				return fmt.Errorf("create zip symlink %q: %w", zf.Name, err)
			}

		default:
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			rc, err := zf.Open()
			if err != nil {
				return fmt.Errorf("open zip file %q: %w", zf.Name, err)
			}
			writeErr := writeFileFromReader(target, rc, fileMode(mode.Perm()))
			rc.Close()
			if writeErr != nil {
				return fmt.Errorf("extract zip file %q: %w", zf.Name, writeErr)
			}
		}
	}
	return nil
}

func copyDirectory(ctx context.Context, srcDir, destDir string) error {
	srcClean := filepath.Clean(srcDir)
	return filepath.WalkDir(srcClean, func(current string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(srcClean, current)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		target, skip, err := safeJoin(destDir, filepath.ToSlash(rel))
		if err != nil || skip {
			return err
		}

		info, err := os.Lstat(current)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			linkTarget, err := os.Readlink(current)
			if err != nil {
				return err
			}
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			if err := validateSymlink(destDir, target, linkTarget); err != nil {
				return fmt.Errorf("unsafe symlink %q -> %q: %w", rel, linkTarget, err)
			}
			_ = os.Remove(target)
			return os.Symlink(linkTarget, target)

		case info.IsDir():
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			return os.MkdirAll(target, dirMode(info.Mode().Perm()))

		case info.Mode().IsRegular():
			if err := ensureParentDir(destDir, target); err != nil {
				return err
			}
			in, err := os.Open(current)
			if err != nil {
				return err
			}
			defer in.Close()
			return writeFileFromReader(target, in, fileMode(info.Mode().Perm()))
		}
		return nil
	})
}

func safeJoin(destDir, entryName string) (target string, skip bool, err error) {
	normalized := strings.ReplaceAll(entryName, "\\", "/")
	if strings.HasPrefix(normalized, "/") {
		return "", false, fmt.Errorf("archive entry %q uses absolute path", entryName)
	}
	if len(normalized) >= 2 && normalized[1] == ':' && ((normalized[0] >= 'a' && normalized[0] <= 'z') || (normalized[0] >= 'A' && normalized[0] <= 'Z')) {
		return "", false, fmt.Errorf("archive entry %q uses drive prefix", entryName)
	}

	cleaned := path.Clean(normalized)
	if cleaned == "." || cleaned == "" {
		return destDir, true, nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", false, fmt.Errorf("archive entry %q escapes target directory", entryName)
	}

	destClean := filepath.Clean(destDir)
	target = filepath.Join(destClean, filepath.FromSlash(cleaned))
	rel, err := filepath.Rel(destClean, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false, fmt.Errorf("archive entry %q escapes target directory", entryName)
	}
	return target, false, nil
}

func validateSymlink(destDir, linkPath, linkTarget string) error {
	if linkTarget == "" {
		return fmt.Errorf("empty symlink target")
	}
	normalized := strings.ReplaceAll(linkTarget, "\\", "/")
	if filepath.IsAbs(linkTarget) || strings.HasPrefix(normalized, "/") {
		return fmt.Errorf("absolute symlink target not allowed")
	}
	destReal, err := filepath.EvalSymlinks(destDir)
	if err != nil {
		return err
	}
	parentReal, err := filepath.EvalSymlinks(filepath.Dir(linkPath))
	if err != nil {
		return err
	}
	resolved := filepath.Clean(filepath.Join(parentReal, filepath.FromSlash(normalized)))
	rel, err := filepath.Rel(destReal, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("symlink target escapes destination")
	}
	return nil
}

// ensureParentDir creates parent directories and ensures none of the existing
// path components under destDir are symlinks pointing outside destDir.
func ensureParentDir(destDir, target string) error {
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	destReal, err := filepath.EvalSymlinks(destDir)
	if err != nil {
		return err
	}
	parentReal, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(destReal, parentReal)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("parent path %q escapes destination via symlink", parent)
	}
	return nil
}

func writeFileFromReader(target string, r io.Reader, mode fs.FileMode) error {
	_ = os.Remove(target)
	out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, r); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Chmod(target, mode)
}

func dirMode(perm fs.FileMode) fs.FileMode {
	if perm == 0 {
		return 0o755
	}
	return perm | 0o700
}

func fileMode(perm fs.FileMode) fs.FileMode {
	if perm == 0 {
		return 0o644
	}
	return perm | 0o600
}

// normalizeExtractedLayout ensures extracted binaries live under <destDir>/bin/.
// It supports direct bin/, a wrapped top-level directory (e.g. pgsql/bin/),
// or a flat directory containing the binaries directly.
func normalizeExtractedLayout(destDir, goos string, requiredBins []string) error {
	binDir := filepath.Join(destDir, "bin")
	if err := validateBinDir(binDir, goos, requiredBins); err == nil {
		return nil
	}

	// Check if a single wrapper directory contains bin/ (up to 2 levels deep).
	for depth := 0; depth < 2; depth++ {
		child, ok := singleSubdir(destDir)
		if !ok {
			break
		}
		if err := hoistDirectory(destDir, child); err != nil {
			return err
		}
		if err := validateBinDir(binDir, goos, requiredBins); err == nil {
			return nil
		}
	}

	// Check if destDir itself directly contains the required binaries (flat bin dir).
	if err := validateBinDir(destDir, goos, requiredBins); err == nil {
		if err := moveFlatDirIntoBin(destDir); err != nil {
			return err
		}
	}

	return validateBinDir(binDir, goos, requiredBins)
}

func singleSubdir(dir string) (string, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}
	var candidate string
	for _, e := range entries {
		name := e.Name()
		if name == "__MACOSX" || name == ".DS_Store" || name == "META-INF" {
			continue
		}
		if !e.IsDir() {
			return "", false
		}
		if candidate != "" {
			return "", false
		}
		candidate = filepath.Join(dir, name)
	}
	return candidate, candidate != ""
}

func hoistDirectory(destDir, childDir string) error {
	tmpHolder := filepath.Join(destDir, ".hoist-tmp")
	if err := os.Rename(childDir, tmpHolder); err != nil {
		return fmt.Errorf("hoist rename: %w", err)
	}
	entries, err := os.ReadDir(tmpHolder)
	if err != nil {
		return err
	}
	for _, e := range entries {
		src := filepath.Join(tmpHolder, e.Name())
		dst := filepath.Join(destDir, e.Name())
		_ = os.RemoveAll(dst)
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("hoist entry %q: %w", e.Name(), err)
		}
	}
	return os.RemoveAll(tmpHolder)
}

func moveFlatDirIntoBin(destDir string) error {
	entries, err := os.ReadDir(destDir)
	if err != nil {
		return err
	}
	binDir := filepath.Join(destDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return err
	}
	for _, e := range entries {
		if e.Name() == "bin" {
			continue
		}
		src := filepath.Join(destDir, e.Name())
		dst := filepath.Join(binDir, e.Name())
		if err := os.Rename(src, dst); err != nil {
			return err
		}
	}
	return nil
}

func validateBinDir(binDir, goos string, requiredBins []string) error {
	info, err := os.Stat(binDir)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrInvalidBinaryDir, binDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrInvalidBinaryDir, binDir)
	}
	for _, name := range requiredBins {
		binPath := filepath.Join(binDir, name)
		st, err := os.Stat(binPath)
		if err != nil {
			return fmt.Errorf("%w: missing %s in %s", ErrInvalidBinaryDir, name, binDir)
		}
		if st.IsDir() {
			return fmt.Errorf("%w: %s in %s is a directory", ErrInvalidBinaryDir, name, binDir)
		}
		if goos != "windows" && st.Mode()&0o111 == 0 {
			return fmt.Errorf("%w: %s in %s is not executable", ErrInvalidBinaryDir, name, binDir)
		}
	}
	return nil
}
