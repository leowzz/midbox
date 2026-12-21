package snapshot

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/leo/midbox/internal/fsutil"
)

// PackDirToTarGZ writes srcDir plus optional extra top-level files into archivePath
// as a gzipped tar archive via an atomic temp file + rename, returning its SHA-256 hex
// digest and final size in bytes.
func PackDirToTarGZ(ctx context.Context, srcDir, archivePath string, extraFiles map[string][]byte) (sha256Hex string, sizeBytes int64, err error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	absArchive, err := filepath.Abs(archivePath)
	if err != nil {
		return "", 0, fmt.Errorf("resolve archive path: %w", err)
	}
	parentDir := filepath.Dir(absArchive)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return "", 0, fmt.Errorf("create archive parent dir: %w", err)
	}

	tmpFile, err := os.CreateTemp(parentDir, ".midbox-pack-*.tar.gz")
	if err != nil {
		return "", 0, fmt.Errorf("create temp archive: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	mw := io.MultiWriter(tmpFile, hasher)
	gw := gzip.NewWriter(mw)
	tw := tar.NewWriter(gw)

	if strings.TrimSpace(srcDir) != "" {
		cleanSrc := filepath.Clean(srcDir)
		info, statErr := os.Stat(cleanSrc)
		if statErr != nil {
			_ = tw.Close()
			_ = gw.Close()
			_ = tmpFile.Close()
			return "", 0, fmt.Errorf("stat source dir %q: %w", cleanSrc, statErr)
		}
		if !info.IsDir() {
			_ = tw.Close()
			_ = gw.Close()
			_ = tmpFile.Close()
			return "", 0, fmt.Errorf("source path %q is not a directory", cleanSrc)
		}

		walkErr := filepath.WalkDir(cleanSrc, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil {
				return wErr
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if p == cleanSrc {
				return nil
			}
			rel, err := filepath.Rel(cleanSrc, p)
			if err != nil {
				return err
			}
			tarName := filepath.ToSlash(rel)
			fi, err := d.Info()
			if err != nil {
				return err
			}
			mode := fi.Mode()
			switch {
			case mode&(os.ModeSocket|os.ModeNamedPipe) != 0:
				return nil
			case mode&os.ModeSymlink != 0:
				target, err := os.Readlink(p)
				if err != nil {
					return err
				}
				hdr, err := tar.FileInfoHeader(fi, target)
				if err != nil {
					return err
				}
				hdr.Name = tarName
				return tw.WriteHeader(hdr)
			case mode.IsDir():
				hdr, err := tar.FileInfoHeader(fi, "")
				if err != nil {
					return err
				}
				hdr.Name = strings.TrimSuffix(tarName, "/") + "/"
				return tw.WriteHeader(hdr)
			case mode.IsRegular():
				hdr, err := tar.FileInfoHeader(fi, "")
				if err != nil {
					return err
				}
				hdr.Name = tarName
				if err := tw.WriteHeader(hdr); err != nil {
					return err
				}
				f, err := os.Open(p)
				if err != nil {
					return err
				}
				_, copyErr := io.Copy(tw, f)
				_ = f.Close()
				return copyErr
			default:
				return nil
			}
		})
		if walkErr != nil {
			_ = tw.Close()
			_ = gw.Close()
			_ = tmpFile.Close()
			return "", 0, fmt.Errorf("pack source dir: %w", walkErr)
		}
	}

	if len(extraFiles) > 0 {
		keys := make([]string, 0, len(extraFiles))
		for k := range extraFiles {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			cleanName := strings.TrimPrefix(path.Clean(strings.ReplaceAll(k, "\\", "/")), "/")
			if cleanName == "" || cleanName == "." || strings.HasPrefix(cleanName, "..") {
				_ = tw.Close()
				_ = gw.Close()
				_ = tmpFile.Close()
				return "", 0, fmt.Errorf("invalid extra archive entry %q", k)
			}
			body := extraFiles[k]
			hdr := &tar.Header{
				Name:     cleanName,
				Mode:     0o644,
				Size:     int64(len(body)),
				Typeflag: tar.TypeReg,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				_ = tw.Close()
				_ = gw.Close()
				_ = tmpFile.Close()
				return "", 0, err
			}
			if _, err := tw.Write(body); err != nil {
				_ = tw.Close()
				_ = gw.Close()
				_ = tmpFile.Close()
				return "", 0, err
			}
		}
	}

	if err := tw.Close(); err != nil {
		_ = gw.Close()
		_ = tmpFile.Close()
		return "", 0, fmt.Errorf("close tar writer: %w", err)
	}
	if err := gw.Close(); err != nil {
		_ = tmpFile.Close()
		return "", 0, fmt.Errorf("close gzip writer: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return "", 0, fmt.Errorf("sync archive: %w", err)
	}
	st, err := tmpFile.Stat()
	if err != nil {
		_ = tmpFile.Close()
		return "", 0, err
	}
	if err := tmpFile.Close(); err != nil {
		return "", 0, err
	}
	if err := os.Rename(tmpPath, absArchive); err != nil {
		return "", 0, fmt.Errorf("commit archive %q: %w", absArchive, err)
	}
	_ = fsutil.SyncDir(parentDir)
	cleanup = false
	return hex.EncodeToString(hasher.Sum(nil)), st.Size(), nil
}

// UnpackTarGZ extracts archivePath into dstDir with strict path-traversal and symlink-escape
// validation, returning the SHA-256 hex digest of the archive file.
func UnpackTarGZ(ctx context.Context, archivePath, dstDir string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	cleanDst, err := filepath.Abs(dstDir)
	if err != nil {
		return "", fmt.Errorf("resolve destination dir: %w", err)
	}
	if err := os.MkdirAll(cleanDst, 0o755); err != nil {
		return "", fmt.Errorf("create destination dir: %w", err)
	}

	f, err := os.Open(archivePath)
	if err != nil {
		return "", fmt.Errorf("open archive %q: %w", archivePath, err)
	}
	defer f.Close()

	hasher := sha256.New()
	trReader := io.TeeReader(f, hasher)
	gr, err := gzip.NewReader(trReader)
	if err != nil {
		return "", fmt.Errorf("open gzip stream: %w", err)
	}
	defer gr.Close()

	tr := tar.NewReader(gr)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", fmt.Errorf("read tar entry: %w", err)
		}

		target, err := safeJoinTarPath(cleanDst, hdr.Name)
		if err != nil {
			return "", err
		}
		mode := fs.FileMode(hdr.Mode).Perm()

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, mode|0o700); err != nil {
				return "", err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return "", err
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode|0o200)
			if err != nil {
				return "", err
			}
			if _, err := io.Copy(out, tr); err != nil {
				_ = out.Close()
				return "", err
			}
			if err := out.Close(); err != nil {
				return "", err
			}
			_ = os.Chmod(target, mode)
		case tar.TypeSymlink:
			linkTarget := hdr.Linkname
			if filepath.IsAbs(linkTarget) {
				return "", fmt.Errorf("rejected absolute symlink %q -> %q in archive", hdr.Name, linkTarget)
			}
			resolved := filepath.Clean(filepath.Join(filepath.Dir(target), linkTarget))
			if !isWithinDir(cleanDst, resolved) {
				return "", fmt.Errorf("rejected escaping symlink %q -> %q in archive", hdr.Name, linkTarget)
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return "", err
			}
			_ = os.Remove(target)
			if err := os.Symlink(linkTarget, target); err != nil {
				return "", err
			}
		}
	}

	// Drain any trailing bytes so the SHA-256 covers the entire file.
	_, _ = io.Copy(io.Discard, trReader)
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func safeJoinTarPath(baseDir, rawName string) (string, error) {
	if rawName == "" {
		return "", fmt.Errorf("empty tar entry path")
	}
	if strings.ContainsRune(rawName, '\x00') {
		return "", fmt.Errorf("invalid tar entry path %q", rawName)
	}
	slashed := strings.ReplaceAll(rawName, "\\", "/")
	if strings.HasPrefix(slashed, "/") {
		return "", fmt.Errorf("rejected absolute tar entry path %q", rawName)
	}
	cleaned := path.Clean(slashed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("rejected unsafe tar entry path %q", rawName)
	}
	joined := filepath.Join(baseDir, filepath.FromSlash(cleaned))
	if !isWithinDir(baseDir, joined) {
		return "", fmt.Errorf("rejected escaping tar entry path %q", rawName)
	}
	return joined, nil
}

func isWithinDir(baseDir, target string) bool {
	rel, err := filepath.Rel(baseDir, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
