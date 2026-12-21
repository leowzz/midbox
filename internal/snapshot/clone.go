package snapshot

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

// CloneDir recursively clones src into dst using filesystem CoW (APFS/reflink)
// when supported, transparently falling back to a pure-Go recursive copy.
func CloneDir(ctx context.Context, src, dst string) (string, error) {
	return cloneDir(ctx, src, dst)
}

func cloneDir(ctx context.Context, src, dst string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	src = filepath.Clean(src)
	dst = filepath.Clean(dst)

	info, err := os.Stat(src)
	if err != nil {
		return "", fmt.Errorf("stat source dir: %w", err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("source path %q is not a directory", src)
	}

	return cloneDirPlatform(ctx, src, dst)
}

type dirRestoreEntry struct {
	path    string
	perm    fs.FileMode
	modTime time.Time
}

// copyDirPureGo recursively copies src into dst (which must not yet exist),
// preserving regular files, symlinks, permissions, and modification times.
func copyDirPureGo(ctx context.Context, src, dst string) error {
	srcInfo, err := os.Stat(src)
	if err != nil {
		return fmt.Errorf("stat source dir: %w", err)
	}
	if !srcInfo.IsDir() {
		return fmt.Errorf("source path %q is not a directory", src)
	}

	rootPerm := srcInfo.Mode().Perm()
	if err := os.MkdirAll(dst, rootPerm|0o700); err != nil {
		return fmt.Errorf("create destination dir: %w", err)
	}

	dirsToRestore := []dirRestoreEntry{
		{path: dst, perm: rootPerm, modTime: srcInfo.ModTime()},
	}

	walkErr := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == src {
			return nil
		}

		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		targetPath := filepath.Join(dst, rel)

		info, err := d.Info()
		if err != nil {
			return err
		}
		mode := info.Mode()

		switch {
		case mode&os.ModeSymlink != 0:
			linkTarget, err := os.Readlink(path)
			if err != nil {
				return fmt.Errorf("read symlink %q: %w", path, err)
			}
			if err := os.Symlink(linkTarget, targetPath); err != nil {
				return fmt.Errorf("create symlink %q: %w", targetPath, err)
			}
			return nil

		case mode.IsDir():
			perm := mode.Perm()
			if err := os.Mkdir(targetPath, perm|0o700); err != nil {
				return fmt.Errorf("create dir %q: %w", targetPath, err)
			}
			dirsToRestore = append(dirsToRestore, dirRestoreEntry{
				path:    targetPath,
				perm:    perm,
				modTime: info.ModTime(),
			})
			return nil

		case mode.IsRegular():
			return copyRegularFile(path, targetPath, mode.Perm(), info.ModTime())

		case mode&(os.ModeSocket|os.ModeNamedPipe) != 0:
			// Transient runtime sockets/FIFOs are skipped during fallback copies.
			return nil

		default:
			return fmt.Errorf("unsupported file mode %v for %q", mode, path)
		}
	})
	if walkErr != nil {
		_ = removeAllForce(dst)
		return fmt.Errorf("copy directory: %w", walkErr)
	}

	// Restore exact directory permissions and mtimes bottom-up so read-only
	// directories do not block populating or adjusting their descendants.
	for i := len(dirsToRestore) - 1; i >= 0; i-- {
		entry := dirsToRestore[i]
		if err := os.Chmod(entry.path, entry.perm); err != nil {
			_ = removeAllForce(dst)
			return fmt.Errorf("restore dir permissions %q: %w", entry.path, err)
		}
		_ = fsutil.SyncDir(entry.path)
		_ = os.Chtimes(entry.path, entry.modTime, entry.modTime)
	}

	return nil
}

func copyRegularFile(src, dst string, perm fs.FileMode, modTime time.Time) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open source file %q: %w", src, err)
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm|0o200)
	if err != nil {
		return fmt.Errorf("create destination file %q: %w", dst, err)
	}

	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return fmt.Errorf("copy file %q: %w", src, err)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return fmt.Errorf("sync destination file %q: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("close destination file %q: %w", dst, err)
	}
	if err := os.Chmod(dst, perm); err != nil {
		return fmt.Errorf("chmod destination file %q: %w", dst, err)
	}
	_ = os.Chtimes(dst, modTime, modTime)
	return nil
}

// removeAllForce removes path even if it contains read-only subdirectories.
func removeAllForce(path string) error {
	err := os.RemoveAll(path)
	if err == nil {
		return nil
	}
	_ = filepath.WalkDir(path, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
	return os.RemoveAll(path)
}
