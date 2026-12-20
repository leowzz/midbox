package fsutil

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// AtomicWriteFile writes data to a temporary file in the same directory, syncs
// the file to disk, atomically renames it to path, and syncs the parent
// directory so the entry survives abrupt power loss.
func AtomicWriteFile(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create parent dir: %w", err)
	}
	base := filepath.Base(path)
	tmp, err := os.CreateTemp(dir, "."+base+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp file: %w", err)
	}
	cleanup = false
	_ = SyncDir(dir)
	return nil
}

// WriteJSONAtomic marshals v as indented JSON with a trailing newline and
// commits it via AtomicWriteFile.
func WriteJSONAtomic(path string, v any, perm os.FileMode) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	raw = append(raw, '\n')
	return AtomicWriteFile(path, raw, perm)
}

// RemoveStaleTempFiles removes leftover temporary files in dir matching any of
// the supplied prefixes or suffixes. Errors are ignored so startup cleanup is
// best-effort.
func RemoveStaleTempFiles(dir string, prefixes, suffixes []string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		matched := false
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(name, p) {
				matched = true
				break
			}
		}
		if !matched {
			for _, s := range suffixes {
				if s != "" && strings.HasSuffix(name, s) {
					matched = true
					break
				}
			}
		}
		if matched {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
}
