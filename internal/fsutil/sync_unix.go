//go:build !windows

package fsutil

import "os"

// SyncDir flushes directory metadata entries to stable storage on Unix systems.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
