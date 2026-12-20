//go:build windows

package fsutil

// SyncDir is a no-op on Windows where directory handles do not support standard
// FlushFileBuffers semantics.
func SyncDir(string) error {
	return nil
}
