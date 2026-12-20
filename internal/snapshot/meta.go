package snapshot

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/leo/midbox/internal/fsutil"
)

const metaFileName = "meta.json"

type metaStore struct {
	ActiveSnapshot string                  `json:"active_snapshot,omitempty"`
	Snapshots      map[string]SnapshotMeta `json:"snapshots"`
}

func newMetaStore() *metaStore {
	return &metaStore{
		Snapshots: make(map[string]SnapshotMeta),
	}
}

func (m *Manager) metaPath() string {
	return filepath.Join(m.SnapshotsDir(), metaFileName)
}

func (m *Manager) loadMeta() (*metaStore, error) {
	m.metaMu.RLock()
	defer m.metaMu.RUnlock()

	data, err := os.ReadFile(m.metaPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return newMetaStore(), nil
		}
		return nil, fmt.Errorf("read snapshot metadata: %w", err)
	}

	store := newMetaStore()
	if len(data) == 0 {
		return store, nil
	}
	if err := json.Unmarshal(data, store); err != nil {
		return nil, fmt.Errorf("parse snapshot metadata: %w", err)
	}
	if store.Snapshots == nil {
		store.Snapshots = make(map[string]SnapshotMeta)
	}
	return store, nil
}

func (m *Manager) saveMeta(store *metaStore) error {
	m.metaMu.Lock()
	defer m.metaMu.Unlock()

	snapDir := m.SnapshotsDir()
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return fmt.Errorf("create snapshots dir: %w", err)
	}

	// Normalize persisted entries: Active is computed dynamically from ActiveSnapshot.
	clean := &metaStore{
		ActiveSnapshot: store.ActiveSnapshot,
		Snapshots:      make(map[string]SnapshotMeta, len(store.Snapshots)),
	}
	for k, v := range store.Snapshots {
		v.Active = false
		clean.Snapshots[k] = v
	}

	data, err := json.MarshalIndent(clean, "", "  ")
	if err != nil {
		return fmt.Errorf("encode snapshot metadata: %w", err)
	}
	data = append(data, '\n')

	if err := fsutil.AtomicWriteFile(m.metaPath(), data, 0o644); err != nil {
		return fmt.Errorf("commit metadata file: %w", err)
	}
	return nil
}

// dirSizeBytes computes the logical byte size of all regular files within root.
// Symlinks are not followed.
func dirSizeBytes(root string) (int64, error) {
	var total int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type().IsRegular() {
			info, err := d.Info()
			if err != nil {
				return err
			}
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("compute directory size: %w", err)
	}
	return total, nil
}
