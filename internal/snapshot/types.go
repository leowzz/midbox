package snapshot

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

const (
	// CloneModeCoW indicates the snapshot was created using filesystem Copy-on-Write cloning.
	CloneModeCoW = "cow"
	// CloneModeCopy indicates the snapshot was created using pure-Go recursive file copying.
	CloneModeCopy = "copy"
	// BackupSnapshotName is the internal snapshot name used when Apply runs with KeepBackup.
	BackupSnapshotName = "_last"
)

var (
	// ErrInvalidName is returned when a snapshot name fails validation.
	ErrInvalidName = errors.New("invalid snapshot name")
	// ErrSnapshotNotFound is returned when the requested snapshot does not exist.
	ErrSnapshotNotFound = errors.New("snapshot not found")
	// ErrSnapshotExists is returned when creating a snapshot that already exists without Overwrite.
	ErrSnapshotExists = errors.New("snapshot already exists")
	// ErrEmptyDataDir is returned when the manager was initialized without a service data directory.
	ErrEmptyDataDir = errors.New("service data directory is empty")
)

var validUserSnapshotName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// QuiesceHooks allow a service to quiesce (e.g., stop or flush) before snapshot I/O
// and resume afterwards.
type QuiesceHooks struct {
	Before func(ctx context.Context) error
	After  func(ctx context.Context) error
}

// SnapshotMeta describes a persisted directory snapshot.
type SnapshotMeta struct {
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Engine      string    `json:"engine,omitempty"`
	Version     string    `json:"version,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	SizeBytes   int64     `json:"size_bytes"`
	CloneMode   string    `json:"clone_mode"`
	System      bool      `json:"system,omitempty"`
	Active      bool      `json:"active,omitempty"`
}

// CreateOptions configures Manager.Create.
type CreateOptions struct {
	Description string
	Engine      string
	Version     string
	System      bool
	Overwrite   bool
	Hooks       QuiesceHooks
}

// ApplyOptions configures Manager.Apply.
type ApplyOptions struct {
	KeepBackup bool
	Hooks      QuiesceHooks
}

func validateCreateName(name string) error {
	if !validUserSnapshotName.MatchString(name) {
		return fmt.Errorf("%w: %q (must match ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$)", ErrInvalidName, name)
	}
	return nil
}

func validateLookupName(name string) error {
	if name == BackupSnapshotName || validUserSnapshotName.MatchString(name) {
		return nil
	}
	return fmt.Errorf("%w: %q", ErrInvalidName, name)
}
