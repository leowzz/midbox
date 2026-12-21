package core

import (
	"context"
	"crypto/tls"
	"errors"
	"time"
)

var (
	// ErrStartupPaused indicates that an in-flight service startup (e.g. runtime download)
	// was intentionally paused by the user while preserving resumable state.
	ErrStartupPaused = errors.New("service startup paused")
	// ErrStartupCancelled indicates that an in-flight service startup was aborted by the user.
	ErrStartupCancelled = errors.New("service startup cancelled")
)

// ServiceState represents the lifecycle status of a middleware service.
type ServiceState string

const (
	StateStopped  ServiceState = "stopped"
	StateStarting ServiceState = "starting"
	StateRunning  ServiceState = "running"
	StateError    ServiceState = "error"
)

// OptionSpec documents a configurable option for a middleware plugin so the console UI can render controls cleanly.
type OptionSpec struct {
	Key                  string   `json:"key"`
	Label                string   `json:"label"`
	Type                 string   `json:"type"` // string | int | bool | select
	Default              any      `json:"default"`
	Choices              []string `json:"choices,omitempty"`
	Description          string   `json:"description,omitempty"`
	AffectsDataDir       bool     `json:"affects_data_dir,omitempty"`
	AutoSnapshotOnChange bool     `json:"auto_snapshot_on_change,omitempty"`
	OverrideOf           string   `json:"override_of,omitempty"`
	Advanced             bool     `json:"advanced,omitempty"`
}

// ServiceMeta describes static metadata for a registered middleware plugin.
type ServiceMeta struct {
	Type                        string       `json:"type"`
	DisplayName                 string       `json:"display_name"`
	Category                    string       `json:"category"` // cache | database | storage | queue | search | mail | observability | registry | graph | vector
	Engine                      string       `json:"engine"`   // e.g. "Memory + AOF", "Pebble + FS", "SQLite WAL"
	Protocol                    string       `json:"protocol"` // e.g. "RESP2", "S3 HTTP", "PG Wire"
	DefaultHost                 string       `json:"default_host"`
	DefaultPort                 int          `json:"default_port"`
	Description                 string       `json:"description"`
	Workbench                   string       `json:"workbench,omitempty"` // UI workbench key (e.g. "redis", "sql", "stream", "document")
	AutoIncrementPortOnConflict bool         `json:"auto_increment_port_on_conflict,omitempty"`
	ManagedRuntime              bool         `json:"managed_runtime,omitempty"` // true when engine manages downloadable native binaries
	Options                     []OptionSpec `json:"options,omitempty"`
}

// StartupProgress reports structured startup or runtime-provisioning progress
// (such as downloading, pausing, or extracting a managed native runtime).
type StartupProgress struct {
	Phase            string    `json:"phase"` // connecting | downloading | paused | extracting | initializing | error
	Message          string    `json:"message,omitempty"`
	URL              string    `json:"url,omitempty"`
	Version          string    `json:"version,omitempty"`
	DownloadedBytes  int64     `json:"downloaded_bytes"`
	TotalBytes       int64     `json:"total_bytes"`
	Percent          float64   `json:"percent"`
	SpeedBytesPerSec float64   `json:"speed_bytes_per_sec"`
	ETASeconds       int64     `json:"eta_seconds,omitempty"`
	Resumed          bool      `json:"resumed,omitempty"`
	CanPause         bool      `json:"can_pause,omitempty"`
	CanCancel        bool      `json:"can_cancel,omitempty"`
	CanResume        bool      `json:"can_resume,omitempty"`
	CanRetry         bool      `json:"can_retry,omitempty"`
	CacheDir         string    `json:"cache_dir,omitempty"`
	ImportCommand    string    `json:"import_command,omitempty"`
	Error            string    `json:"error,omitempty"`
	UpdatedAt        time.Time `json:"updated_at,omitempty"`
}

// ServiceMetrics reports live operational telemetry from a running middleware instance.
type ServiceMetrics struct {
	Connections   int64          `json:"connections"`
	TotalOps      int64          `json:"total_ops"`
	OpsPerSec     float64        `json:"ops_per_sec"`
	ErrorCount    int64          `json:"error_count"`
	StorageBytes  int64          `json:"storage_bytes"`
	ItemCount     int64          `json:"item_count"`
	MemoryBytes   int64          `json:"memory_bytes,omitempty"`
	CPUPercent    float64        `json:"cpu_percent,omitempty"`
	ProcessCount  int            `json:"process_count,omitempty"`
	UptimeSeconds int64          `json:"uptime_seconds"`
	Extra         map[string]any `json:"extra,omitempty"`
}

// ServiceSnapshot combines static metadata, runtime state, config, and live metrics for API/UI consumption.
type ServiceSnapshot struct {
	instanceID      string           // process-local identity, including starts still in progress
	Project         string           `json:"project"`
	Meta            ServiceMeta      `json:"meta"`
	Enabled         bool             `json:"enabled"`
	Host            string           `json:"host"`
	Port            int              `json:"port"`
	Options         map[string]any   `json:"options,omitempty"`
	DataDir         string           `json:"data_dir"`
	State           ServiceState     `json:"state"`
	LastError       string           `json:"last_error,omitempty"`
	StartedAt       *time.Time       `json:"started_at,omitempty"`
	Metrics         ServiceMetrics   `json:"metrics"`
	StartupProgress *StartupProgress `json:"startup_progress,omitempty"`
	Inspectable     bool             `json:"inspectable"`
}

// StartOptions contains the resolved launch settings passed to a middleware instance.
type StartOptions struct {
	Project   string
	Host      string
	Port      int
	DataDir   string
	Options   map[string]any
	TLSConfig *tls.Config
	Logger    *ServiceLogger
}

// Service is the minimal lifecycle contract every optional middleware implements.
type Service interface {
	Meta() ServiceMeta
	Start(ctx context.Context, opts StartOptions) error
	Stop(ctx context.Context) error
	Metrics() ServiceMetrics
}

// Inspector is an optional interface that services can implement to expose
// data browsing, command execution, or maintenance actions to the unified console.
type Inspector interface {
	Inspect(ctx context.Context, action string, params map[string]any) (any, error)
}

// OfflineInspector is an optional interface implemented by services that support
// specific read or maintenance inspect actions even when the service is stopped
// (e.g. runtime status, snapshot listing/deletion).
type OfflineInspector interface {
	InspectOffline(ctx context.Context, dataDir string, opts map[string]any, action string, params map[string]any) (any, error)
}

// ConfigChangePreparer is an optional hook implemented by services that need to
// snapshot or prepare state before a configuration update is applied.
type ConfigChangePreparer interface {
	PrepareConfigUpdate(ctx context.Context, dataDir string, prevOpts, nextOpts map[string]any) error
}

// StartupProgressProvider is an optional interface implemented by services that
// expose live startup/download progress (including paused resumable partial downloads).
type StartupProgressProvider interface {
	StartupProgress(dataDir string, opts map[string]any) *StartupProgress
}

// StartupCacheDiscarder is an optional interface implemented by services that can
// discard incomplete partial downloads or startup artifacts upon explicit cancellation.
type StartupCacheDiscarder interface {
	DiscardStartupCache(dataDir string, opts map[string]any) error
}

// ForkRequest describes a cross-namespace data fork operation for one service.
type ForkRequest struct {
	SrcDataDir   string
	SrcOpts      map[string]any
	SnapshotName string // optional; empty means fork live/active state
	DstDataDir   string
	DstOpts      map[string]any
}

// ForkResult summarizes the outcome of Forkable.ForkFrom for one service.
type ForkResult struct {
	CloneMode      string `json:"clone_mode,omitempty"`
	SourceSnapshot string `json:"source_snapshot,omitempty"`
	LocalSnapshot  string `json:"local_snapshot,omitempty"`
	SizeBytes      int64  `json:"size_bytes,omitempty"`
	Skipped        bool   `json:"skipped,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

// Forkable is an optional interface implemented by services capable of cloning
// a snapshot or active state into another namespace's data directory.
type Forkable interface {
	ForkFrom(ctx context.Context, req ForkRequest) (ForkResult, error)
}

// SnapshotMeta is a service-agnostic snapshot descriptor exposed by Snapshotable services.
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

// Snapshotable is an optional interface implemented by services that manage native
// snapshots (for example, quiesced CoW directory snapshots of a managed native process).
type Snapshotable interface {
	CreateSnapshot(ctx context.Context, dataDir string, opts map[string]any, name, desc string, overwrite bool) (*SnapshotMeta, error)
	ApplySnapshot(ctx context.Context, dataDir string, opts map[string]any, name string) (*SnapshotMeta, string, error)
	DeleteSnapshot(dataDir string, opts map[string]any, name string) error
	ListSnapshots(dataDir string, opts map[string]any) ([]SnapshotMeta, string, error)
}

// SnapshotArchiveInfo describes a native service snapshot directory for portable export/import.
type SnapshotArchiveInfo struct {
	SnapshotDir string            `json:"snapshot_dir,omitempty"`
	Engine      string            `json:"engine"`
	Version     string            `json:"version"`
	Extensions  []string          `json:"extensions,omitempty"`
	Extra       map[string]string `json:"extra,omitempty"`
}

// SnapshotArchiveProvider is an optional interface for services whose native snapshots
// can be exported into portable archives and imported with compatibility validation.
type SnapshotArchiveProvider interface {
	ResolveSnapshotArchive(dataDir string, opts map[string]any, name string) (*SnapshotArchiveInfo, error)
	ImportSnapshotArchive(ctx context.Context, dataDir string, opts map[string]any, name, srcDir string, info SnapshotArchiveInfo, overwrite bool) (*SnapshotMeta, error)
}

// CanaryHit describes a single occurrence of a canary token found in a service or file.
type CanaryHit struct {
	Canary   string `json:"canary"`
	Location string `json:"location"`
	Snippet  string `json:"snippet,omitempty"`
}

// CanaryScanner is an optional interface implemented by services that can scan their
// live logical contents (tables, keys, documents) for forbidden canary strings.
type CanaryScanner interface {
	ScanCanaries(ctx context.Context, canaries []string, limit int) ([]CanaryHit, error)
}

// StateDigestProvider is an optional interface implemented by services that expose a
// compact structural digest for world-snapshot diffs.
type StateDigestProvider interface {
	CaptureStateDigest(ctx context.Context) (map[string]any, error)
}

// Factory constructs a fresh instance of a middleware service.
type Factory func() Service
