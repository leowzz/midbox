package core

import (
	"context"
	"crypto/tls"
	"time"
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
	Options                     []OptionSpec `json:"options,omitempty"`
}

// ServiceMetrics reports live operational telemetry from a running middleware instance.
type ServiceMetrics struct {
	Connections   int64          `json:"connections"`
	TotalOps      int64          `json:"total_ops"`
	OpsPerSec     float64        `json:"ops_per_sec"`
	ErrorCount    int64          `json:"error_count"`
	StorageBytes  int64          `json:"storage_bytes"`
	ItemCount     int64          `json:"item_count"`
	UptimeSeconds int64          `json:"uptime_seconds"`
	Extra         map[string]any `json:"extra,omitempty"`
}

// ServiceSnapshot combines static metadata, runtime state, config, and live metrics for API/UI consumption.
type ServiceSnapshot struct {
	Project     string         `json:"project"`
	Meta        ServiceMeta    `json:"meta"`
	Enabled     bool           `json:"enabled"`
	Host        string         `json:"host"`
	Port        int            `json:"port"`
	Options     map[string]any `json:"options,omitempty"`
	DataDir     string         `json:"data_dir"`
	State       ServiceState   `json:"state"`
	LastError   string         `json:"last_error,omitempty"`
	StartedAt   *time.Time     `json:"started_at,omitempty"`
	Metrics     ServiceMetrics `json:"metrics"`
	Inspectable bool           `json:"inspectable"`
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

// Factory constructs a fresh instance of a middleware service.
type Factory func() Service
