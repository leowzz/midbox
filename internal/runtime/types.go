package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	EnginePostgres = "postgres"
	EngineMySQL    = "mysql"
	EngineLiveKit  = "livekit"

	SourceExplicit   = "explicit"
	SourceCache      = "cache"
	SourceSystem     = "system"
	SourceDownloaded = "downloaded"

	DefaultRuntimeBaseURL = "https://github.com/theseus-rs/postgresql-binaries/releases/download"

	metaFileName = "meta.json"
)

var (
	ErrUnsupportedEngine   = errors.New("unsupported runtime engine")
	ErrUnsupportedVersion  = errors.New("unsupported runtime version")
	ErrUnsupportedPlatform = errors.New("unsupported runtime platform")
	ErrNotFound            = errors.New("runtime not found")
	ErrInvalidBinaryDir    = errors.New("invalid runtime binary directory")
	ErrMissingExtensions   = errors.New("required runtime extensions not available")
)

// DownloadPhase represents the current stage of a managed runtime installation.
type DownloadPhase string

const (
	PhaseConnecting  DownloadPhase = "connecting"
	PhaseDownloading DownloadPhase = "downloading"
	PhasePaused      DownloadPhase = "paused"
	PhaseExtracting  DownloadPhase = "extracting"
	PhaseDone        DownloadPhase = "done"
	PhaseError       DownloadPhase = "error"
)

// ProgressEvent reports real-time download and installation progress for a runtime.
type ProgressEvent struct {
	Engine           string        `json:"engine"`
	Version          string        `json:"version"`
	FullVersion      string        `json:"full_version,omitempty"`
	Phase            DownloadPhase `json:"phase"`
	URL              string        `json:"url,omitempty"`
	DownloadedBytes  int64         `json:"downloaded_bytes"`
	TotalBytes       int64         `json:"total_bytes"`
	Percent          float64       `json:"percent"`
	SpeedBytesPerSec float64       `json:"speed_bytes_per_sec"`
	ETASeconds       int64         `json:"eta_seconds,omitempty"`
	Resumed          bool          `json:"resumed,omitempty"`
	CanResume        bool          `json:"can_resume,omitempty"`
	Error            string        `json:"error,omitempty"`
	UpdatedAt        time.Time     `json:"updated_at"`
}

// PartialInfo describes an incomplete, resumable runtime archive persisted on disk.
type PartialInfo struct {
	Engine          string    `json:"engine"`
	MajorVersion    string    `json:"major_version"`
	FullVersion     string    `json:"full_version,omitempty"`
	Platform        string    `json:"platform"`
	URL             string    `json:"url"`
	DownloadedBytes int64     `json:"downloaded_bytes"`
	TotalBytes      int64     `json:"total_bytes"`
	Percent         float64   `json:"percent"`
	Resumable       bool      `json:"resumable"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// Spec describes the desired runtime and how to resolve it.
type Spec struct {
	Engine             string
	Version            string
	BinaryDir          string
	DownloadURL        string
	AutoDownload       bool
	CacheDir           string
	RequiredExtensions []string
	OnProgress         func(ProgressEvent)
}

// Resolved describes a located or installed runtime binary set.
type Resolved struct {
	Engine          string    `json:"engine"`
	Version         string    `json:"version"`
	BinDir          string    `json:"bin_dir"`
	Source          string    `json:"source"`
	ShareDir        string    `json:"share_dir,omitempty"`
	LibDir          string    `json:"lib_dir,omitempty"`
	OverlayShareDir string    `json:"overlay_share_dir,omitempty"`
	OverlayLibDir   string    `json:"overlay_lib_dir,omitempty"`
	Extensions      []string  `json:"extensions,omitempty"`
	InstalledAt     time.Time `json:"installed_at"`
}

type installMeta struct {
	Engine       string    `json:"engine"`
	Version      string    `json:"version"`
	MajorVersion string    `json:"major_version"`
	Platform     string    `json:"platform"`
	SourceURL    string    `json:"source_url,omitempty"`
	InstalledAt  time.Time `json:"installed_at"`
}

// DefaultCacheDir returns the base directory for cached runtimes.
// It honors MIDBOX_RUNTIME_DIR and defaults to ~/.midbox/runtimes.
func DefaultCacheDir() string {
	if envDir := strings.TrimSpace(os.Getenv("MIDBOX_RUNTIME_DIR")); envDir != "" {
		return filepath.Clean(envDir)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return filepath.Join(os.TempDir(), "midbox-runtimes")
	}
	return filepath.Join(home, ".midbox", "runtimes")
}

// SupportedEngines returns all managed native runtime engine names.
func SupportedEngines() []string {
	return []string{EnginePostgres, EngineMySQL, EngineLiveKit}
}

// SupportedVersions returns the ordered list of supported major versions
// for the given engine (newest first).
func SupportedVersions(engine string) []string {
	switch normalizeEngine(engine) {
	case EnginePostgres:
		return []string{"18", "17", "16"}
	case EngineMySQL:
		return []string{"8.4", "8.0", "5.7"}
	case EngineLiveKit:
		return []string{"1"}
	default:
		return nil
	}
}

func normalizeEngine(engine string) string {
	return strings.ToLower(strings.TrimSpace(engine))
}

func validateEngine(engine string) (string, error) {
	norm := normalizeEngine(engine)
	if norm == "" {
		return "", fmt.Errorf("%w: empty engine", ErrUnsupportedEngine)
	}
	if len(SupportedVersions(norm)) == 0 {
		return "", fmt.Errorf("%w: %q", ErrUnsupportedEngine, engine)
	}
	return norm, nil
}

// parseMajorVersion extracts the leading numeric major version from a version
// string such as "18", "18.7", "18.7.0", "18beta1", or "17.4-beta1".
func parseMajorVersion(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", nil
	}
	// Reject path separators or traversal characters early.
	if strings.ContainsAny(v, `/\`) || strings.Contains(v, "..") {
		return "", fmt.Errorf("%w: %q", ErrUnsupportedVersion, raw)
	}
	i := 0
	for i < len(v) && v[i] >= '0' && v[i] <= '9' {
		i++
	}
	major := v[:i]
	if major == "" {
		return "", fmt.Errorf("%w: %q", ErrUnsupportedVersion, raw)
	}
	if i < len(v) {
		rest := strings.ToLower(v[i:])
		sep := rest[0]
		validPrerelease := strings.HasPrefix(rest, "alpha") ||
			strings.HasPrefix(rest, "beta") ||
			strings.HasPrefix(rest, "rc") ||
			strings.HasPrefix(rest, "devel")
		if sep != '.' && sep != '-' && sep != '_' && !validPrerelease {
			return "", fmt.Errorf("%w: %q", ErrUnsupportedVersion, raw)
		}
	}
	n, err := strconv.Atoi(major)
	if err != nil || n <= 0 {
		return "", fmt.Errorf("%w: %q", ErrUnsupportedVersion, raw)
	}
	return strconv.Itoa(n), nil
}

func binaryName(name, goos string) string {
	if goos == "windows" {
		return name + ".exe"
	}
	return name
}
