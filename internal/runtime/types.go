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

	SourceExplicit   = "explicit"
	SourceCache      = "cache"
	SourceSystem     = "system"
	SourceDownloaded = "downloaded"

	DefaultMavenBaseURL = "https://repo1.maven.org/maven2"

	metaFileName = "meta.json"
)

var (
	ErrUnsupportedEngine   = errors.New("unsupported runtime engine")
	ErrUnsupportedVersion  = errors.New("unsupported runtime version")
	ErrUnsupportedPlatform = errors.New("unsupported runtime platform")
	ErrNotFound            = errors.New("runtime not found")
	ErrInvalidBinaryDir    = errors.New("invalid runtime binary directory")
)

// Spec describes the desired runtime and how to resolve it.
type Spec struct {
	Engine       string
	Version      string
	BinaryDir    string
	AutoDownload bool
	CacheDir     string
}

// Resolved describes a located or installed runtime binary set.
type Resolved struct {
	Engine      string    `json:"engine"`
	Version     string    `json:"version"`
	BinDir      string    `json:"bin_dir"`
	Source      string    `json:"source"`
	InstalledAt time.Time `json:"installed_at"`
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

// SupportedVersions returns the ordered list of supported major versions
// for the given engine (newest first).
func SupportedVersions(engine string) []string {
	switch normalizeEngine(engine) {
	case EnginePostgres:
		return []string{"18", "17", "16"}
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
