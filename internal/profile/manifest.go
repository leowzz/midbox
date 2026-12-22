package profile

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Manifest represents a declarative MidBox workspace profile file (midbox.yaml / midbox.profile.json).
type Manifest struct {
	Namespace   string                        `json:"namespace,omitempty"`
	Description string                        `json:"description,omitempty"`
	Services    map[string]ServiceProfileSpec `json:"services,omitempty"`
	Mounts      map[string]string             `json:"mounts,omitempty"`
	Init        []string                      `json:"init,omitempty"`
	Snapshot    string                        `json:"snapshot,omitempty"`
	Profiles    map[string]ProfileSpec        `json:"profiles,omitempty"`
}

// ProfileSpec declares one named environment profile.
type ProfileSpec struct {
	Namespace   string                        `json:"namespace,omitempty"`
	Description string                        `json:"description,omitempty"`
	Services    map[string]ServiceProfileSpec `json:"services,omitempty"`
	Mounts      map[string]string             `json:"mounts,omitempty"`
	Init        []string                      `json:"init,omitempty"`
	Snapshot    string                        `json:"snapshot,omitempty"`
}

// ServiceProfileSpec declares desired configuration for a single middleware service.
type ServiceProfileSpec struct {
	Enabled    *bool          `json:"enabled,omitempty"`
	Host       string         `json:"host,omitempty"`
	Port       int            `json:"port,omitempty"`
	Options    map[string]any `json:"options,omitempty"`
	Extensions []string       `json:"extensions,omitempty"`
}

// IsEnabled reports whether the service should be enabled (defaults to true when omitted).
func (s ServiceProfileSpec) IsEnabled() bool {
	if s.Enabled == nil {
		return true
	}
	return *s.Enabled
}

// DiscoverManifest searches workDir for a declarative MidBox profile manifest.
func DiscoverManifest(workDir string) string {
	for _, name := range []string{"midbox.yaml", "midbox.yml", "midbox.profile.json"} {
		cand := filepath.Join(workDir, name)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	return ""
}

// LoadManifest reads and validates a declarative MidBox profile manifest from path.
func LoadManifest(path string) (*Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", path, err)
	}
	parsed, err := ParseYAMLToMap(raw)
	if err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", path, err)
	}
	normalized, err := json.Marshal(parsed)
	if err != nil {
		return nil, fmt.Errorf("normalize manifest %s: %w", path, err)
	}
	var m Manifest
	if err := json.Unmarshal(normalized, &m); err != nil {
		return nil, fmt.Errorf("decode manifest %s: %w", path, err)
	}
	return &m, nil
}

// ResolveProfile selects either the named profile or the manifest's default profile.
func ResolveProfile(m *Manifest, name string) (string, *ProfileSpec, error) {
	if m == nil {
		return "", nil, fmt.Errorf("manifest is nil")
	}
	reqName := strings.TrimSpace(name)

	if reqName != "" {
		if len(m.Profiles) > 0 {
			if p, ok := m.Profiles[reqName]; ok {
				cp := p
				return reqName, &cp, nil
			}
			names := sortedProfileNames(m.Profiles)
			return "", nil, fmt.Errorf("profile %q not found (available: %s)", reqName, strings.Join(names, ", "))
		}
		if reqName == "default" {
			return "default", topLevelAsProfile(m), nil
		}
		return "", nil, fmt.Errorf("profile %q not found (manifest has no 'profiles' section)", reqName)
	}

	// No explicit profile name: prefer top-level services if declared, else "default", else single profile.
	if len(m.Services) > 0 || len(m.Mounts) > 0 || len(m.Init) > 0 || m.Snapshot != "" {
		return "default", topLevelAsProfile(m), nil
	}
	if p, ok := m.Profiles["default"]; ok {
		cp := p
		return "default", &cp, nil
	}
	if len(m.Profiles) == 1 {
		for k, v := range m.Profiles {
			cp := v
			return k, &cp, nil
		}
	}
	if len(m.Profiles) > 1 {
		names := sortedProfileNames(m.Profiles)
		return "", nil, fmt.Errorf("multiple profiles defined (%s); pass --profile <name>", strings.Join(names, ", "))
	}
	return "default", &ProfileSpec{}, nil
}

func topLevelAsProfile(m *Manifest) *ProfileSpec {
	return &ProfileSpec{
		Namespace:   m.Namespace,
		Description: m.Description,
		Services:    m.Services,
		Mounts:      m.Mounts,
		Init:        m.Init,
		Snapshot:    m.Snapshot,
	}
}

func sortedProfileNames(profiles map[string]ProfileSpec) []string {
	out := make([]string, 0, len(profiles))
	for k := range profiles {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
