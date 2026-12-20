package config

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// ServiceConfig describes the runtime configuration for one middleware instance in a namespace.
type ServiceConfig struct {
	Enabled bool           `json:"enabled"`
	Host    string         `json:"host,omitempty"`
	Port    int            `json:"port"`
	Options map[string]any `json:"options,omitempty"`
}

// ProjectConfig isolates middleware configurations and data directories per namespace (workspace).
type ProjectConfig struct {
	Name        string                   `json:"name"`
	Description string                   `json:"description,omitempty"`
	Services    map[string]ServiceConfig `json:"services"`
}

// Config is the in-memory aggregated configuration across the root index (midbox.json)
// and per-namespace files (<namespaces_dir>/<ns>.json).
type Config struct {
	ConsoleAddr   string                   `json:"console_addr"`
	DataDir       string                   `json:"data_dir"`
	NamespacesDir string                   `json:"namespaces_dir,omitempty"`
	ActiveProject string                   `json:"active_project"`
	TLSCert       string                   `json:"tls_cert,omitempty"`
	TLSKey        string                   `json:"tls_key,omitempty"`
	Projects      map[string]ProjectConfig `json:"projects"`
}

// rootConfigFile is the lean schema written to midbox.json; per-namespace definitions
// live in <namespaces_dir>/<name>.json. Legacy inline "projects" are still accepted on read
// and automatically migrated on load.
type rootConfigFile struct {
	ConsoleAddr   string                   `json:"console_addr"`
	DataDir       string                   `json:"data_dir"`
	NamespacesDir string                   `json:"namespaces_dir,omitempty"`
	ActiveProject string                   `json:"active_project"`
	TLSCert       string                   `json:"tls_cert,omitempty"`
	TLSKey        string                   `json:"tls_key,omitempty"`
	Projects      map[string]ProjectConfig `json:"projects,omitempty"`
}

// Manager provides thread-safe access and atomic persistence for root and per-namespace configs.
type Manager struct {
	mu          sync.RWMutex
	path        string
	cfg         Config
	generations map[string]string
}

// ProjectGeneration identifies one lifetime of a namespace in this process.
// Tokens are allocated lazily and never become part of the workspace files.
func (m *Manager) ProjectGeneration(name string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.cfg.Projects[name]; !ok {
		return "", false
	}
	if m.generations == nil {
		m.generations = make(map[string]string)
	}
	if m.generations[name] == "" {
		var id [16]byte
		rand.Read(id[:])
		m.generations[name] = hex.EncodeToString(id[:])
	}
	return m.generations[name], true
}

// DefaultConsoleAddr is MidBox's dedicated default control plane and web console address.
// Uses port 20480 instead of 8080 to avoid colliding with common local app servers.
const DefaultConsoleAddr = "127.0.0.1:20480"

// DefaultStateDirName is the dedicated directory created under the working directory
// to keep MidBox's root config, per-namespace configs, data, logs, and PID file together.
const DefaultStateDirName = ".midbox"

// DefaultConfigFileName is the root index config filename inside the state directory.
const DefaultConfigFileName = "midbox.json"

// DefaultConfigPath resolves the default root config file path under workDir:
//  1. <workDir>/.midbox/midbox.json if it already exists;
//  2. <workDir>/midbox.json if a legacy root config exists (backward compatibility);
//  3. <workDir>/.midbox/midbox.json for new workspaces.
func DefaultConfigPath(workDir string) string {
	modern := filepath.Join(workDir, DefaultStateDirName, DefaultConfigFileName)
	if _, err := os.Stat(modern); err == nil {
		return modern
	}
	legacy := filepath.Join(workDir, DefaultConfigFileName)
	if _, err := os.Stat(legacy); err == nil {
		return legacy
	}
	return modern
}

// DefaultConfig creates a sensible baseline configuration.
func DefaultConfig(baseDir string) Config {
	dataDir := filepath.Join(baseDir, "data")
	nsDir := filepath.Join(baseDir, "namespaces")
	return Config{
		ConsoleAddr:   DefaultConsoleAddr,
		DataDir:       dataDir,
		NamespacesDir: nsDir,
		ActiveProject: "default",
		Projects: map[string]ProjectConfig{
			"default": {
				Name:        "default",
				Description: "Default local development namespace",
				Services: map[string]ServiceConfig{
					"redis": {
						Enabled: true,
						Host:    "127.0.0.1",
						Port:    6379,
						Options: map[string]any{
							"aof":       true,
							"fsync":     "everysec",
							"databases": 16,
						},
					},
				},
			},
		},
	}
}

// Load reads root config from path plus all per-namespace files in namespaces_dir,
// automatically migrating legacy inline "projects" into individual namespace JSON files.
func Load(path string) (*Manager, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	baseDir := filepath.Dir(absPath)

	m := &Manager{path: absPath}
	data, err := os.ReadFile(absPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read config %s: %w", absPath, err)
		}
		m.cfg = DefaultConfig(baseDir)
		// If namespace files already exist next to a missing root file, load them too.
		_ = m.loadNamespacesLocked(m.cfg.NamespacesDir)
		m.normalizeLocked(baseDir)
		if err := m.saveLocked(); err != nil {
			return nil, err
		}
		return m, nil
	}

	var root rootConfigFile
	if err := json.Unmarshal(data, &root); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", absPath, err)
	}

	m.cfg = Config{
		ConsoleAddr:   root.ConsoleAddr,
		DataDir:       root.DataDir,
		NamespacesDir: root.NamespacesDir,
		ActiveProject: root.ActiveProject,
		TLSCert:       root.TLSCert,
		TLSKey:        root.TLSKey,
		Projects:      make(map[string]ProjectConfig),
	}

	nsDir := m.resolveNamespacesDirLocked(baseDir)
	m.cfg.NamespacesDir = nsDir

	// 1. Load per-namespace files from namespaces_dir (authoritative).
	if err := m.loadNamespacesLocked(nsDir); err != nil {
		return nil, err
	}

	// 2. Migrate any legacy inline projects from midbox.json that are not yet split out.
	migrated := false
	for k, p := range root.Projects {
		name := p.Name
		if name == "" {
			name = k
		}
		if _, exists := m.cfg.Projects[name]; !exists {
			p.Name = name
			m.cfg.Projects[name] = p
			migrated = true
		}
	}
	if len(root.Projects) > 0 {
		migrated = true
	}

	hadZero := len(m.cfg.Projects) == 0
	m.normalizeLocked(baseDir)
	if migrated || hadZero {
		if err := m.saveLocked(); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func (m *Manager) resolveNamespacesDirLocked(baseDir string) string {
	dir := strings.TrimSpace(m.cfg.NamespacesDir)
	if dir == "" {
		return filepath.Join(baseDir, "namespaces")
	}
	if !filepath.IsAbs(dir) {
		return filepath.Join(baseDir, dir)
	}
	return filepath.Clean(dir)
}

func (m *Manager) loadNamespacesLocked(nsDir string) error {
	entries, err := os.ReadDir(nsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read namespaces dir %s: %w", nsDir, err)
	}
	if m.cfg.Projects == nil {
		m.cfg.Projects = make(map[string]ProjectConfig)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		stem := strings.TrimSuffix(entry.Name(), ".json")
		if stem == "" || strings.HasPrefix(stem, ".") {
			continue
		}
		fullPath := filepath.Join(nsDir, entry.Name())
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return fmt.Errorf("read namespace config %s: %w", fullPath, err)
		}
		var proj ProjectConfig
		if err := json.Unmarshal(raw, &proj); err != nil {
			return fmt.Errorf("parse namespace config %s: %w", fullPath, err)
		}
		if proj.Name == "" {
			proj.Name = stem
		}
		if proj.Services == nil {
			proj.Services = make(map[string]ServiceConfig)
		}
		m.cfg.Projects[proj.Name] = proj
	}
	return nil
}

func (m *Manager) normalizeLocked(baseDir string) {
	if m.cfg.ConsoleAddr == "" {
		m.cfg.ConsoleAddr = DefaultConsoleAddr
	}
	dataDir := strings.TrimSpace(m.cfg.DataDir)
	if dataDir == "" {
		m.cfg.DataDir = filepath.Join(baseDir, "data")
	} else if !filepath.IsAbs(dataDir) {
		m.cfg.DataDir = filepath.Join(baseDir, dataDir)
	} else {
		m.cfg.DataDir = filepath.Clean(dataDir)
	}
	m.cfg.NamespacesDir = m.resolveNamespacesDirLocked(baseDir)
	if m.cfg.Projects == nil {
		m.cfg.Projects = make(map[string]ProjectConfig)
	}
	if len(m.cfg.Projects) == 0 {
		def := DefaultConfig(baseDir)
		m.cfg.Projects = def.Projects
	}
	if m.cfg.ActiveProject == "" {
		m.cfg.ActiveProject = "default"
	}
	if _, ok := m.cfg.Projects[m.cfg.ActiveProject]; !ok {
		names := make([]string, 0, len(m.cfg.Projects))
		for k := range m.cfg.Projects {
			names = append(names, k)
		}
		sort.Strings(names)
		m.cfg.ActiveProject = names[0]
	}
	for k, p := range m.cfg.Projects {
		if p.Name == "" {
			p.Name = k
		}
		if p.Services == nil {
			p.Services = make(map[string]ServiceConfig)
		}
		m.cfg.Projects[k] = p
	}
}

// Path returns the backing root config file path (midbox.json).
func (m *Manager) Path() string {
	return m.path
}

// NamespacesDir returns the directory storing per-namespace JSON config files.
func (m *Manager) NamespacesDir() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg.NamespacesDir
}

// NamespacePath returns the standalone config file path for the given namespace.
func (m *Manager) NamespacePath(name string) string {
	m.mu.RLock()
	dir := m.cfg.NamespacesDir
	m.mu.RUnlock()
	return filepath.Join(dir, name+".json")
}

// Snapshot returns a deep copy of the current configuration.
func (m *Manager) Snapshot() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneConfig(m.cfg)
}

// Update mutates the config atomically and persists root + per-namespace JSON files to disk.
func (m *Manager) Update(fn func(cfg *Config) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	prevNames := make(map[string]struct{}, len(m.cfg.Projects))
	for name := range m.cfg.Projects {
		prevNames[name] = struct{}{}
	}

	next := cloneConfig(m.cfg)
	if err := fn(&next); err != nil {
		return err
	}
	m.cfg = next
	for name := range m.generations {
		if _, ok := next.Projects[name]; !ok {
			delete(m.generations, name)
		}
	}
	m.normalizeLocked(filepath.Dir(m.path))
	if err := m.saveLocked(); err != nil {
		return err
	}

	// Remove config files for deleted namespaces.
	for name := range prevNames {
		if _, stillExists := m.cfg.Projects[name]; !stillExists {
			_ = os.Remove(filepath.Join(m.cfg.NamespacesDir, name+".json"))
		}
	}
	return nil
}

func (m *Manager) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(m.path), 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	if err := os.MkdirAll(m.cfg.NamespacesDir, 0o755); err != nil {
		return fmt.Errorf("create namespaces dir: %w", err)
	}

	// Write each namespace to its own atomic JSON file.
	for name, proj := range m.cfg.Projects {
		proj.Name = name
		nsPath := filepath.Join(m.cfg.NamespacesDir, name+".json")
		if err := writeJSONAtomic(nsPath, proj); err != nil {
			return fmt.Errorf("write namespace config %s: %w", nsPath, err)
		}
	}

	// Write lean root index file without duplicating inline projects.
	root := rootConfigFile{
		ConsoleAddr:   m.cfg.ConsoleAddr,
		DataDir:       m.cfg.DataDir,
		NamespacesDir: m.cfg.NamespacesDir,
		ActiveProject: m.cfg.ActiveProject,
		TLSCert:       m.cfg.TLSCert,
		TLSKey:        m.cfg.TLSKey,
	}
	if err := writeJSONAtomic(m.path, root); err != nil {
		return fmt.Errorf("write root config %s: %w", m.path, err)
	}
	return nil
}

func writeJSONAtomic(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	raw = append(raw, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename temp file: %w", err)
	}
	return nil
}

func cloneConfig(src Config) Config {
	raw, _ := json.Marshal(src)
	var dst Config
	_ = json.Unmarshal(raw, &dst)
	return dst
}
