package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// ServiceConfig describes the runtime configuration for one middleware instance in a project.
type ServiceConfig struct {
	Enabled bool           `json:"enabled"`
	Host    string         `json:"host,omitempty"`
	Port    int            `json:"port"`
	Options map[string]any `json:"options,omitempty"`
}

// ProjectConfig isolates middleware configurations and data directories per workspace.
type ProjectConfig struct {
	Name        string                   `json:"name"`
	Description string                   `json:"description,omitempty"`
	Services    map[string]ServiceConfig `json:"services"`
}

// Config is the root configuration persisted to midbox.json.
type Config struct {
	ConsoleAddr   string                   `json:"console_addr"`
	DataDir       string                   `json:"data_dir"`
	ActiveProject string                   `json:"active_project"`
	Projects      map[string]ProjectConfig `json:"projects"`
}

// Manager provides thread-safe access and atomic persistence for Config.
type Manager struct {
	mu   sync.RWMutex
	path string
	cfg  Config
}

// DefaultConfig creates a sensible baseline configuration.
func DefaultConfig(baseDir string) Config {
	dataDir := filepath.Join(baseDir, "data")
	return Config{
		ConsoleAddr:   "127.0.0.1:8080",
		DataDir:       dataDir,
		ActiveProject: "default",
		Projects: map[string]ProjectConfig{
			"default": {
				Name:        "default",
				Description: "Default local development environment",
				Services: map[string]ServiceConfig{
					"redis": {
						Enabled: true,
						Host:    "127.0.0.1",
						Port:    6379,
						Options: map[string]any{
							"aof":       true,
							"fsync":     "everysec",
							"databases": 16,
							"password":  "",
						},
					},
				},
			},
		},
	}
}

// Load reads config from path, creating a default file if it does not exist.
func Load(path string) (*Manager, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}

	m := &Manager{path: absPath}
	data, err := os.ReadFile(absPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read config %s: %w", absPath, err)
		}
		m.cfg = DefaultConfig(filepath.Dir(absPath))
		if err := m.saveLocked(); err != nil {
			return nil, err
		}
		return m, nil
	}

	if err := json.Unmarshal(data, &m.cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", absPath, err)
	}
	m.normalizeLocked(filepath.Dir(absPath))
	return m, nil
}

func (m *Manager) normalizeLocked(baseDir string) {
	if m.cfg.ConsoleAddr == "" {
		m.cfg.ConsoleAddr = "127.0.0.1:8080"
	}
	if m.cfg.DataDir == "" {
		m.cfg.DataDir = filepath.Join(baseDir, "data")
	}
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
		for k := range m.cfg.Projects {
			m.cfg.ActiveProject = k
			break
		}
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

// Path returns the backing config file path.
func (m *Manager) Path() string {
	return m.path
}

// Snapshot returns a deep copy of the current configuration.
func (m *Manager) Snapshot() Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneConfig(m.cfg)
}

// Update mutates the config atomically and persists it to disk.
func (m *Manager) Update(fn func(cfg *Config) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	next := cloneConfig(m.cfg)
	if err := fn(&next); err != nil {
		return err
	}
	m.cfg = next
	m.normalizeLocked(filepath.Dir(m.path))
	return m.saveLocked()
}

func (m *Manager) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(m.path), 0o755); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	raw, err := json.MarshalIndent(m.cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	raw = append(raw, '\n')
	tmp := m.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := os.Rename(tmp, m.path); err != nil {
		return fmt.Errorf("replace config: %w", err)
	}
	return nil
}

func cloneConfig(src Config) Config {
	raw, _ := json.Marshal(src)
	var dst Config
	_ = json.Unmarshal(raw, &dst)
	return dst
}
