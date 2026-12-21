package core

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/config"
)

var validProjectName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)

// ProjectSummary summarizes a configured namespace and its active/remembered services.
type ProjectSummary struct {
	Name            string            `json:"name"`
	Description     string            `json:"description,omitempty"`
	Active          bool              `json:"active"`
	RunningCount    int               `json:"running_count"`
	EnabledCount    int               `json:"enabled_count"`
	EnabledServices []string          `json:"enabled_services"`
	MountedDirs     map[string]string `json:"mounted_dirs,omitempty"`
	TotalCount      int               `json:"total_count"`
	ConfigPath      string            `json:"config_path"`
}

// ListProjects returns all configured projects sorted by name.
func (s *Supervisor) ListProjects() []ProjectSummary {
	cfg := s.cfgMgr.Snapshot()
	metas := s.registry.List()

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]ProjectSummary, 0, len(cfg.Projects))
	for name, proj := range cfg.Projects {
		running := 0
		enabledSvcs := make([]string, 0, len(metas))
		for _, m := range metas {
			if inst, ok := s.instances[instanceKey{project: name, service: m.Type}]; ok && inst.state == StateRunning {
				running++
			}
			if sc, ok := proj.Services[m.Type]; ok && sc.Enabled {
				enabledSvcs = append(enabledSvcs, m.Type)
			}
		}
		out = append(out, ProjectSummary{
			Name:            name,
			Description:     proj.Description,
			Active:          name == cfg.ActiveProject,
			RunningCount:    running,
			EnabledCount:    len(enabledSvcs),
			EnabledServices: enabledSvcs,
			MountedDirs:     cloneStringMap(proj.MountedDirs),
			TotalCount:      len(metas),
			ConfigPath:      filepath.Join(cfg.NamespacesDir, name+".json"),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == "default" {
			return true
		}
		if out[j].Name == "default" {
			return false
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// CreateProject creates a new isolated namespace environment with non-conflicting default ports.
func (s *Supervisor) CreateProject(name, description string) error {
	return s.CreateProjectWithServices(name, description, nil)
}

// CreateProjectWithServices creates a new isolated namespace and marks requested services as enabled.
func (s *Supervisor) CreateProjectWithServices(name, description string, enabledServices []string) (retErr error) {
	start := time.Now()
	defer func() {
		s.emitLifecycleTelemetry(context.Background(), "create_project", start, map[string]any{
			"midbox.project": name,
		}, retErr)
	}()
	if !validProjectName.MatchString(name) {
		return fmt.Errorf("invalid project name %q (use 1-32 alphanumeric, _ or -)", name)
	}
	metas := s.registry.List()
	enabledSet := make(map[string]bool, len(enabledServices))
	for _, svc := range enabledServices {
		enabledSet[svc] = true
	}

	return s.cfgMgr.Update(func(c *config.Config) error {
		for existing := range c.Projects {
			if strings.EqualFold(existing, name) {
				if existing == name {
					return fmt.Errorf("project %q already exists", name)
				}
				return fmt.Errorf("project %q conflicts with existing project %q", name, existing)
			}
		}
		usedPorts := s.collectUsedPorts(c, metas, nil)
		svcs := make(map[string]config.ServiceConfig, len(metas))
		for _, m := range metas {
			port, err := allocateAvailablePort(usedPorts, m.DefaultHost, m.DefaultPort)
			if err != nil {
				return err
			}
			usedPorts[port] = true
			svcs[m.Type] = config.ServiceConfig{
				Enabled: enabledSet[m.Type],
				Host:    m.DefaultHost,
				Port:    port,
				Options: mergeDefaults(m, nil),
			}
		}
		c.Projects[name] = config.ProjectConfig{
			Name:        name,
			Description: description,
			Services:    svcs,
		}
		return nil
	})
}

// UpdateProject updates a namespace's description and optional remembered enabled middlewares.
// When syncRunning is true and enabledServices is provided, running states are reconciled to match.
func (s *Supervisor) UpdateProject(ctx context.Context, name string, description *string, enabledServices *[]string, syncRunning bool) error {
	metas := s.registry.List()
	var enabledSet map[string]bool
	if enabledServices != nil {
		enabledSet = make(map[string]bool, len(*enabledServices))
		for _, svc := range *enabledServices {
			if _, ok := s.registry.Meta(svc); !ok {
				return fmt.Errorf("middleware %q is not registered", svc)
			}
			enabledSet[svc] = true
		}
	}

	if err := s.cfgMgr.Update(func(c *config.Config) error {
		proj, ok := c.Projects[name]
		if !ok {
			return fmt.Errorf("project %q does not exist", name)
		}
		if description != nil {
			proj.Description = *description
		}
		if enabledSet != nil {
			if proj.Services == nil {
				proj.Services = make(map[string]config.ServiceConfig, len(metas))
			}
			usedPorts := s.collectUsedPorts(c, metas, nil)
			for _, m := range metas {
				sc, exists := proj.Services[m.Type]
				if !exists {
					sc = defaultServiceConfig(m)
					if name != "default" {
						if port, err := allocateAvailablePort(usedPorts, sc.Host, m.DefaultPort); err == nil {
							sc.Port = port
							usedPorts[port] = true
						}
					}
				}
				sc.Enabled = enabledSet[m.Type]
				proj.Services[m.Type] = sc
			}
		}
		c.Projects[name] = proj
		return nil
	}); err != nil {
		return err
	}

	if syncRunning && enabledSet != nil {
		for _, m := range metas {
			if enabledSet[m.Type] {
				if err := s.StartService(ctx, name, m.Type); err != nil {
					s.logger.Warn("failed to start enabled service on namespace update", "project", name, "service", m.Type, "err", err)
				}
			} else {
				s.mu.RLock()
				inst, exists := s.instances[instanceKey{project: name, service: m.Type}]
				running := exists && (inst.state == StateRunning || inst.state == StateStarting)
				s.mu.RUnlock()
				if running {
					_ = s.StopService(ctx, name, m.Type)
				}
			}
		}
	}
	return nil
}

// SetActiveProject switches the active namespace persisted in midbox.json.
func (s *Supervisor) SetActiveProject(name string) error {
	return s.cfgMgr.Update(func(c *config.Config) error {
		if _, ok := c.Projects[name]; !ok {
			return fmt.Errorf("project %q does not exist", name)
		}
		c.ActiveProject = name
		return nil
	})
}

// ActivateProject switches the active namespace and automatically launches any
// middlewares remembered as enabled=true in that namespace's config file.
func (s *Supervisor) ActivateProject(ctx context.Context, name string) error {
	if err := s.SetActiveProject(name); err != nil {
		return err
	}
	s.StartProjectEnabled(ctx, name)
	return nil
}

// DeleteProject stops all services in a non-default project and removes its configuration.
func (s *Supervisor) DeleteProject(ctx context.Context, name string, purgeData bool) (retErr error) {
	start := time.Now()
	defer func() {
		s.emitLifecycleTelemetry(ctx, "delete_project", start, map[string]any{
			"midbox.project":    name,
			"midbox.purge_data": purgeData,
		}, retErr)
	}()
	if name == "default" {
		return fmt.Errorf("cannot delete default project")
	}
	cfg := s.cfgMgr.Snapshot()
	if _, ok := cfg.Projects[name]; !ok {
		return fmt.Errorf("project %q does not exist", name)
	}
	for _, m := range s.registry.List() {
		_ = s.StopService(ctx, name, m.Type)
	}
	if err := s.cfgMgr.Update(func(c *config.Config) error {
		delete(c.Projects, name)
		if c.ActiveProject == name {
			c.ActiveProject = "default"
		}
		return nil
	}); err != nil {
		return err
	}
	if purgeData {
		_ = os.RemoveAll(filepath.Join(cfg.DataDir, name))
	}
	return nil
}
