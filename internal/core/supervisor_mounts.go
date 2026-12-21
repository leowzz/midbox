package core

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/leo/midbox/internal/config"
)

var validMountAlias = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

// SetProjectMount registers or updates an external host directory mounted into a namespace
// so world-state snapshots and namespace forks include it alongside middleware data.
func (s *Supervisor) SetProjectMount(project, alias, dirPath string) (string, error) {
	alias = strings.TrimSpace(alias)
	if !validMountAlias.MatchString(alias) {
		return "", fmt.Errorf("invalid mount alias %q (must match ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$)", alias)
	}
	trimmedPath := strings.TrimSpace(dirPath)
	if trimmedPath == "" {
		return "", fmt.Errorf("mount directory path cannot be empty")
	}
	absPath, err := filepath.Abs(trimmedPath)
	if err != nil {
		return "", fmt.Errorf("resolve mount path %q: %w", dirPath, err)
	}
	absPath = filepath.Clean(absPath)

	if err := s.cfgMgr.Update(func(c *config.Config) error {
		proj, ok := c.Projects[project]
		if !ok {
			return fmt.Errorf("project %q does not exist", project)
		}
		if proj.MountedDirs == nil {
			proj.MountedDirs = make(map[string]string)
		}
		proj.MountedDirs[alias] = absPath
		c.Projects[project] = proj
		return nil
	}); err != nil {
		return "", err
	}
	return absPath, nil
}

// RemoveProjectMount unregisters a mounted directory alias from a namespace (does not delete files on disk).
func (s *Supervisor) RemoveProjectMount(project, alias string) error {
	alias = strings.TrimSpace(alias)
	return s.cfgMgr.Update(func(c *config.Config) error {
		proj, ok := c.Projects[project]
		if !ok {
			return fmt.Errorf("project %q does not exist", project)
		}
		if proj.MountedDirs == nil {
			return fmt.Errorf("mount %q not found in project %q", alias, project)
		}
		if _, exists := proj.MountedDirs[alias]; !exists {
			return fmt.Errorf("mount %q not found in project %q", alias, project)
		}
		delete(proj.MountedDirs, alias)
		c.Projects[project] = proj
		return nil
	})
}

// ListProjectMounts returns a copy of the mounted directories registered for a namespace.
func (s *Supervisor) ListProjectMounts(project string) (map[string]string, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}
	if len(proj.MountedDirs) == 0 {
		return map[string]string{}, nil
	}
	return cloneStringMap(proj.MountedDirs), nil
}

func cloneStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
