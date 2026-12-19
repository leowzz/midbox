package core

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// ProjectDataUsage summarizes the on-disk data directory for a configured namespace.
type ProjectDataUsage struct {
	DataDir   string   `json:"data_dir"`
	Exists    bool     `json:"exists"`
	SizeBytes int64    `json:"size_bytes"`
	Services  []string `json:"services,omitempty"`
}

// OrphanedProjectData represents a namespace data directory under DataDir that
// is no longer referenced by any configured namespace.
type OrphanedProjectData struct {
	Name      string   `json:"name"`
	DataDir   string   `json:"data_dir"`
	SizeBytes int64    `json:"size_bytes"`
	Services  []string `json:"services,omitempty"`
	UpdatedAt string   `json:"updated_at,omitempty"`
}

// ProjectStorageOverview reports data directory usage for configured namespaces
// as well as orphaned data directories left behind after namespace deletion.
type ProjectStorageOverview struct {
	DataDir     string                      `json:"data_dir"`
	ProjectData map[string]ProjectDataUsage `json:"project_data"`
	Orphaned    []OrphanedProjectData       `json:"orphaned"`
}

// InspectProjectStorage scans DataDir on demand to report per-namespace disk usage
// and detect orphaned namespace directories no longer present in configuration.
func (s *Supervisor) InspectProjectStorage() (ProjectStorageOverview, error) {
	cfg := s.cfgMgr.Snapshot()
	dataRoot := filepath.Clean(cfg.DataDir)
	metas := s.registry.List()
	knownOrder := make(map[string]int, len(metas))
	for i, m := range metas {
		knownOrder[m.Type] = i
	}

	overview := ProjectStorageOverview{
		DataDir:     dataRoot,
		ProjectData: make(map[string]ProjectDataUsage, len(cfg.Projects)),
		Orphaned:    make([]OrphanedProjectData, 0),
	}

	configuredLower := make(map[string]struct{}, len(cfg.Projects))
	for name := range cfg.Projects {
		configuredLower[strings.ToLower(name)] = struct{}{}
		dir := filepath.Join(dataRoot, name)
		usage := ProjectDataUsage{DataDir: dir}
		if info, err := os.Lstat(dir); err == nil && info.IsDir() {
			usage.Exists = true
			size, svcs, _ := scanProjectDataDir(dir, knownOrder)
			usage.SizeBytes = size
			usage.Services = svcs
		}
		overview.ProjectData[name] = usage
	}

	entries, err := os.ReadDir(dataRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return overview, nil
		}
		return ProjectStorageOverview{}, fmt.Errorf("read data directory: %w", err)
	}

	for _, entry := range entries {
		name := entry.Name()
		if !validProjectName.MatchString(name) {
			continue
		}
		if _, configured := configuredLower[strings.ToLower(name)]; configured {
			continue
		}
		dir := filepath.Join(dataRoot, name)
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			continue
		}
		size, svcs, latestMod := scanProjectDataDir(dir, knownOrder)
		if latestMod.IsZero() {
			latestMod = info.ModTime()
		}
		item := OrphanedProjectData{
			Name:      name,
			DataDir:   dir,
			SizeBytes: size,
			Services:  svcs,
		}
		if !latestMod.IsZero() {
			item.UpdatedAt = latestMod.UTC().Format(time.RFC3339)
		}
		overview.Orphaned = append(overview.Orphaned, item)
	}

	sort.Slice(overview.Orphaned, func(i, j int) bool {
		return overview.Orphaned[i].Name < overview.Orphaned[j].Name
	})
	return overview, nil
}

// DeleteOrphanedProjectData permanently removes an unreferenced namespace data
// directory under DataDir after verifying it is not bound to any configured namespace.
func (s *Supervisor) DeleteOrphanedProjectData(name string) error {
	if !validProjectName.MatchString(name) {
		return fmt.Errorf("invalid namespace data directory name %q", name)
	}
	cfg := s.cfgMgr.Snapshot()
	for existing := range cfg.Projects {
		if strings.EqualFold(existing, name) {
			return fmt.Errorf("namespace %q is still configured; delete the namespace instead", existing)
		}
	}

	dataRoot := filepath.Clean(cfg.DataDir)
	target := filepath.Join(dataRoot, name)
	if filepath.Dir(target) != dataRoot {
		return fmt.Errorf("invalid target path for %q", name)
	}
	info, err := os.Lstat(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("orphaned data directory %q does not exist", name)
		}
		return fmt.Errorf("inspect orphaned data directory %q: %w", name, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("target %q is not a directory", name)
	}
	if err := os.RemoveAll(target); err != nil {
		return fmt.Errorf("remove orphaned data directory %q: %w", name, err)
	}
	return nil
}

func scanProjectDataDir(root string, knownOrder map[string]int) (int64, []string, time.Time) {
	var totalBytes int64
	var latestMod time.Time
	svcSet := make(map[string]struct{})

	topEntries, err := os.ReadDir(root)
	if err == nil {
		for _, entry := range topEntries {
			if !entry.IsDir() {
				continue
			}
			if _, ok := knownOrder[entry.Name()]; ok {
				svcSet[entry.Name()] = struct{}{}
			}
		}
	}

	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if mod := info.ModTime(); mod.After(latestMod) {
			latestMod = mod
		}
		if !d.IsDir() {
			totalBytes += info.Size()
		}
		return nil
	})

	services := make([]string, 0, len(svcSet))
	for svc := range svcSet {
		services = append(services, svc)
	}
	sort.Slice(services, func(i, j int) bool {
		return knownOrder[services[i]] < knownOrder[services[j]]
	})
	return totalBytes, services, latestMod
}
