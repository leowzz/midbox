package core

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/config"
)

// ForkProjectRequest configures Supervisor.ForkProject.
type ForkProjectRequest struct {
	Source       string
	Target       string
	SnapshotName string
	Description  string
	Start        bool
	Activate     bool
}

// ForkProjectResult summarizes a completed cross-namespace fork operation.
type ForkProjectResult struct {
	Source         string                `json:"source"`
	Target         string                `json:"target"`
	Snapshot       string                `json:"snapshot,omitempty"`
	Active         bool                  `json:"active"`
	Ports          map[string]int        `json:"ports"`
	ForkedServices map[string]ForkResult `json:"forked_services"`
	Started        []string              `json:"started,omitempty"`
	StartErrors    map[string]string     `json:"start_errors,omitempty"`
	DurationMs     float64               `json:"duration_ms"`
}

// StartEnabledServices starts only services marked enabled=true in the given namespace.
func (s *Supervisor) StartEnabledServices(ctx context.Context, project string) ([]string, map[string]string, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, nil, fmt.Errorf("project %q does not exist", project)
	}

	var toStart []string
	for svcType, sc := range proj.Services {
		if !sc.Enabled {
			continue
		}
		if _, registered := s.registry.Meta(svcType); !registered {
			continue
		}
		toStart = append(toStart, svcType)
	}
	sort.Strings(toStart)

	var (
		resMu   sync.Mutex
		wg      sync.WaitGroup
		started = make([]string, 0, len(toStart))
		errs    = make(map[string]string)
	)
	for _, svcType := range toStart {
		wg.Add(1)
		go func(svc string) {
			defer wg.Done()
			if err := s.StartService(ctx, project, svc); err != nil {
				resMu.Lock()
				errs[svc] = err.Error()
				resMu.Unlock()
				return
			}
			resMu.Lock()
			started = append(started, svc)
			resMu.Unlock()
		}(svcType)
	}
	wg.Wait()
	sort.Strings(started)
	return started, errs, nil
}

// ForkProject creates a new isolated namespace copied from src's configuration (with
// freshly allocated non-conflicting ports) and CoW-clones every Forkable service's
// named snapshot (or active state when SnapshotName is empty).
func (s *Supervisor) ForkProject(ctx context.Context, req ForkProjectRequest) (ret *ForkProjectResult, retErr error) {
	start := time.Now()
	srcName := strings.TrimSpace(req.Source)
	dstName := strings.TrimSpace(req.Target)
	snapName := strings.TrimSpace(req.SnapshotName)

	defer func() {
		s.emitLifecycleTelemetry(ctx, "fork_project", start, map[string]any{
			"midbox.source_project": srcName,
			"midbox.target_project": dstName,
			"midbox.snapshot":       snapName,
		}, retErr)
	}()

	if !validProjectName.MatchString(dstName) {
		return nil, fmt.Errorf("invalid target project name %q (use 1-32 alphanumeric, _ or -)", dstName)
	}

	metas := s.registry.List()
	var (
		dataDir  string
		srcProj  config.ProjectConfig
		dstProj  config.ProjectConfig
		dstPorts = make(map[string]int, len(metas))
	)

	if err := s.cfgMgr.Update(func(c *config.Config) error {
		var ok bool
		srcProj, ok = c.Projects[srcName]
		if !ok {
			return fmt.Errorf("source project %q does not exist", srcName)
		}
		for existing := range c.Projects {
			if strings.EqualFold(existing, dstName) {
				if existing == dstName {
					return fmt.Errorf("project %q already exists", dstName)
				}
				return fmt.Errorf("project %q conflicts with existing project %q", dstName, existing)
			}
		}

		dataDir = c.DataDir
		usedPorts := s.collectUsedPorts(c, metas, nil)
		svcs := make(map[string]config.ServiceConfig, len(metas))
		for _, m := range metas {
			srcSC, has := srcProj.Services[m.Type]
			if !has {
				srcSC = defaultServiceConfig(m)
			}
			host := srcSC.Host
			if host == "" {
				host = m.DefaultHost
			}
			port, err := allocateAvailablePort(usedPorts, host, m.DefaultPort)
			if err != nil {
				return err
			}
			usedPorts[port] = true
			dstPorts[m.Type] = port
			svcs[m.Type] = config.ServiceConfig{
				Enabled: srcSC.Enabled,
				Host:    host,
				Port:    port,
				Options: cloneOptionsMap(mergeDefaults(m, srcSC.Options)),
			}
		}

		desc := strings.TrimSpace(req.Description)
		if desc == "" {
			if snapName != "" {
				desc = fmt.Sprintf("Forked from %s@%s", srcName, snapName)
			} else {
				desc = fmt.Sprintf("Forked from %s", srcName)
			}
		}
		dstProj = config.ProjectConfig{
			Name:        dstName,
			Description: desc,
			Services:    svcs,
		}
		c.Projects[dstName] = dstProj
		return nil
	}); err != nil {
		return nil, err
	}

	cleanupOnErr := true
	defer func() {
		if !cleanupOnErr {
			return
		}
		_ = s.cfgMgr.Update(func(c *config.Config) error {
			delete(c.Projects, dstName)
			if c.ActiveProject == dstName {
				c.ActiveProject = srcName
			}
			return nil
		})
		if dataDir != "" {
			_ = os.RemoveAll(filepath.Join(dataDir, dstName))
		}
	}()

	forked := make(map[string]ForkResult, len(metas))
	snapshotForkedCount := 0
	var snapErrors []string

	for _, m := range metas {
		srcSC := srcProj.Services[m.Type]
		dstSC := dstProj.Services[m.Type]

		s.mu.RLock()
		inst, exists := s.instances[instanceKey{project: srcName, service: m.Type}]
		var liveSvc Service
		if exists {
			liveSvc = inst.service
		}
		s.mu.RUnlock()

		var forkable Forkable
		if liveSvc != nil {
			forkable, _ = liveSvc.(Forkable)
		} else if probe, err := s.registry.New(m.Type); err == nil {
			forkable, _ = probe.(Forkable)
		}
		if forkable == nil {
			if srcSC.Enabled {
				forked[m.Type] = ForkResult{
					Skipped: true,
					Reason:  "service does not support fork yet",
				}
			}
			continue
		}

		res, err := forkable.ForkFrom(ctx, ForkRequest{
			SrcDataDir:   filepath.Join(dataDir, srcName, m.Type),
			SrcOpts:      mergeDefaults(m, srcSC.Options),
			SnapshotName: snapName,
			DstDataDir:   filepath.Join(dataDir, dstName, m.Type),
			DstOpts:      mergeDefaults(m, dstSC.Options),
		})
		if err != nil {
			if snapName != "" {
				snapErrors = append(snapErrors, fmt.Sprintf("%s: %v", m.Type, err))
				forked[m.Type] = ForkResult{Skipped: true, Reason: err.Error()}
				continue
			}
			if srcSC.Enabled {
				return nil, fmt.Errorf("fork service %s: %w", m.Type, err)
			}
			forked[m.Type] = ForkResult{Skipped: true, Reason: err.Error()}
			continue
		}
		forked[m.Type] = res
		if snapName != "" && !res.Skipped {
			snapshotForkedCount++
		}
	}

	if snapName != "" && snapshotForkedCount == 0 {
		if len(snapErrors) > 0 {
			return nil, fmt.Errorf("fork snapshot %s@%s failed: %s", srcName, snapName, strings.Join(snapErrors, "; "))
		}
		return nil, fmt.Errorf("no forkable service in %q matched snapshot %q", srcName, snapName)
	}

	cleanupOnErr = false

	if req.Activate {
		if err := s.SetActiveProject(dstName); err != nil {
			return nil, err
		}
	}

	out := &ForkProjectResult{
		Source:         srcName,
		Target:         dstName,
		Snapshot:       snapName,
		Active:         req.Activate,
		Ports:          dstPorts,
		ForkedServices: forked,
	}
	if req.Start || req.Activate {
		started, startErrs, err := s.StartEnabledServices(ctx, dstName)
		if err != nil {
			return nil, err
		}
		out.Started = started
		if len(startErrs) > 0 {
			out.StartErrors = startErrs
		}
	}
	out.DurationMs = math.Round(float64(time.Since(start).Microseconds())/10.0) / 100.0
	return out, nil
}

func cloneOptionsMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	raw, err := json.Marshal(src)
	if err != nil {
		dst := make(map[string]any, len(src))
		for k, v := range src {
			dst[k] = v
		}
		return dst
	}
	var dst map[string]any
	if err := json.Unmarshal(raw, &dst); err != nil {
		dst = make(map[string]any, len(src))
		for k, v := range src {
			dst[k] = v
		}
	}
	return dst
}
