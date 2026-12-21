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
	"github.com/leo/midbox/internal/fsutil"
	"github.com/leo/midbox/internal/snapshot"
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
	var forkedMounts map[string]string
	snapshotForkedCount := 0
	var snapErrors []string
	var worldSnapMeta *WorldSnapshotMeta
	worldSnapDir := ""
	if snapName != "" {
		wsRoot := worldSnapshotsRoot(dataDir, srcName)
		if wsStore, loadErr := loadWorldMeta(wsRoot); loadErr == nil {
			if m, ok := wsStore.Snapshots[snapName]; ok {
				candDir := filepath.Join(wsRoot, snapName)
				if info, stErr := os.Stat(candDir); stErr == nil && info.IsDir() {
					cp := m
					worldSnapMeta = &cp
					worldSnapDir = candDir
				}
			}
		}
	}

	if worldSnapMeta != nil {
		// Path A: Fork from a coordinated namespace world snapshot.
		for _, m := range metas {
			entry, included := worldSnapMeta.Services[m.Type]
			if !included {
				continue
			}
			srcSC := srcProj.Services[m.Type]
			dstSC := dstProj.Services[m.Type]
			srcSvcDir := filepath.Join(dataDir, srcName, m.Type)
			dstSvcDir := filepath.Join(dataDir, dstName, m.Type)

			if entry.Mode == worldModeNative {
				if entry.Empty {
					forked[m.Type] = ForkResult{Skipped: true, Reason: "empty in world snapshot"}
					continue
				}
				forkable := s.resolveForkable(srcName, m.Type)
				if forkable == nil {
					return nil, fmt.Errorf("service %s does not support fork from native snapshot", m.Type)
				}
				res, err := forkable.ForkFrom(ctx, ForkRequest{
					SrcDataDir:   srcSvcDir,
					SrcOpts:      mergeDefaults(m, srcSC.Options),
					SnapshotName: entry.NativeName,
					DstDataDir:   dstSvcDir,
					DstOpts:      mergeDefaults(m, dstSC.Options),
				})
				if err != nil {
					return nil, fmt.Errorf("fork native service %s (%s): %w", m.Type, entry.NativeName, err)
				}
				forked[m.Type] = res
				snapshotForkedCount++
				continue
			}

			// Generic service stored inside the world snapshot directory.
			if entry.Empty {
				forked[m.Type] = ForkResult{SourceSnapshot: snapName, Skipped: true, Reason: "empty in world snapshot"}
				snapshotForkedCount++
				continue
			}
			snapSvcDir := filepath.Join(worldSnapDir, "services", m.Type)
			cloneMode, err := snapshot.CloneDir(ctx, snapSvcDir, dstSvcDir)
			if err != nil {
				return nil, fmt.Errorf("fork generic service %s from world snapshot: %w", m.Type, err)
			}
			forked[m.Type] = ForkResult{
				CloneMode:      cloneMode,
				SourceSnapshot: snapName,
				LocalSnapshot:  snapName,
				SizeBytes:      dirSizeBytes(dstSvcDir),
			}
			snapshotForkedCount++
		}

		// Fork mounted external directories into isolated per-namespace mount paths.
		if len(worldSnapMeta.MountedDirs) > 0 {
			forkedMounts = make(map[string]string, len(worldSnapMeta.MountedDirs))
			for alias, entry := range worldSnapMeta.MountedDirs {
				dstMount := filepath.Join(dataDir, dstName, worldMountsForkDirName, alias)
				if entry.Empty {
					if err := os.MkdirAll(dstMount, 0o755); err != nil {
						return nil, fmt.Errorf("create forked mount dir %s: %w", alias, err)
					}
				} else {
					snapMountDir := filepath.Join(worldSnapDir, "dirs", alias)
					if err := os.MkdirAll(filepath.Dir(dstMount), 0o755); err != nil {
						return nil, err
					}
					if _, err := snapshot.CloneDir(ctx, snapMountDir, dstMount); err != nil {
						return nil, fmt.Errorf("fork mounted dir %s: %w", alias, err)
					}
				}
				forkedMounts[alias] = dstMount
			}
			if err := s.cfgMgr.Update(func(c *config.Config) error {
				p := c.Projects[dstName]
				p.MountedDirs = forkedMounts
				c.Projects[dstName] = p
				return nil
			}); err != nil {
				return nil, err
			}
		}
	} else {
		// Path B (live active full-ns fork) or Path C (single-service native snapshot fork).
		for _, m := range metas {
			srcSC := srcProj.Services[m.Type]
			dstSC := dstProj.Services[m.Type]
			srcSvcDir := filepath.Join(dataDir, srcName, m.Type)
			dstSvcDir := filepath.Join(dataDir, dstName, m.Type)

			forkable := s.resolveForkable(srcName, m.Type)
			if forkable != nil {
				res, err := forkable.ForkFrom(ctx, ForkRequest{
					SrcDataDir:   srcSvcDir,
					SrcOpts:      mergeDefaults(m, srcSC.Options),
					SnapshotName: snapName,
					DstDataDir:   dstSvcDir,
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
				continue
			}

			// In Path C (named single-service snapshot), skip non-Forkable services.
			if snapName != "" {
				if srcSC.Enabled {
					forked[m.Type] = ForkResult{
						Skipped: true,
						Reason:  "service does not support named snapshot fork without world snapshot",
					}
				}
				continue
			}

			// Path B: live fork for generic embedded services.
			wasRunning, _ := s.serviceRuntimeState(srcName, m.Type)
			if !srcSC.Enabled && !wasRunning && !dirHasEntries(srcSvcDir) {
				continue
			}
			if wasRunning {
				if err := s.stopService(ctx, srcName, m.Type, false); err != nil {
					return nil, fmt.Errorf("quiesce source service %s for fork: %w", m.Type, err)
				}
			}
			var res ForkResult
			var cloneErr error
			if dirHasEntries(srcSvcDir) {
				var mode string
				mode, cloneErr = snapshot.CloneDir(ctx, srcSvcDir, dstSvcDir)
				if cloneErr == nil {
					res = ForkResult{
						CloneMode: mode,
						SizeBytes: dirSizeBytes(dstSvcDir),
					}
				}
			} else {
				res = ForkResult{Skipped: true, Reason: "source data directory empty"}
			}
			if wasRunning {
				if restartErr := s.StartService(context.WithoutCancel(ctx), srcName, m.Type); restartErr != nil && cloneErr == nil {
					return nil, fmt.Errorf("restart source service %s after fork: %w", m.Type, restartErr)
				}
			}
			if cloneErr != nil {
				return nil, fmt.Errorf("fork service %s data dir: %w", m.Type, cloneErr)
			}
			forked[m.Type] = res
		}

		// Path B: also clone mounted directories into isolated per-namespace mount paths.
		if snapName == "" && len(srcProj.MountedDirs) > 0 {
			forkedMounts = make(map[string]string, len(srcProj.MountedDirs))
			for alias, srcMountPath := range srcProj.MountedDirs {
				dstMount := filepath.Join(dataDir, dstName, worldMountsForkDirName, alias)
				if dirHasEntries(srcMountPath) {
					if err := os.MkdirAll(filepath.Dir(dstMount), 0o755); err != nil {
						return nil, err
					}
					if _, err := snapshot.CloneDir(ctx, srcMountPath, dstMount); err != nil {
						return nil, fmt.Errorf("fork mounted dir %s: %w", alias, err)
					}
				} else {
					if err := os.MkdirAll(dstMount, 0o755); err != nil {
						return nil, fmt.Errorf("create forked mount dir %s: %w", alias, err)
					}
				}
				forkedMounts[alias] = dstMount
			}
			if err := s.cfgMgr.Update(func(c *config.Config) error {
				p := c.Projects[dstName]
				p.MountedDirs = forkedMounts
				c.Projects[dstName] = p
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}

	if snapName != "" && snapshotForkedCount == 0 {
		if len(snapErrors) > 0 {
			return nil, fmt.Errorf("fork snapshot %s@%s failed: %s", srcName, snapName, strings.Join(snapErrors, "; "))
		}
		return nil, fmt.Errorf("no forkable service or world snapshot in %q matched %q", srcName, snapName)
	}

	baselineWorldSnapDir, err := s.registerForkBaselineWorldSnapshot(ctx, dataDir, srcName, dstName, snapName, worldSnapMeta, worldSnapDir, dstProj, forked, forkedMounts)
	if err != nil {
		return nil, fmt.Errorf("register baseline world snapshot in %q: %w", dstName, err)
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
		if baselineWorldSnapDir != "" {
			digestPath := filepath.Join(baselineWorldSnapDir, worldDigestsFileName)
			if _, statErr := os.Stat(digestPath); os.IsNotExist(statErr) {
				if liveDigests := s.captureLiveStateDigests(ctx, dstName); len(liveDigests) > 0 {
					_ = fsutil.WriteJSONAtomic(digestPath, liveDigests, 0o644)
				}
			}
		}
	}
	out.DurationMs = math.Round(float64(time.Since(start).Microseconds())/10.0) / 100.0
	return out, nil
}

func (s *Supervisor) registerForkBaselineWorldSnapshot(
	ctx context.Context,
	dataDir, srcName, dstName, snapName string,
	worldSnapMeta *WorldSnapshotMeta,
	worldSnapDir string,
	dstProj config.ProjectConfig,
	forked map[string]ForkResult,
	forkedMounts map[string]string,
) (string, error) {
	localName := snapName
	if localName == "" || localName == worldBackupName {
		localName = "fork-base"
	}

	dstWorldRoot := worldSnapshotsRoot(dataDir, dstName)
	if err := os.MkdirAll(dstWorldRoot, 0o755); err != nil {
		return "", err
	}
	dstSnapDir := filepath.Join(dstWorldRoot, localName)

	desc := fmt.Sprintf("Forked from %s", srcName)
	if snapName != "" {
		desc = fmt.Sprintf("Forked from %s@%s", srcName, snapName)
	}

	var (
		dstServices map[string]WorldServiceSnapshot
		dstMounts   map[string]WorldDirSnapshot
		totalBytes  int64
	)

	if worldSnapMeta != nil {
		if _, err := snapshot.CloneDir(ctx, worldSnapDir, dstSnapDir); err != nil {
			return "", fmt.Errorf("clone world snapshot dir: %w", err)
		}
		dstServices = make(map[string]WorldServiceSnapshot, len(worldSnapMeta.Services))
		for svcType, entry := range worldSnapMeta.Services {
			cp := entry
			if cp.Mode == worldModeNative && !cp.Empty {
				if fr, ok := forked[svcType]; ok && fr.LocalSnapshot != "" {
					cp.NativeName = fr.LocalSnapshot
				}
			}
			dstServices[svcType] = cp
		}
		if len(worldSnapMeta.MountedDirs) > 0 {
			dstMounts = make(map[string]WorldDirSnapshot, len(worldSnapMeta.MountedDirs))
			for alias, entry := range worldSnapMeta.MountedDirs {
				cp := entry
				if p, ok := forkedMounts[alias]; ok && p != "" {
					cp.OriginalPath = p
				}
				dstMounts[alias] = cp
			}
		}
		totalBytes = worldSnapMeta.SizeBytes
	} else {
		if err := os.MkdirAll(dstSnapDir, 0o755); err != nil {
			return "", err
		}
		dstServices = make(map[string]WorldServiceSnapshot)
		for _, m := range s.registry.List() {
			fr, hasForked := forked[m.Type]
			if hasForked && !fr.Skipped && fr.LocalSnapshot != "" {
				dstServices[m.Type] = WorldServiceSnapshot{
					Service:    m.Type,
					Mode:       worldModeNative,
					NativeName: fr.LocalSnapshot,
					CloneMode:  fr.CloneMode,
					SizeBytes:  fr.SizeBytes,
				}
				totalBytes += fr.SizeBytes
				continue
			}
			if hasForked && !fr.Skipped {
				dstSvcDir := filepath.Join(dataDir, dstName, m.Type)
				if dirHasEntries(dstSvcDir) {
					snapSvcDst := filepath.Join(dstSnapDir, "services", m.Type)
					if err := os.MkdirAll(filepath.Dir(snapSvcDst), 0o755); err != nil {
						return "", err
					}
					mode, err := snapshot.CloneDir(ctx, dstSvcDir, snapSvcDst)
					if err != nil {
						return "", fmt.Errorf("clone service %s baseline snapshot: %w", m.Type, err)
					}
					sz := dirSizeBytes(snapSvcDst)
					dstServices[m.Type] = WorldServiceSnapshot{
						Service:   m.Type,
						Mode:      worldModeGeneric,
						CloneMode: mode,
						SizeBytes: sz,
					}
					totalBytes += sz
					continue
				}
			}
			if dstProj.Services[m.Type].Enabled {
				dstServices[m.Type] = WorldServiceSnapshot{
					Service: m.Type,
					Mode:    worldModeGeneric,
					Empty:   true,
				}
			}
		}
		if len(forkedMounts) > 0 {
			dstMounts = make(map[string]WorldDirSnapshot, len(forkedMounts))
			aliases := make([]string, 0, len(forkedMounts))
			for alias := range forkedMounts {
				aliases = append(aliases, alias)
			}
			sort.Strings(aliases)
			for _, alias := range aliases {
				dstMount := forkedMounts[alias]
				if dirHasEntries(dstMount) {
					snapMountDst := filepath.Join(dstSnapDir, "dirs", alias)
					if err := os.MkdirAll(filepath.Dir(snapMountDst), 0o755); err != nil {
						return "", err
					}
					mode, err := snapshot.CloneDir(ctx, dstMount, snapMountDst)
					if err != nil {
						return "", fmt.Errorf("clone mount %s baseline snapshot: %w", alias, err)
					}
					sz := dirSizeBytes(snapMountDst)
					dstMounts[alias] = WorldDirSnapshot{
						Alias:        alias,
						OriginalPath: dstMount,
						CloneMode:    mode,
						SizeBytes:    sz,
					}
					totalBytes += sz
				} else {
					dstMounts[alias] = WorldDirSnapshot{
						Alias:        alias,
						OriginalPath: dstMount,
						Empty:        true,
					}
				}
			}
		}
	}

	meta := WorldSnapshotMeta{
		Name:        localName,
		Description: desc,
		Project:     dstName,
		CreatedAt:   time.Now().UTC(),
		SizeBytes:   totalBytes,
		Active:      true,
		Services:    dstServices,
		MountedDirs: dstMounts,
	}
	store := &worldMetaStore{
		ActiveSnapshot: localName,
		Snapshots: map[string]WorldSnapshotMeta{
			localName: meta,
		},
	}
	if err := saveWorldMeta(dstWorldRoot, store); err != nil {
		return "", err
	}
	return dstSnapDir, nil
}

func (s *Supervisor) resolveForkable(project, svcType string) Forkable {
	s.mu.RLock()
	inst, exists := s.instances[instanceKey{project: project, service: svcType}]
	var liveSvc Service
	if exists {
		liveSvc = inst.service
	}
	s.mu.RUnlock()

	if liveSvc != nil {
		if f, ok := liveSvc.(Forkable); ok {
			return f
		}
	}
	if probe, err := s.registry.New(svcType); err == nil {
		if f, ok := probe.(Forkable); ok {
			return f
		}
	}
	return nil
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
