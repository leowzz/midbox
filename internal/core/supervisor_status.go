package core

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"time"
)

// SystemOverview provides host process telemetry for the console header.
type SystemOverview struct {
	Version             string  `json:"version"`
	ActiveProject       string  `json:"active_project"`
	RunningCount        int     `json:"running_count"`
	TotalServices       int     `json:"total_services"`
	TotalOps            int64   `json:"total_ops"`
	OpsPerSec           float64 `json:"ops_per_sec"`
	Connections         int64   `json:"connections"`
	MemoryMB            float64 `json:"memory_mb"`
	ManagedMemoryMB     float64 `json:"managed_memory_mb,omitempty"`
	ManagedCPUPercent   float64 `json:"managed_cpu_percent,omitempty"`
	ManagedProcesses    int     `json:"managed_processes,omitempty"`
	Goroutines          int     `json:"goroutines"`
	UptimeSeconds       int64   `json:"uptime_seconds"`
	ConfigPath          string  `json:"config_path"`
	NamespacesDir       string  `json:"namespaces_dir"`
	NamespaceConfigPath string  `json:"namespace_config_path"`
	DataDir             string  `json:"data_dir"`
	TLSCACertPath       string  `json:"tls_ca_cert,omitempty"`
}

// InspectService delegates a console inspection/command action to a running service,
// or to a service implementing OfflineInspector when stopped.
func (s *Supervisor) InspectService(ctx context.Context, project, serviceType, action string, params map[string]any) (any, error) {
	s.mu.RLock()
	inst, exists := s.instances[instanceKey{project: project, service: serviceType}]
	var running bool
	var svc Service
	if exists {
		running = inst.state == StateRunning
		svc = inst.service
	}
	s.mu.RUnlock()

	if running && svc != nil {
		inspector, ok := svc.(Inspector)
		if !ok {
			return nil, fmt.Errorf("service %q does not support console inspection", serviceType)
		}
		return inspector.Inspect(ctx, action, params)
	}

	meta, ok := s.registry.Meta(serviceType)
	if !ok {
		return nil, fmt.Errorf("service %s/%s is not running", project, serviceType)
	}
	var offline OfflineInspector
	if svc != nil {
		offline, _ = svc.(OfflineInspector)
	} else if probeSvc, err := s.registry.New(serviceType); err == nil {
		offline, _ = probeSvc.(OfflineInspector)
	}
	if offline == nil {
		return nil, fmt.Errorf("service %s/%s is not running", project, serviceType)
	}

	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}
	svcCfg := proj.Services[serviceType]
	mergedOpts := mergeDefaults(meta, svcCfg.Options)
	dataDir := filepath.Join(cfg.DataDir, project, serviceType)
	return offline.InspectOffline(ctx, dataDir, mergedOpts, action, params)
}

// ListServices returns live snapshots for every registered middleware in the given project.
func (s *Supervisor) ListServices(project string) ([]ServiceSnapshot, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, fmt.Errorf("project %q does not exist", project)
	}

	metas := s.registry.List()
	out := make([]ServiceSnapshot, 0, len(metas))

	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, meta := range metas {
		sc, hasCfg := proj.Services[meta.Type]
		if !hasCfg {
			sc = defaultServiceConfig(meta)
		}
		if sc.Host == "" {
			sc.Host = meta.DefaultHost
		}
		if sc.Port <= 0 {
			sc.Port = meta.DefaultPort
		}
		snap := ServiceSnapshot{
			Project: project,
			Meta:    meta,
			Enabled: sc.Enabled,
			Host:    sc.Host,
			Port:    sc.Port,
			Options: mergeDefaults(meta, sc.Options),
			DataDir: filepath.Join(cfg.DataDir, project, meta.Type),
			State:   StateStopped,
		}
		var svc Service
		if inst, ok := s.instances[instanceKey{project: project, service: meta.Type}]; ok {
			svc = inst.service
			snap.instanceID = inst.id
			snap.State = inst.state
			snap.LastError = inst.lastError
			snap.StartedAt = inst.startedAt
			if inst.state == StateRunning {
				snap.Metrics = inst.service.Metrics()
				if inst.startedAt != nil {
					snap.Metrics.UptimeSeconds = int64(time.Since(*inst.startedAt).Seconds())
				}
				_, snap.Inspectable = inst.service.(Inspector)
			}
		}
		if snap.State != StateRunning {
			var provider StartupProgressProvider
			if svc != nil {
				provider, _ = svc.(StartupProgressProvider)
			} else if meta.ManagedRuntime {
				if probe, err := s.registry.New(meta.Type); err == nil {
					provider, _ = probe.(StartupProgressProvider)
				}
			}
			if provider != nil {
				if prog := provider.StartupProgress(snap.DataDir, snap.Options); prog != nil {
					if snap.State == StateError && prog.Phase == "paused" {
						cp := *prog
						cp.Phase = "error"
						cp.Error = snap.LastError
						cp.CanPause = false
						cp.CanRetry = true
						cp.CanResume = cp.DownloadedBytes > 0
						cp.CanCancel = true
						prog = &cp
					}
					snap.StartupProgress = prog
				}
			}
		}
		out = append(out, snap)
	}
	return out, nil
}

// Overview returns aggregated telemetry across all running services.
func (s *Supervisor) Overview() SystemOverview {
	cfg := s.cfgMgr.Snapshot()

	s.mu.RLock()
	running := 0
	var totalOps, totalConns, managedMemBytes int64
	var opsPerSec, managedCPU float64
	var managedProcs int
	for key, inst := range s.instances {
		if key.project != cfg.ActiveProject || inst.state != StateRunning {
			continue
		}
		running++
		m := inst.service.Metrics()
		totalOps += m.TotalOps
		totalConns += m.Connections
		opsPerSec += m.OpsPerSec
		managedMemBytes += m.MemoryBytes
		managedCPU += m.CPUPercent
		managedProcs += m.ProcessCount
	}
	s.mu.RUnlock()

	return SystemOverview{
		Version:             s.version,
		ActiveProject:       cfg.ActiveProject,
		RunningCount:        running,
		TotalServices:       len(s.registry.List()),
		TotalOps:            totalOps,
		OpsPerSec:           opsPerSec,
		Connections:         totalConns,
		MemoryMB:            processLiveHeapMB(),
		ManagedMemoryMB:     float64(managedMemBytes) / (1024 * 1024),
		ManagedCPUPercent:   managedCPU,
		ManagedProcesses:    managedProcs,
		Goroutines:          runtime.NumGoroutine(),
		UptimeSeconds:       int64(time.Since(s.startedAt).Seconds()),
		ConfigPath:          s.cfgMgr.Path(),
		NamespacesDir:       s.cfgMgr.NamespacesDir(),
		NamespaceConfigPath: s.cfgMgr.NamespacePath(cfg.ActiveProject),
		DataDir:             cfg.DataDir,
		TLSCACertPath:       s.TLSCACertPath(),
	}
}
