package core

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/leo/midbox/internal/config"
)

// UpdateServiceConfig updates host/port/options for a service, restarting it if currently running.
func (s *Supervisor) UpdateServiceConfig(ctx context.Context, project, serviceType, host string, port int, options map[string]any) error {
	_, err := s.updateServiceConfig(ctx, project, serviceType, host, port, options, false)
	return err
}

// UpdateServiceConfigAsync updates host/port/options for a service and, if it was running,
// stops it synchronously and kicks off StartServiceAsync so the caller can immediately display
// live startup/download progress without blocking the HTTP request.
func (s *Supervisor) UpdateServiceConfigAsync(ctx context.Context, project, serviceType, host string, port int, options map[string]any) (bool, error) {
	return s.updateServiceConfig(ctx, project, serviceType, host, port, options, true)
}

func (s *Supervisor) updateServiceConfig(ctx context.Context, project, serviceType, host string, port int, options map[string]any, asyncRestart bool) (restarting bool, retErr error) {
	start := time.Now()
	defer func() {
		s.emitLifecycleTelemetry(ctx, "update_service_config", start, map[string]any{
			"midbox.project": project,
			"midbox.service": serviceType,
			"midbox.addr":    fmt.Sprintf("%s:%d", host, port),
		}, retErr)
	}()
	meta, ok := s.registry.Meta(serviceType)
	if !ok {
		return false, fmt.Errorf("middleware %q is not registered", serviceType)
	}
	if port < 1 || port > 65535 {
		return false, fmt.Errorf("invalid port %d", port)
	}
	if host == "" {
		host = meta.DefaultHost
	}

	key := instanceKey{project: project, service: serviceType}
	s.mu.RLock()
	inst, exists := s.instances[key]
	wasRunning := exists && inst.state == StateRunning
	var activeSvc Service
	if exists {
		activeSvc = inst.service
	}
	var collisionErr error
	if wasRunning {
		collisionErr = s.portCollisionLocked(key, host, port)
	}
	s.mu.RUnlock()
	if collisionErr != nil {
		return false, collisionErr
	}

	// Capture current persisted options so services implementing ConfigChangePreparer
	// can automatically protect state before incompatible option switches.
	snapCfg := s.cfgMgr.Snapshot()
	projSnap, ok := snapCfg.Projects[project]
	if !ok {
		return false, fmt.Errorf("project %q does not exist", project)
	}
	prevSnapCfg := projSnap.Services[serviceType]
	prevMergedOpts := mergeDefaults(meta, prevSnapCfg.Options)
	nextMergedOpts := mergeDefaults(meta, options)
	dataDir := filepath.Join(snapCfg.DataDir, project, serviceType)

	var preparer ConfigChangePreparer
	if wasRunning && activeSvc != nil {
		preparer, _ = activeSvc.(ConfigChangePreparer)
	} else if probeSvc, err := s.registry.New(serviceType); err == nil {
		preparer, _ = probeSvc.(ConfigChangePreparer)
	}
	if preparer != nil {
		prepCtx, prepCancel := context.WithTimeout(context.WithoutCancel(ctx), 1*time.Minute)
		prepErr := preparer.PrepareConfigUpdate(prepCtx, dataDir, prevMergedOpts, nextMergedOpts)
		prepCancel()
		if prepErr != nil {
			return false, fmt.Errorf("prepare %s config update: %w", serviceType, prepErr)
		}
	}

	var prevCfg config.ServiceConfig
	var hadPrev bool
	if err := s.cfgMgr.Update(func(c *config.Config) error {
		p, ok := c.Projects[project]
		if !ok {
			return fmt.Errorf("project %q does not exist", project)
		}
		if p.Services == nil {
			p.Services = make(map[string]config.ServiceConfig)
		}
		prevCfg, hadPrev = p.Services[serviceType]
		sc := prevCfg
		sc.Host = host
		sc.Port = port
		sc.Options = nextMergedOpts
		p.Services[serviceType] = sc
		c.Projects[project] = p
		return nil
	}); err != nil {
		return false, err
	}

	if wasRunning {
		if asyncRestart {
			if err := s.RestartServiceAsync(ctx, project, serviceType); err != nil {
				return false, err
			}
			return true, nil
		}
		restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Minute)
		err := s.RestartService(restartCtx, project, serviceType)
		cancel()
		if err != nil {
			// Roll back config and restore the previously running service on restart failure.
			_ = s.cfgMgr.Update(func(c *config.Config) error {
				p, ok := c.Projects[project]
				if !ok {
					return nil
				}
				if hadPrev {
					p.Services[serviceType] = prevCfg
				} else {
					delete(p.Services, serviceType)
				}
				c.Projects[project] = p
				return nil
			})
			restoreCtx, restoreCancel := context.WithTimeout(context.WithoutCancel(ctx), 1*time.Minute)
			_ = s.StartService(restoreCtx, project, serviceType)
			restoreCancel()
			return false, err
		}
	} else {
		// Clear any previous start error (e.g. port collision) once user updates config.
		s.mu.Lock()
		if inst, ok := s.instances[key]; ok && inst.state == StateError {
			inst.state = StateStopped
			inst.lastError = ""
		}
		s.mu.Unlock()
	}
	return false, nil
}

func (s *Supervisor) setEnabled(project, serviceType string, enabled bool) error {
	return s.setEnabledIfCurrent(project, serviceType, enabled, nil)
}

func (s *Supervisor) setEnabledIfCurrent(project, serviceType string, enabled bool, expected *managedInstance) error {
	return s.cfgMgr.Update(func(c *config.Config) error {
		// The old service may have been replaced while waiting for Stop or
		// startup cancellation. Never write its preference over the new start.
		if expected != nil {
			s.mu.RLock()
			current := s.instances[instanceKey{project: project, service: serviceType}]
			s.mu.RUnlock()
			if current != expected {
				return ErrStopScopeChanged
			}
		}
		p, ok := c.Projects[project]
		if !ok {
			return nil
		}
		if p.Services == nil {
			p.Services = make(map[string]config.ServiceConfig)
		}
		sc := p.Services[serviceType]
		sc.Enabled = enabled
		p.Services[serviceType] = sc
		c.Projects[project] = p
		return nil
	})
}

func defaultServiceConfig(meta ServiceMeta) config.ServiceConfig {
	return config.ServiceConfig{
		Enabled: false,
		Host:    meta.DefaultHost,
		Port:    meta.DefaultPort,
		Options: mergeDefaults(meta, nil),
	}
}

func mergeDefaults(meta ServiceMeta, raw map[string]any) map[string]any {
	out := make(map[string]any, len(meta.Options))
	for _, opt := range meta.Options {
		out[opt.Key] = opt.Default
	}
	for k, v := range raw {
		out[k] = v
	}
	return out
}
