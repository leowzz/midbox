package core

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/leo/midbox/internal/config"
)

type preparedStart struct {
	key          instanceKey
	project      string
	serviceType  string
	svcCfg       config.ServiceConfig
	mergedOpts   map[string]any
	dataDir      string
	resolvedAddr string
	inst         *managedInstance
	startDone    chan struct{}
	startedAt    time.Time
}

type existingStart struct {
	inst *managedInstance
	done chan struct{}
}

func (s *Supervisor) prepareStart(project, serviceType string) (*preparedStart, *existingStart, error) {
	meta, ok := s.registry.Meta(serviceType)
	if !ok {
		return nil, nil, fmt.Errorf("middleware %q is not registered", serviceType)
	}

	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[project]
	if !ok {
		return nil, nil, fmt.Errorf("project %q does not exist", project)
	}

	svcCfg, hasCfg := proj.Services[serviceType]
	if !hasCfg {
		svcCfg = defaultServiceConfig(meta)
	}
	if svcCfg.Host == "" {
		svcCfg.Host = meta.DefaultHost
	}
	if svcCfg.Port <= 0 {
		svcCfg.Port = meta.DefaultPort
	}
	mergedOpts := mergeDefaults(meta, svcCfg.Options)
	key := instanceKey{project: project, service: serviceType}

	// Auto-increment port if the service has no explicit config yet, in ephemeral auto-port mode,
	// or when the service opts into AutoIncrementPortOnConflict and the target port is already occupied.
	if s.isAutoPortOnConflict() || shouldAutoIncrementOnStart(meta, hasCfg && svcCfg.Port > 0) {
		s.mu.RLock()
		hasManagedCollision := s.portCollisionLocked(key, svcCfg.Host, svcCfg.Port) != nil
		s.mu.RUnlock()
		if hasManagedCollision || !isTCPPortAvailable(svcCfg.Host, svcCfg.Port) {
			used := s.collectUsedPorts(&cfg, s.registry.List(), &key)
			used[svcCfg.Port] = true
			if nextPort, err := allocateAvailablePort(used, svcCfg.Host, svcCfg.Port+1); err == nil {
				s.logger.Info("port unavailable, auto-incremented service port",
					"project", project,
					"service", serviceType,
					"from_port", svcCfg.Port,
					"to_port", nextPort,
				)
				svcCfg.Port = nextPort
			}
		}
	}
	resolvedAddr := fmt.Sprintf("%s:%d", svcCfg.Host, svcCfg.Port)

	s.mu.Lock()
	if cur, exists := s.instances[key]; exists {
		if cur.state == StateRunning {
			s.mu.Unlock()
			return nil, nil, nil
		}
		if cur.state == StateStarting && cur.startDone != nil {
			done := cur.startDone
			s.mu.Unlock()
			return nil, &existingStart{inst: cur, done: done}, nil
		}
	}
	// Guard against port collisions among managed running services.
	if err := s.portCollisionLocked(key, svcCfg.Host, svcCfg.Port); err != nil {
		if existing, ok := s.instances[key]; ok {
			existing.state = StateError
			existing.lastError = err.Error()
			existing.startedAt = nil
		} else {
			s.instances[key] = &managedInstance{
				state:     StateError,
				host:      svcCfg.Host,
				port:      svcCfg.Port,
				dataDir:   filepath.Join(cfg.DataDir, project, serviceType),
				options:   mergedOpts,
				lastError: err.Error(),
			}
		}
		s.mu.Unlock()
		return nil, nil, err
	}
	svc, err := s.registry.New(serviceType)
	if err != nil {
		s.mu.Unlock()
		return nil, nil, err
	}
	dataDir := filepath.Join(cfg.DataDir, project, serviceType)
	startDone := make(chan struct{})
	inst := &managedInstance{
		id:        rand.Text(),
		service:   svc,
		state:     StateStarting,
		host:      svcCfg.Host,
		port:      svcCfg.Port,
		dataDir:   dataDir,
		options:   mergedOpts,
		startDone: startDone,
	}
	s.instances[key] = inst
	s.mu.Unlock()

	return &preparedStart{
		key:          key,
		project:      project,
		serviceType:  serviceType,
		svcCfg:       svcCfg,
		mergedOpts:   mergedOpts,
		dataDir:      dataDir,
		resolvedAddr: resolvedAddr,
		inst:         inst,
		startDone:    startDone,
		startedAt:    time.Now(),
	}, nil, nil
}

func (s *Supervisor) executePreparedStart(parentCtx context.Context, prep *preparedStart) (retErr error) {
	startCtx, startCancel := context.WithCancel(parentCtx)
	s.mu.Lock()
	prep.inst.startCancel = startCancel
	prep.inst.startAbortReason = ""
	s.mu.Unlock()

	defer func() {
		startCancel()
		s.mu.Lock()
		prep.inst.startErr = retErr
		prep.inst.startDone = nil
		prep.inst.startCancel = nil
		s.mu.Unlock()
		close(prep.startDone)

		if retErr != nil && !errors.Is(retErr, ErrStartupPaused) && !errors.Is(retErr, ErrStartupCancelled) {
			attrs := map[string]any{
				"midbox.project": prep.project,
				"midbox.service": prep.serviceType,
			}
			if prep.resolvedAddr != "" {
				attrs["midbox.addr"] = prep.resolvedAddr
			}
			s.emitLifecycleTelemetry(parentCtx, "start_service", prep.startedAt, attrs, retErr)
		}
	}()

	if err := os.MkdirAll(prep.dataDir, 0o755); err != nil {
		s.setError(prep.key, err)
		return fmt.Errorf("prepare data dir: %w", err)
	}

	startOpts := StartOptions{
		Project:   prep.project,
		Host:      prep.svcCfg.Host,
		Port:      prep.svcCfg.Port,
		DataDir:   prep.dataDir,
		Options:   prep.mergedOpts,
		TLSConfig: s.ServerTLSConfig(),
		Logger:    NewServiceLogger(s.telemetry, prep.project, prep.serviceType, s.version),
	}
	if err := prep.inst.service.Start(startCtx, startOpts); err != nil {
		s.mu.Lock()
		abortReason := prep.inst.startAbortReason
		if abortReason == "paused" || abortReason == "cancelled" {
			prep.inst.state = StateStopped
			prep.inst.lastError = ""
			prep.inst.startedAt = nil
			s.mu.Unlock()
			if abortReason == "paused" {
				s.logger.Info("service startup paused", "project", prep.project, "service", prep.serviceType)
				return ErrStartupPaused
			}
			s.logger.Info("service startup cancelled", "project", prep.project, "service", prep.serviceType)
			return ErrStartupCancelled
		}
		s.mu.Unlock()

		cleaned := cleanStartError(prep.resolvedAddr, err)
		s.setError(prep.key, cleaned)
		return cleaned
	}

	_ = s.cfgMgr.Update(func(c *config.Config) error {
		p := c.Projects[prep.project]
		if p.Services == nil {
			p.Services = make(map[string]config.ServiceConfig)
		}
		sc := p.Services[prep.serviceType]
		sc.Enabled = true
		sc.Host = prep.svcCfg.Host
		sc.Port = prep.svcCfg.Port
		sc.Options = prep.mergedOpts
		p.Services[prep.serviceType] = sc
		c.Projects[prep.project] = p
		return nil
	})

	now := time.Now()
	s.mu.Lock()
	prep.inst.state = StateRunning
	prep.inst.lastError = ""
	prep.inst.startedAt = &now
	s.mu.Unlock()

	if sink, ok := prep.inst.service.(TelemetrySink); ok {
		s.telemetry.Attach(prep.project+"/"+prep.serviceType, sink)
	}

	s.emitLifecycleTelemetry(parentCtx, "start_service", prep.startedAt, map[string]any{
		"midbox.project": prep.project,
		"midbox.service": prep.serviceType,
		"midbox.addr":    prep.resolvedAddr,
	}, nil)
	s.logger.InfoContext(contextWithSkipTelemetryLog(parentCtx), "service started", "project", prep.project, "service", prep.serviceType, "addr", prep.resolvedAddr)
	return nil
}

// StartServiceAsync transitions the service into StateStarting synchronously and runs
// the potentially long-running startup (e.g. runtime download) in the background.
// Returns (alreadyRunning, err).
func (s *Supervisor) StartServiceAsync(project, serviceType string) (bool, error) {
	prep, existing, err := s.prepareStart(project, serviceType)
	if err != nil {
		return false, err
	}
	if existing != nil {
		return false, nil
	}
	if prep == nil {
		return true, nil
	}
	go func() {
		if startErr := s.executePreparedStart(s.shutdownCtx, prep); startErr != nil &&
			!errors.Is(startErr, ErrStartupPaused) &&
			!errors.Is(startErr, ErrStartupCancelled) {
			s.logger.Warn("async service start failed", "project", project, "service", serviceType, "err", startErr)
		}
	}()
	return false, nil
}

// RestartServiceAsync stops a running service synchronously and kicks off StartServiceAsync.
func (s *Supervisor) RestartServiceAsync(ctx context.Context, project, serviceType string) error {
	if err := s.stopService(ctx, project, serviceType, false); err != nil {
		return err
	}
	_, err := s.StartServiceAsync(project, serviceType)
	return err
}

// PauseServiceStart pauses an in-flight startup (such as a runtime download) while
// preserving partial download state on disk for later resumption.
func (s *Supervisor) PauseServiceStart(project, serviceType string) error {
	if _, ok := s.registry.Meta(serviceType); !ok {
		return fmt.Errorf("middleware %q is not registered", serviceType)
	}
	key := instanceKey{project: project, service: serviceType}

	s.mu.Lock()
	inst, exists := s.instances[key]
	if !exists || inst.state != StateStarting || inst.startCancel == nil {
		s.mu.Unlock()
		return nil
	}
	inst.startAbortReason = "paused"
	cancel := inst.startCancel
	done := inst.startDone
	s.mu.Unlock()

	cancel()
	if done != nil {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}

// CancelServiceStart aborts an in-flight or paused startup and discards any incomplete
// partial runtime downloads on disk, resetting the service cleanly to StateStopped.
func (s *Supervisor) CancelServiceStart(project, serviceType string) error {
	meta, ok := s.registry.Meta(serviceType)
	if !ok {
		return fmt.Errorf("middleware %q is not registered", serviceType)
	}
	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[project]
	if !ok {
		return fmt.Errorf("project %q does not exist", project)
	}
	key := instanceKey{project: project, service: serviceType}

	var svc Service
	s.mu.Lock()
	inst, exists := s.instances[key]
	if exists {
		svc = inst.service
		if inst.state == StateStarting && inst.startCancel != nil {
			inst.startAbortReason = "cancelled"
			cancel := inst.startCancel
			done := inst.startDone
			s.mu.Unlock()
			cancel()
			if done != nil {
				select {
				case <-done:
				case <-time.After(5 * time.Second):
				}
			}
			s.mu.Lock()
		}
		if cur, ok := s.instances[key]; ok && cur.state != StateRunning {
			cur.state = StateStopped
			cur.lastError = ""
			cur.startedAt = nil
		}
	}
	s.mu.Unlock()

	// Discard any incomplete partial download artifacts on disk.
	svcCfg := proj.Services[serviceType]
	mergedOpts := mergeDefaults(meta, svcCfg.Options)
	dataDir := filepath.Join(cfg.DataDir, project, serviceType)

	var discarder StartupCacheDiscarder
	if svc != nil {
		discarder, _ = svc.(StartupCacheDiscarder)
	} else if meta.ManagedRuntime {
		if probe, err := s.registry.New(serviceType); err == nil {
			discarder, _ = probe.(StartupCacheDiscarder)
		}
	}
	if discarder != nil {
		if err := discarder.DiscardStartupCache(dataDir, mergedOpts); err != nil {
			return err
		}
	}
	return nil
}
