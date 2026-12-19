package core

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/config"
)

type instanceKey struct {
	project string
	service string
}

type managedInstance struct {
	service          Service
	state            ServiceState
	lastError        string
	startedAt        *time.Time
	host             string
	port             int
	dataDir          string
	options          map[string]any
	startDone        chan struct{}
	startErr         error
	startCancel      context.CancelFunc
	startAbortReason string // "" | "paused" | "cancelled"
}

// Supervisor orchestrates middleware lifecycles across isolated projects.
type Supervisor struct {
	mu                 sync.RWMutex
	cfgMgr             *config.Manager
	registry           *Registry
	logger             *slog.Logger
	version            string
	startedAt          time.Time
	shutdownCtx        context.Context
	shutdownCancel     context.CancelFunc
	instances          map[instanceKey]*managedInstance
	telemetry          *TelemetryHub
	tlsMgr             *TLSManager
	selfResAttrsOnce   sync.Once
	selfResAttrs       map[string]any
	opsSampleMu        sync.Mutex
	opsSamples         map[instanceKey]opsRateSample
	serviceMetricAttrs map[instanceKey]map[string]any
}

// NewSupervisor creates the control plane orchestrator.
func NewSupervisor(cfgMgr *config.Manager, registry *Registry, logger *slog.Logger, version string) *Supervisor {
	if logger == nil {
		logger = slog.Default()
	}
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	s := &Supervisor{
		cfgMgr:         cfgMgr,
		registry:       registry,
		logger:         logger,
		version:        version,
		startedAt:      time.Now(),
		shutdownCtx:    shutdownCtx,
		shutdownCancel: shutdownCancel,
		instances:      make(map[instanceKey]*managedInstance),
		opsSamples:     make(map[instanceKey]opsRateSample),
	}
	s.telemetry = NewTelemetryHub(s.collectSelfMonitorMetrics)
	s.logger = WrapLoggerWithTelemetry(logger, s)
	cfg := cfgMgr.Snapshot()
	if mgr, err := NewTLSManager(cfg.DataDir, cfg.TLSCert, cfg.TLSKey); err != nil {
		s.logger.Warn("failed to initialize TLS manager, falling back to in-memory dev CA", "err", err)
	} else {
		s.tlsMgr = mgr
	}
	s.reconcileNamespacePorts()
	return s
}

// ServerTLSConfig returns a permissive dev *tls.Config for auto-TLS listeners.
func (s *Supervisor) ServerTLSConfig(nextProtos ...string) *tls.Config {
	if s != nil && s.tlsMgr != nil {
		return s.tlsMgr.ServerTLSConfig(nextProtos...)
	}
	return DefaultServerTLSConfig(nextProtos...)
}

// TLSCACertPath returns the on-disk PEM path of MidBox's Dev Root CA certificate.
func (s *Supervisor) TLSCACertPath() string {
	if s != nil && s.tlsMgr != nil {
		return s.tlsMgr.CACertPath()
	}
	return ""
}

// TLSCACertPEM returns the PEM-encoded Dev Root CA certificate bytes.
func (s *Supervisor) TLSCACertPEM() []byte {
	if s != nil && s.tlsMgr != nil {
		return s.tlsMgr.CACertPEM()
	}
	return nil
}

// Registry exposes the plugin registry.
func (s *Supervisor) Registry() *Registry {
	return s.registry
}

// ConfigSnapshot returns the current configuration snapshot.
func (s *Supervisor) ConfigSnapshot() config.Config {
	return s.cfgMgr.Snapshot()
}

// StartEnabled starts all services marked enabled across configured namespaces,
// prioritizing the active namespace first so it wins any overlapping ports.
func (s *Supervisor) StartEnabled(ctx context.Context) {
	cfg := s.cfgMgr.Snapshot()
	if cfg.ActiveProject != "" {
		s.StartProjectEnabled(ctx, cfg.ActiveProject)
	}
	names := make([]string, 0, len(cfg.Projects))
	for name := range cfg.Projects {
		if name != cfg.ActiveProject {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		s.StartProjectEnabled(ctx, name)
	}
}

// StartProjectEnabled starts all services remembered as enabled=true inside the given namespace
// concurrently so a slow-starting service (e.g. downloading a native PostgreSQL runtime) never
// blocks other middlewares in the same namespace.
func (s *Supervisor) StartProjectEnabled(ctx context.Context, projectName string) {
	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[projectName]
	if !ok {
		return
	}
	svcNames := make([]string, 0, len(proj.Services))
	for svcType, svcCfg := range proj.Services {
		if svcCfg.Enabled {
			svcNames = append(svcNames, svcType)
		}
	}
	sort.Strings(svcNames)

	var wg sync.WaitGroup
	for _, svcType := range svcNames {
		if _, ok := s.registry.Meta(svcType); !ok {
			s.logger.Warn("skipping unregistered service in config", "project", projectName, "service", svcType)
			continue
		}
		wg.Add(1)
		go func(svc string) {
			defer wg.Done()
			if err := s.StartService(ctx, projectName, svc); err != nil {
				s.logger.Warn("failed to auto-start service", "project", projectName, "service", svc, "err", err)
			}
		}(svcType)
	}
	wg.Wait()
}

// Shutdown gracefully stops every running middleware instance.
func (s *Supervisor) Shutdown(ctx context.Context) {
	if s.shutdownCancel != nil {
		s.shutdownCancel()
	}
	s.mu.RLock()
	keys := make([]instanceKey, 0, len(s.instances))
	for k, inst := range s.instances {
		if inst.state == StateRunning || inst.state == StateStarting {
			keys = append(keys, k)
		}
	}
	s.mu.RUnlock()

	for _, k := range keys {
		if err := s.stopService(ctx, k.project, k.service, false); err != nil {
			s.logger.Warn("error stopping service during shutdown", "project", k.project, "service", k.service, "err", err)
		}
	}
	s.telemetry.Close()
}

// StartService launches a middleware instance inside the specified project.
func (s *Supervisor) StartService(ctx context.Context, project, serviceType string) error {
	start := time.Now()
	prep, existing, err := s.prepareStart(project, serviceType)
	if err != nil {
		s.emitLifecycleTelemetry(ctx, "start_service", start, map[string]any{
			"midbox.project": project,
			"midbox.service": serviceType,
		}, err)
		return err
	}
	if existing != nil {
		select {
		case <-existing.done:
			s.mu.RLock()
			startErr := existing.inst.startErr
			s.mu.RUnlock()
			return startErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if prep == nil {
		return nil
	}
	return s.executePreparedStart(ctx, prep)
}

// StopService stops a running middleware instance and persists enabled=false.
func (s *Supervisor) StopService(ctx context.Context, project, serviceType string) error {
	return s.stopService(ctx, project, serviceType, true)
}

func (s *Supervisor) stopService(ctx context.Context, project, serviceType string, persistDisable bool) error {
	start := time.Now()
	key := instanceKey{project: project, service: serviceType}

	s.mu.Lock()
	inst, exists := s.instances[key]
	if !exists || inst.state == StateStopped || inst.service == nil {
		if exists && inst.service == nil {
			inst.state = StateStopped
			inst.lastError = ""
			inst.startedAt = nil
		}
		s.mu.Unlock()
		if persistDisable {
			_ = s.setEnabled(project, serviceType, false)
		}
		return nil
	}
	if inst.state == StateStarting && inst.startCancel != nil {
		inst.startAbortReason = "cancelled"
		cancel := inst.startCancel
		done := inst.startDone
		s.mu.Unlock()
		cancel()
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
		if persistDisable {
			_ = s.setEnabled(project, serviceType, false)
		}
		return nil
	}
	svc := inst.service
	s.mu.Unlock()

	if _, ok := svc.(TelemetrySink); ok {
		s.telemetry.Detach(project + "/" + serviceType)
	}

	err := svc.Stop(ctx)

	s.mu.Lock()
	inst.state = StateStopped
	inst.startedAt = nil
	if err != nil {
		inst.lastError = err.Error()
	} else {
		inst.lastError = ""
	}
	s.mu.Unlock()

	if persistDisable {
		_ = s.setEnabled(project, serviceType, false)
	}
	s.emitLifecycleTelemetry(ctx, "stop_service", start, map[string]any{
		"midbox.project": project,
		"midbox.service": serviceType,
	}, err)
	s.logger.InfoContext(contextWithSkipTelemetryLog(ctx), "service stopped", "project", project, "service", serviceType)
	return err
}

// RestartService stops and restarts a middleware instance.
func (s *Supervisor) RestartService(ctx context.Context, project, serviceType string) error {
	if err := s.stopService(ctx, project, serviceType, false); err != nil {
		return err
	}
	return s.StartService(ctx, project, serviceType)
}

func (s *Supervisor) portCollisionLocked(self instanceKey, host string, port int) error {
	for otherKey, other := range s.instances {
		if otherKey == self || other.state != StateRunning {
			continue
		}
		if other.port == port && (other.host == host || other.host == "0.0.0.0" || host == "0.0.0.0") {
			return fmt.Errorf("port %d is already in use by %s/%s", port, otherKey.project, otherKey.service)
		}
	}
	return nil
}

// StartAllServices starts every registered middleware in project that is not already running.
func (s *Supervisor) StartAllServices(ctx context.Context, project string) ([]string, map[string]string, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	if _, ok := cfg.Projects[project]; !ok {
		return nil, nil, fmt.Errorf("project %q does not exist", project)
	}

	metas := s.registry.List()
	started := make([]string, 0, len(metas))
	errs := make(map[string]string)
	for _, m := range metas {
		s.mu.RLock()
		inst, exists := s.instances[instanceKey{project: project, service: m.Type}]
		running := exists && inst.state == StateRunning
		s.mu.RUnlock()
		if running {
			continue
		}
		if err := s.StartService(ctx, project, m.Type); err != nil {
			errs[m.Type] = err.Error()
		} else {
			started = append(started, m.Type)
		}
	}
	return started, errs, nil
}

// StopAllServices stops every running middleware in project and persists enabled=false.
func (s *Supervisor) StopAllServices(ctx context.Context, project string) ([]string, map[string]string, error) {
	cfg := s.cfgMgr.Snapshot()
	if project == "" {
		project = cfg.ActiveProject
	}
	if _, ok := cfg.Projects[project]; !ok {
		return nil, nil, fmt.Errorf("project %q does not exist", project)
	}

	metas := s.registry.List()
	stopped := make([]string, 0, len(metas))
	errs := make(map[string]string)
	for _, m := range metas {
		s.mu.RLock()
		inst, exists := s.instances[instanceKey{project: project, service: m.Type}]
		running := exists && (inst.state == StateRunning || inst.state == StateStarting)
		s.mu.RUnlock()
		if !running {
			continue
		}
		if err := s.StopService(ctx, project, m.Type); err != nil {
			errs[m.Type] = err.Error()
		} else {
			stopped = append(stopped, m.Type)
		}
	}
	return stopped, errs, nil
}

type formattedStartError struct {
	msg string
	err error
}

func (e *formattedStartError) Error() string { return e.msg }
func (e *formattedStartError) Unwrap() error { return e.err }

func cleanStartError(addr string, err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	// Avoid double prefix like "listen 127.0.0.1:9200: listen tcp 127.0.0.1:9200: bind: ..."
	if prefix := "listen " + addr + ": "; strings.HasPrefix(msg, prefix) && strings.HasPrefix(msg[len(prefix):], "listen ") {
		msg = msg[len(prefix):]
	}
	if strings.Contains(msg, "address already in use") {
		return &formattedStartError{
			msg: fmt.Sprintf("%s is already in use (port conflict)", addr),
			err: err,
		}
	}
	if msg != err.Error() {
		return &formattedStartError{msg: msg, err: err}
	}
	return err
}

func (s *Supervisor) setError(key instanceKey, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if inst, ok := s.instances[key]; ok {
		inst.state = StateError
		inst.lastError = err.Error()
		inst.startedAt = nil
	}
}
