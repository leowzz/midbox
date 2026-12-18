package core

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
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
	service   Service
	state     ServiceState
	lastError string
	startedAt *time.Time
	host      string
	port      int
	dataDir   string
	options   map[string]any
	startDone chan struct{}
	startErr  error
}

// Supervisor orchestrates middleware lifecycles across isolated projects.
type Supervisor struct {
	mu                 sync.RWMutex
	cfgMgr             *config.Manager
	registry           *Registry
	logger             *slog.Logger
	version            string
	startedAt          time.Time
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
	s := &Supervisor{
		cfgMgr:     cfgMgr,
		registry:   registry,
		logger:     logger,
		version:    version,
		startedAt:  time.Now(),
		instances:  make(map[instanceKey]*managedInstance),
		opsSamples: make(map[instanceKey]opsRateSample),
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
func (s *Supervisor) StartService(ctx context.Context, project, serviceType string) (retErr error) {
	start := time.Now()
	var resolvedAddr string
	defer func() {
		if retErr != nil {
			attrs := map[string]any{"midbox.project": project, "midbox.service": serviceType}
			if resolvedAddr != "" {
				attrs["midbox.addr"] = resolvedAddr
			}
			s.emitLifecycleTelemetry(ctx, "start_service", start, attrs, retErr)
		}
	}()
	meta, ok := s.registry.Meta(serviceType)
	if !ok {
		return fmt.Errorf("middleware %q is not registered", serviceType)
	}

	cfg := s.cfgMgr.Snapshot()
	proj, ok := cfg.Projects[project]
	if !ok {
		return fmt.Errorf("project %q does not exist", project)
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

	// Auto-increment port if the service has no explicit config yet, or for services
	// like postgres when the target port is already occupied (managed or external OS).
	if shouldAutoIncrementOnStart(serviceType, hasCfg && svcCfg.Port > 0) {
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
	resolvedAddr = fmt.Sprintf("%s:%d", svcCfg.Host, svcCfg.Port)

	s.mu.Lock()
	if cur, exists := s.instances[key]; exists {
		if cur.state == StateRunning {
			s.mu.Unlock()
			return nil
		}
		if cur.state == StateStarting && cur.startDone != nil {
			done := cur.startDone
			s.mu.Unlock()
			select {
			case <-done:
				s.mu.RLock()
				startErr := cur.startErr
				s.mu.RUnlock()
				return startErr
			case <-ctx.Done():
				return ctx.Err()
			}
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
		return err
	}
	svc, err := s.registry.New(serviceType)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	dataDir := filepath.Join(cfg.DataDir, project, serviceType)
	startDone := make(chan struct{})
	inst := &managedInstance{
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

	defer func() {
		s.mu.Lock()
		inst.startErr = retErr
		inst.startDone = nil
		s.mu.Unlock()
		close(startDone)
	}()

	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		s.setError(key, err)
		return fmt.Errorf("prepare data dir: %w", err)
	}

	startOpts := StartOptions{
		Project:   project,
		Host:      svcCfg.Host,
		Port:      svcCfg.Port,
		DataDir:   dataDir,
		Options:   mergedOpts,
		TLSConfig: s.ServerTLSConfig(),
		Logger:    NewServiceLogger(s.telemetry, project, serviceType, s.version),
	}
	if err := svc.Start(ctx, startOpts); err != nil {
		cleaned := cleanStartError(resolvedAddr, err)
		s.setError(key, cleaned)
		return cleaned
	}

	now := time.Now()
	s.mu.Lock()
	inst.state = StateRunning
	inst.lastError = ""
	inst.startedAt = &now
	s.mu.Unlock()

	if sink, ok := svc.(TelemetrySink); ok {
		s.telemetry.Attach(project+"/"+serviceType, sink)
	}

	_ = s.cfgMgr.Update(func(c *config.Config) error {
		p := c.Projects[project]
		if p.Services == nil {
			p.Services = make(map[string]config.ServiceConfig)
		}
		sc := p.Services[serviceType]
		sc.Enabled = true
		sc.Host = svcCfg.Host
		sc.Port = svcCfg.Port
		sc.Options = mergedOpts
		p.Services[serviceType] = sc
		c.Projects[project] = p
		return nil
	})

	s.emitLifecycleTelemetry(ctx, "start_service", start, map[string]any{
		"midbox.project": project,
		"midbox.service": serviceType,
		"midbox.addr":    resolvedAddr,
	}, nil)
	s.logger.InfoContext(contextWithSkipTelemetryLog(ctx), "service started", "project", project, "service", serviceType, "addr", resolvedAddr)
	return nil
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

// UpdateServiceConfig updates host/port/options for a service, restarting it if currently running.
func (s *Supervisor) UpdateServiceConfig(ctx context.Context, project, serviceType, host string, port int, options map[string]any) (retErr error) {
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
		return fmt.Errorf("middleware %q is not registered", serviceType)
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid port %d", port)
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
		return collisionErr
	}

	// Capture current persisted options so services implementing ConfigChangePreparer
	// can automatically protect state (e.g. snapshot before switching PG major versions).
	snapCfg := s.cfgMgr.Snapshot()
	projSnap, ok := snapCfg.Projects[project]
	if !ok {
		return fmt.Errorf("project %q does not exist", project)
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
			return fmt.Errorf("prepare %s config update: %w", serviceType, prepErr)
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
		return err
	}

	if wasRunning {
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
			return err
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
	return nil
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

func (s *Supervisor) setEnabled(project, serviceType string, enabled bool) error {
	return s.cfgMgr.Update(func(c *config.Config) error {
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
