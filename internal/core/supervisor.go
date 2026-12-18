package core

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/config"
)

var validProjectName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,31}$`)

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
}

// ProjectSummary summarizes a configured namespace and its active/remembered services.
type ProjectSummary struct {
	Name            string   `json:"name"`
	Description     string   `json:"description,omitempty"`
	Active          bool     `json:"active"`
	RunningCount    int      `json:"running_count"`
	EnabledCount    int      `json:"enabled_count"`
	EnabledServices []string `json:"enabled_services"`
	TotalCount      int      `json:"total_count"`
	ConfigPath      string   `json:"config_path"`
}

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
	Goroutines          int     `json:"goroutines"`
	UptimeSeconds       int64   `json:"uptime_seconds"`
	ConfigPath          string  `json:"config_path"`
	NamespacesDir       string  `json:"namespaces_dir"`
	NamespaceConfigPath string  `json:"namespace_config_path"`
	DataDir             string  `json:"data_dir"`
	TLSCACertPath       string  `json:"tls_ca_cert,omitempty"`
}

// Supervisor orchestrates middleware lifecycles across isolated projects.
type Supervisor struct {
	mu          sync.RWMutex
	cfgMgr      *config.Manager
	registry    *Registry
	logger      *slog.Logger
	version     string
	startedAt   time.Time
	instances   map[instanceKey]*managedInstance
	telemetry   *TelemetryHub
	tlsMgr      *TLSManager
	opsSampleMu sync.Mutex
	opsSamples  map[instanceKey]opsRateSample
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

// StartProjectEnabled starts all services remembered as enabled=true inside the given namespace.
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
	for _, svcType := range svcNames {
		if _, ok := s.registry.Meta(svcType); !ok {
			s.logger.Warn("skipping unregistered service in config", "project", projectName, "service", svcType)
			continue
		}
		if err := s.StartService(ctx, projectName, svcType); err != nil {
			s.logger.Warn("failed to auto-start service", "project", projectName, "service", svcType, "err", err)
		}
	}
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
	resolvedAddr = fmt.Sprintf("%s:%d", svcCfg.Host, svcCfg.Port)

	key := instanceKey{project: project, service: serviceType}

	s.mu.Lock()
	if cur, exists := s.instances[key]; exists && cur.state == StateRunning {
		s.mu.Unlock()
		return nil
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
	inst := &managedInstance{
		service: svc,
		state:   StateStarting,
		host:    svcCfg.Host,
		port:    svcCfg.Port,
		dataDir: dataDir,
		options: mergedOpts,
	}
	s.instances[key] = inst
	s.mu.Unlock()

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
	var collisionErr error
	if wasRunning {
		collisionErr = s.portCollisionLocked(key, host, port)
	}
	s.mu.RUnlock()
	if collisionErr != nil {
		return collisionErr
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
		sc.Options = mergeDefaults(meta, options)
		p.Services[serviceType] = sc
		c.Projects[project] = p
		return nil
	}); err != nil {
		return err
	}

	if wasRunning {
		if err := s.RestartService(ctx, project, serviceType); err != nil {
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
			_ = s.StartService(ctx, project, serviceType)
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

// InspectService delegates a console inspection/command action to a running service.
func (s *Supervisor) InspectService(ctx context.Context, project, serviceType, action string, params map[string]any) (any, error) {
	s.mu.RLock()
	inst, exists := s.instances[instanceKey{project: project, service: serviceType}]
	s.mu.RUnlock()
	if !exists || inst.state != StateRunning {
		return nil, fmt.Errorf("service %s/%s is not running", project, serviceType)
	}
	inspector, ok := inst.service.(Inspector)
	if !ok {
		return nil, fmt.Errorf("service %q does not support console inspection", serviceType)
	}
	return inspector.Inspect(ctx, action, params)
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
			TotalCount:      len(metas),
			ConfigPath:      s.cfgMgr.NamespacePath(name),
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
		if _, exists := c.Projects[name]; exists {
			return fmt.Errorf("project %q already exists", name)
		}
		usedPorts := make(map[int]bool)
		for _, p := range c.Projects {
			for _, m := range metas {
				if sc, ok := p.Services[m.Type]; ok && sc.Port > 0 {
					usedPorts[sc.Port] = true
				} else {
					usedPorts[m.DefaultPort] = true
				}
			}
			for _, sc := range p.Services {
				if sc.Port > 0 {
					usedPorts[sc.Port] = true
				}
			}
		}
		s.mu.RLock()
		for _, inst := range s.instances {
			if inst.state == StateRunning && inst.port > 0 {
				usedPorts[inst.port] = true
			}
		}
		s.mu.RUnlock()
		svcs := make(map[string]config.ServiceConfig, len(metas))
		for _, m := range metas {
			port := m.DefaultPort
			for usedPorts[port] {
				port++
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
			for _, m := range metas {
				sc, exists := proj.Services[m.Type]
				if !exists {
					sc = defaultServiceConfig(m)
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
		if inst, ok := s.instances[instanceKey{project: project, service: meta.Type}]; ok {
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
		out = append(out, snap)
	}
	return out, nil
}

// Overview returns aggregated telemetry across all running services.
func (s *Supervisor) Overview() SystemOverview {
	cfg := s.cfgMgr.Snapshot()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	s.mu.RLock()
	running := 0
	var totalOps, totalConns int64
	var opsPerSec float64
	for key, inst := range s.instances {
		if key.project != cfg.ActiveProject || inst.state != StateRunning {
			continue
		}
		running++
		m := inst.service.Metrics()
		totalOps += m.TotalOps
		totalConns += m.Connections
		opsPerSec += m.OpsPerSec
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
		MemoryMB:            float64(mem.Alloc) / (1024 * 1024),
		Goroutines:          runtime.NumGoroutine(),
		UptimeSeconds:       int64(time.Since(s.startedAt).Seconds()),
		ConfigPath:          s.cfgMgr.Path(),
		NamespacesDir:       s.cfgMgr.NamespacesDir(),
		NamespaceConfigPath: s.cfgMgr.NamespacePath(cfg.ActiveProject),
		DataDir:             cfg.DataDir,
		TLSCACertPath:       s.TLSCACertPath(),
	}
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
