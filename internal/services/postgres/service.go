package postgres

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
	pgRuntime "github.com/leo/midbox/internal/runtime"
	"github.com/leo/midbox/internal/snapshot"
)

const (
	defaultPGVersion        = "18"
	defaultPGDatabase       = "midbox"
	defaultPGUsername       = "postgres"
	defaultPGSharedBuffers  = "32MB"
	defaultPGMaxConnections = 50
)

// Service implements MidBox's Managed Native PostgreSQL middleware with CoW snapshots.
type Service struct {
	lifecycleMu sync.Mutex

	mu                sync.RWMutex
	opts              core.StartOptions
	logger            *core.ServiceLogger
	runtimeMgr        *pgRuntime.Manager
	snapMgr           *snapshot.Manager
	resolved          *pgRuntime.Resolved
	proc              *pgProcess
	tlsEnabled        bool
	version           string
	serverVersion     string
	database          string
	username          string
	binaryDir         string
	downloadURL       string
	autoDownload      bool
	sharedBuffers     string
	maxConnections    int
	durability        string
	extensions        []string
	sharedPreloadLibs []string
	customConf        []pgConfKV
	startedAt         time.Time
	quiesced          bool
	quiesceDone       chan struct{}

	running            atomic.Bool
	snapshotGeneration atomic.Uint64
	conns              atomic.Int64
	totalOps           atomic.Int64
	errorCount         atomic.Int64
	opsPerSec          atomic.Uint64
	storageBytes       atomic.Int64
	memoryBytes        atomic.Int64
	cpuHundredths      atomic.Int64
	procCount          atomic.Int32

	stopCh chan struct{}
	wg     sync.WaitGroup

	telemetryMu     sync.Mutex
	telemetryClient *WireClient

	startupMu   sync.RWMutex
	startupProg *core.StartupProgress
}

// New creates a new unstarted Managed Native PostgreSQL middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:                        "postgres",
		DisplayName:                 "PostgreSQL",
		Category:                    "database",
		Engine:                      "Managed Native PG + CoW",
		Protocol:                    "PG Wire v3",
		DefaultHost:                 "127.0.0.1",
		DefaultPort:                 5432,
		Workbench:                   "sql",
		AutoIncrementPortOnConflict: true,
		ManagedRuntime:              true,
		Description:                 "Managed native PostgreSQL instance (PG 16/17/18) with zero-auth dev setup, TLS support, and instant CoW snapshot & rollback.",
		Options: []core.OptionSpec{
			{
				Key:                  "version",
				Label:                "PostgreSQL Version",
				Type:                 "select",
				Default:              defaultPGVersion,
				Choices:              []string{"18", "17", "16"},
				Description:          "Major PostgreSQL version managed by the native runtime engine.",
				AffectsDataDir:       true,
				AutoSnapshotOnChange: true,
			},
			{
				Key:         "database",
				Label:       "Default Database",
				Type:        "string",
				Default:     defaultPGDatabase,
				Description: "Default database automatically created on first boot.",
			},
			{
				Key:         "username",
				Label:       "Superuser Name",
				Type:        "string",
				Default:     defaultPGUsername,
				Description: "Bootstrap PostgreSQL superuser role.",
			},
			{
				Key:         "binary_dir",
				Label:       "Binary Directory",
				Type:        "string",
				Default:     "",
				Description: "Optional local directory containing postgres and initdb binaries.",
			},
			{
				Key:         "download_url",
				Label:       "Custom Download URL",
				Type:        "string",
				Default:     "",
				Description: "Optional custom archive URL (.tar.gz/.tar.xz/.zip/.jar) or GitHub Releases mirror base URL.",
			},
			{
				Key:         "auto_download",
				Label:       "Auto Download Runtime",
				Type:        "bool",
				Default:     true,
				Description: "Automatically download managed PostgreSQL binaries if not cached or installed locally.",
			},
			{
				Key:         "shared_buffers",
				Label:       "Shared Buffers",
				Type:        "string",
				Default:     defaultPGSharedBuffers,
				Description: "PostgreSQL shared_buffers setting (dev-tuned default 32MB).",
			},
			{
				Key:         "max_connections",
				Label:       "Max Connections",
				Type:        "int",
				Default:     defaultPGMaxConnections,
				Description: "Maximum concurrent PostgreSQL connections.",
			},
			{
				Key:         "durability",
				Label:       "Durability Mode",
				Type:        "select",
				Default:     pgDurabilitySafe,
				Choices:     []string{pgDurabilitySafe, pgDurabilityFast},
				Description: "safe enables fsync, synchronous_commit and full_page_writes; fast disables them for disposable dev/CI runs.",
			},
			{
				Key:         "extensions",
				Label:       "Required Extensions",
				Type:        "string",
				Default:     "",
				Description: "Comma-separated PostgreSQL extensions to verify during runtime resolution and auto-create in the default database (e.g. vector,pg_trgm).",
			},
			{
				Key:         "shared_preload_libraries",
				Label:       "Shared Preload Libraries",
				Type:        "string",
				Default:     "",
				Description: "Comma-separated libraries for postgresql.conf shared_preload_libraries (e.g. pg_stat_statements).",
				Advanced:    true,
			},
			{
				Key:         "custom_conf",
				Label:       "Custom postgresql.conf",
				Type:        "string",
				Default:     "",
				Description: "Additional key = value directives appended to postgresql.conf (newline or semicolon separated).",
				Advanced:    true,
			},
		},
	}
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.running.Load() {
		return nil
	}
	if strings.TrimSpace(opts.DataDir) == "" {
		return fmt.Errorf("postgres service requires a non-empty DataDir")
	}

	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.Port <= 0 {
		opts.Port = 5432
	}

	version := optString(opts.Options, "version", defaultPGVersion)
	database := optString(opts.Options, "database", defaultPGDatabase)
	username := optString(opts.Options, "username", defaultPGUsername)
	binaryDir := strings.TrimSpace(optString(opts.Options, "binary_dir", ""))
	downloadURL := strings.TrimSpace(optString(opts.Options, "download_url", ""))
	autoDownload := optBool(opts.Options, "auto_download", true)
	sharedBuffers := optString(opts.Options, "shared_buffers", defaultPGSharedBuffers)
	maxConnections := optInt(opts.Options, "max_connections", defaultPGMaxConnections)
	durability := normalizePGDurability(optString(opts.Options, "durability", pgDurabilitySafe))
	if maxConnections < 5 || maxConnections > 1000 {
		maxConnections = defaultPGMaxConnections
	}
	if err := validatePGIdentName(database); err != nil {
		return fmt.Errorf("invalid default database name %q: %w", database, err)
	}
	if err := validatePGIdentName(username); err != nil {
		return fmt.Errorf("invalid username %q: %w", username, err)
	}
	extras, err := parsePGStartExtras(opts.Options)
	if err != nil {
		return err
	}

	rtMgr := pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	s.beginStartupPhase("connecting", version, 0, true)

	resolved, err := rtMgr.Resolve(ctx, pgRuntime.Spec{
		Engine:             "postgres",
		Version:            version,
		BinaryDir:          binaryDir,
		DownloadURL:        downloadURL,
		AutoDownload:       autoDownload,
		CacheDir:           rtMgr.CacheDir(),
		RequiredExtensions: extras.extensions,
		OnProgress:         s.onRuntimeProgress,
	})
	if err != nil {
		if ctx.Err() != nil {
			s.setStartupProgress(nil)
		} else {
			s.markStartupFailed(version, err)
		}
		return fmt.Errorf("resolve postgres %s runtime: %w", version, err)
	}

	initVer := resolved.Version
	if initVer == "" {
		initVer = version
	}
	s.beginStartupPhase("initializing", initVer, 100, false)

	effectiveMajor := majorVersionToken(resolved.Version)
	if effectiveMajor == "" {
		effectiveMajor = majorVersionToken(version)
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(opts.DataDir, effectiveMajor))
	if err := snapMgr.EnsureActiveDir(); err != nil {
		s.setStartupProgress(nil)
		return fmt.Errorf("prepare postgres active directory: %w", err)
	}

	activeDir := snapMgr.ActiveDir()
	firstInit := !isDataDirInitialized(activeDir)
	if firstInit {
		if err := runInitDB(ctx, resolved.BinDir, activeDir, username, durability, opts.Logger); err != nil {
			s.setStartupProgress(nil)
			return err
		}
	}

	s.mu.Lock()
	s.opts = opts
	s.logger = opts.Logger
	s.runtimeMgr = rtMgr
	s.snapMgr = snapMgr
	s.resolved = resolved
	s.version = version
	s.database = database
	s.username = username
	s.binaryDir = binaryDir
	s.downloadURL = downloadURL
	s.autoDownload = autoDownload
	s.sharedBuffers = sharedBuffers
	s.maxConnections = maxConnections
	s.durability = durability
	s.extensions = extras.extensions
	s.sharedPreloadLibs = extras.sharedPreloadLibs
	s.customConf = extras.customConf
	s.mu.Unlock()

	if err := s.bootProcessLocked(ctx); err != nil {
		s.setStartupProgress(nil)
		return err
	}

	if err := s.ensureDefaultDatabase(ctx); err != nil {
		_ = s.shutdownProcessLocked(context.Background())
		s.setStartupProgress(nil)
		return fmt.Errorf("ensure default database %q: %w", database, err)
	}
	if err := s.ensureExtensions(ctx); err != nil {
		_ = s.shutdownProcessLocked(context.Background())
		s.setStartupProgress(nil)
		return err
	}

	// Capture server_version from PostgreSQL startup parameters.
	s.detectServerVersion(ctx)

	// Automatically capture the initial "clean" system snapshot after first initdb + default DB creation.
	if firstInit {
		if _, err := snapMgr.Get("clean"); err != nil {
			ver := resolved.Version
			if ver == "" {
				ver = version
			}
			_, snapErr := snapMgr.Create(ctx, "clean", snapshot.CreateOptions{
				Description: "Initial clean database state",
				Engine:      "postgres",
				Version:     ver,
				System:      true,
				Overwrite:   false,
				Hooks:       s.quiesceHooksLocked(),
			})
			if snapErr != nil {
				if opts.Logger != nil {
					opts.Logger.Warn("postgres.clean_snapshot", "failed to create initial clean snapshot", map[string]any{
						"error": snapErr.Error(),
					})
				}
				if bootErr := s.recoverProcessAfterSnapshotErrLocked(ctx); bootErr != nil {
					s.endQuiesce()
					s.setStartupProgress(nil)
					return fmt.Errorf("create clean snapshot (%v) and restart failed: %w", snapErr, bootErr)
				}
				s.endQuiesce()
			}
		}
	}

	s.storageBytes.Store(dirSizeBytes(activeDir))
	s.mu.Lock()
	s.startedAt = time.Now()
	s.stopCh = make(chan struct{})
	s.mu.Unlock()
	s.setStartupProgress(nil)
	s.running.Store(true)
	s.refreshProcessResources()

	s.wg.Add(1)
	go s.metricsLoop(s.stopCh)

	if opts.Logger != nil {
		opts.Logger.Info("postgres.started", "managed PostgreSQL ready", map[string]any{
			"host":           opts.Host,
			"port":           opts.Port,
			"version":        s.displayVersion(),
			"runtime_source": resolved.Source,
			"database":       database,
			"tls_enabled":    s.isTLSEnabled(),
		})
	}
	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if !s.running.Load() {
		return nil
	}
	s.running.Store(false)

	s.mu.Lock()
	stopCh := s.stopCh
	s.stopCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	s.wg.Wait()
	s.closeTelemetryClient()
	s.clearProcessResources()

	return s.shutdownProcessLocked(ctx)
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.RLock()
	running := s.running.Load()
	startedAt := s.startedAt
	database := s.database
	version := s.serverVersion
	if version == "" && s.resolved != nil {
		version = s.resolved.Version
	}
	if version == "" {
		version = s.version
	}
	runtimeSource := ""
	if s.resolved != nil {
		runtimeSource = s.resolved.Source
	}
	activeSnap := ""
	if s.snapMgr != nil {
		activeSnap = s.snapMgr.ActiveSnapshotName()
	}
	var pid int
	if s.proc != nil {
		pid = s.proc.pid
	}
	s.mu.RUnlock()

	var uptime int64
	if running && !startedAt.IsZero() {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	return core.ServiceMetrics{
		Connections:   s.conns.Load(),
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     math.Round(float64(s.opsPerSec.Load())) / 100,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  s.storageBytes.Load(),
		MemoryBytes:   s.memoryBytes.Load(),
		CPUPercent:    math.Round(float64(s.cpuHundredths.Load())) / 100,
		ProcessCount:  int(s.procCount.Load()),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"version":         version,
			"active_snapshot": activeSnap,
			"runtime_source":  runtimeSource,
			"database":        database,
			"pid":             pid,
		},
	}
}

func (s *Service) bootProcessLocked(ctx context.Context) error {
	s.mu.RLock()
	opts := s.opts
	resolved := s.resolved
	binDir := resolved.BinDir
	activeDir := s.snapMgr.ActiveDir()
	sharedBuf := s.sharedBuffers
	maxConns := s.maxConnections
	durability := s.durability
	preloadLibs := append([]string(nil), s.sharedPreloadLibs...)
	customConf := append([]pgConfKV(nil), s.customConf...)
	verToken := majorVersionToken(resolved.Version)
	if verToken == "" {
		verToken = majorVersionToken(s.version)
	}
	logger := s.logger
	s.mu.RUnlock()

	dynLibPath, extCtrlPath := s.overlayConfPaths(resolved, verToken)
	confParams := pgConfParams{
		Host:                   opts.Host,
		Port:                   opts.Port,
		SharedBuffers:          sharedBuf,
		MaxConnections:         maxConns,
		Durability:             durability,
		SharedPreloadLibraries: preloadLibs,
		DynamicLibraryPath:     dynLibPath,
		ExtensionControlPath:   extCtrlPath,
		CustomConf:             customConf,
	}

	tlsEnabled, err := writeConfigFiles(activeDir, confParams, opts.TLSConfig)
	if err != nil {
		return err
	}

	proc, err := startPGProcess(binDir, activeDir, logger)
	if err != nil {
		return err
	}

	wireCfg := s.wireConfig("postgres")
	if err := waitForPGReady(ctx, proc, wireCfg); err != nil {
		_ = stopPGProcess(context.Background(), proc, logger)

		// Fallback if a custom local PostgreSQL binary was compiled without OpenSSL.
		if tlsEnabled && strings.Contains(strings.ToLower(err.Error()), "ssl is not supported") {
			confParams.SSLEnabled = false
			confPath := filepath.Join(activeDir, "postgresql.conf")
			if writeErr := writeFileAtomic(confPath, []byte(renderPostgresConf(confParams)), 0o600); writeErr == nil {
				proc2, startErr := startPGProcess(binDir, activeDir, logger)
				if startErr == nil {
					wireCfg.TLSMode = "disable"
					if readyErr := waitForPGReady(ctx, proc2, wireCfg); readyErr == nil {
						s.mu.Lock()
						s.proc = proc2
						s.tlsEnabled = false
						s.mu.Unlock()
						return nil
					}
					_ = stopPGProcess(context.Background(), proc2, logger)
				}
			}
		}
		return err
	}

	s.mu.Lock()
	s.proc = proc
	s.tlsEnabled = tlsEnabled
	s.mu.Unlock()
	return nil
}

func (s *Service) shutdownProcessLocked(ctx context.Context) error {
	s.mu.Lock()
	proc := s.proc
	s.proc = nil
	logger := s.logger
	s.mu.Unlock()

	if proc == nil {
		return nil
	}
	return stopPGProcess(ctx, proc, logger)
}

func (s *Service) ensureDefaultDatabase(ctx context.Context) error {
	s.mu.RLock()
	dbName := s.database
	s.mu.RUnlock()

	if dbName == "" || dbName == "postgres" {
		return nil
	}

	cfg := s.wireConfig("postgres")
	checkSQL := fmt.Sprintf("SELECT 1 FROM pg_database WHERE datname = %s", quoteLiteral(dbName))
	res, err := Query(ctx, cfg, checkSQL)
	if err != nil {
		return err
	}
	if len(res.Rows) > 0 {
		return nil
	}
	_, err = Query(ctx, cfg, fmt.Sprintf("CREATE DATABASE %s", quoteIdent(dbName)))
	return err
}

func (s *Service) detectServerVersion(ctx context.Context) {
	c, err := Dial(ctx, s.wireConfig("postgres"))
	if err != nil {
		return
	}
	defer c.Close()
	if ver := strings.TrimSpace(c.ServerParam("server_version")); ver != "" {
		// Strip trailing parenthetical build info like "18.6 (Homebrew)" -> "18.6"
		if fields := strings.Fields(ver); len(fields) > 0 {
			ver = fields[0]
		}
		s.mu.Lock()
		s.serverVersion = ver
		s.mu.Unlock()
	}
}

func (s *Service) wireConfig(database string) WireConfig {
	s.mu.RLock()
	host := s.opts.Host
	port := s.opts.Port
	user := s.username
	defaultDB := s.database
	s.mu.RUnlock()

	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	if port <= 0 {
		port = 5432
	}
	if user == "" {
		user = defaultPGUsername
	}
	if database == "" {
		database = defaultDB
	}
	if database == "" {
		database = "postgres"
	}
	return WireConfig{
		Host:            host,
		Port:            port,
		User:            user,
		Database:        database,
		Timeout:         10 * time.Second,
		TLSMode:         "prefer",
		ApplicationName: "midbox",
	}
}

func (s *Service) displayVersion() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.serverVersion != "" {
		return s.serverVersion
	}
	if s.resolved != nil && s.resolved.Version != "" {
		return s.resolved.Version
	}
	return s.version
}

func (s *Service) isTLSEnabled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tlsEnabled
}

const (
	pgConnRefreshIntervalTicks    = 5
	pgStorageRefreshIntervalTicks = 60
)

func (s *Service) metricsLoop(stopCh <-chan struct{}) {
	defer s.wg.Done()
	defer s.closeTelemetryClient()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var prevOps int64
	ticks := 0
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			curOps := s.totalOps.Load()
			delta := curOps - prevOps
			prevOps = curOps
			if delta < 0 {
				delta = 0
			}
			s.opsPerSec.Store(uint64(delta * 100))

			ticks++
			s.checkProcessAlive()
			if ticks%pgConnRefreshIntervalTicks == 0 {
				s.refreshConnections()
				s.refreshProcessResources()
			}
			if ticks%pgStorageRefreshIntervalTicks == 0 {
				s.refreshStorageSize()
			}
		}
	}
}

func (s *Service) checkProcessAlive() {
	s.mu.RLock()
	quiesced := s.quiesced
	proc := s.proc
	logger := s.logger
	s.mu.RUnlock()

	if quiesced || proc == nil || !s.running.Load() {
		return
	}
	select {
	case <-proc.done:
		if s.running.CompareAndSwap(true, false) {
			s.conns.Store(0)
			s.errorCount.Add(1)
			if logger != nil {
				logger.Error("postgres.exited", "managed PostgreSQL child process exited unexpectedly", map[string]any{
					"pid": proc.pid,
				})
			}
		}
	default:
	}
}

func (s *Service) closeTelemetryClient() {
	s.telemetryMu.Lock()
	client := s.telemetryClient
	s.telemetryClient = nil
	s.telemetryMu.Unlock()
	if client != nil {
		_ = client.Close()
	}
}

func (s *Service) refreshStorageSize() {
	s.mu.RLock()
	snapMgr := s.snapMgr
	quiesced := s.quiesced
	s.mu.RUnlock()

	if snapMgr == nil || quiesced || !s.running.Load() {
		return
	}
	s.storageBytes.Store(dirSizeBytes(snapMgr.ActiveDir()))
}

func (s *Service) refreshConnections() {
	s.telemetryMu.Lock()
	defer s.telemetryMu.Unlock()

	s.mu.RLock()
	quiesced := s.quiesced
	proc := s.proc
	s.mu.RUnlock()

	if quiesced || proc == nil || !s.running.Load() {
		if s.telemetryClient != nil {
			_ = s.telemetryClient.Close()
			s.telemetryClient = nil
		}
		return
	}

	const connQuery = "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'"
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// Reuse a lightweight plaintext loopback connection to avoid per-tick TCP/TLS handshakes and bufio allocations.
	for attempt := 0; attempt < 2; attempt++ {
		if s.telemetryClient == nil {
			cfg := s.wireConfig("postgres")
			cfg.TLSMode = "disable"
			cfg.Timeout = 500 * time.Millisecond
			cfg.ApplicationName = "midbox-telemetry"
			client, err := Dial(ctx, cfg)
			if err != nil {
				return
			}
			s.telemetryClient = client
		}
		res, err := s.telemetryClient.Query(ctx, connQuery)
		if err == nil {
			if len(res.Rows) > 0 && len(res.Rows[0]) > 0 {
				s.conns.Store(asInt64(res.Rows[0][0]))
			}
			return
		}
		_ = s.telemetryClient.Close()
		s.telemetryClient = nil
		if ctx.Err() != nil {
			return
		}
	}
}
