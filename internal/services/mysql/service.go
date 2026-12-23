package mysql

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
	rt "github.com/leo/midbox/internal/runtime"
	"github.com/leo/midbox/internal/snapshot"
)

const (
	defaultMySQLVersion    = "8.4"
	defaultMySQLDatabase   = "midbox"
	defaultMySQLUsername   = "root"
	defaultMySQLBufferPool = "64M"
	defaultMySQLMaxConns   = 50
)

// Service implements MidBox's Managed Native MySQL middleware with CoW snapshots.
type Service struct {
	lifecycleMu sync.Mutex

	mu             sync.RWMutex
	opts           core.StartOptions
	logger         *core.ServiceLogger
	runtimeMgr     *rt.Manager
	snapMgr        *snapshot.Manager
	resolved       *rt.Resolved
	proc           *mysqlProcess
	tlsEnabled     bool
	version        string
	serverVersion  string
	database       string
	username       string
	binaryDir      string
	downloadURL    string
	autoDownload   bool
	bufferPoolSize string
	maxConnections int
	durability     string
	sqlMode        string
	customConf     []mysqlConfKV
	startedAt      time.Time
	quiesced       bool
	quiesceDone    chan struct{}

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

// New creates a new unstarted Managed Native MySQL middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:                        "mysql",
		DisplayName:                 "MySQL",
		Category:                    "database",
		Engine:                      "Managed Native MySQL + CoW",
		Protocol:                    "MySQL Wire v10",
		DefaultHost:                 "127.0.0.1",
		DefaultPort:                 3306,
		Workbench:                   "sql",
		AutoIncrementPortOnConflict: true,
		ManagedRuntime:              true,
		Description:                 "Managed native MySQL instance (MySQL 8.4 LTS / 8.0 / 5.7) with zero-auth dev setup, TLS support, and instant CoW snapshot & rollback.",
		Options: []core.OptionSpec{
			{
				Key:                  "version",
				Label:                "MySQL Version",
				Type:                 "select",
				Default:              defaultMySQLVersion,
				Choices:              []string{"8.4", "8.0", "5.7"},
				Description:          "MySQL release series managed by the native runtime engine (8.4 LTS, 8.0, or 5.7).",
				AffectsDataDir:       true,
				AutoSnapshotOnChange: true,
			},
			{
				Key:         "database",
				Label:       "Default Database",
				Type:        "string",
				Default:     defaultMySQLDatabase,
				Description: "Default database automatically created on boot.",
			},
			{
				Key:         "username",
				Label:       "Bootstrap Username",
				Type:        "string",
				Default:     defaultMySQLUsername,
				Description: "Passwordless superuser account ensured on boot (root is always passwordless locally).",
			},
			{
				Key:         "binary_dir",
				Label:       "Binary Directory",
				Type:        "string",
				Default:     "",
				Description: "Optional local directory containing mysqld binary.",
			},
			{
				Key:         "download_url",
				Label:       "Custom Download URL",
				Type:        "string",
				Default:     "",
				Description: "Optional custom archive URL (.tar.gz/.tar.xz/.zip) or mirror base URL prefix.",
			},
			{
				Key:         "auto_download",
				Label:       "Auto Download Runtime",
				Type:        "bool",
				Default:     true,
				Description: "Automatically download official MySQL Community Server binaries if not cached or installed locally.",
			},
			{
				Key:         "buffer_pool_size",
				Label:       "InnoDB Buffer Pool",
				Type:        "string",
				Default:     defaultMySQLBufferPool,
				Description: "MySQL innodb_buffer_pool_size setting (dev-tuned default 64M).",
			},
			{
				Key:         "max_connections",
				Label:       "Max Connections",
				Type:        "int",
				Default:     defaultMySQLMaxConns,
				Description: "Maximum concurrent MySQL connections.",
			},
			{
				Key:         "durability",
				Label:       "Durability Mode",
				Type:        "select",
				Default:     mysqlDurabilitySafe,
				Choices:     []string{mysqlDurabilitySafe, mysqlDurabilityFast},
				Description: "safe uses innodb_flush_log_at_trx_commit=1; fast disables per-commit flush and doublewrite for disposable dev/CI runs.",
			},
			{
				Key:         "sql_mode",
				Label:       "SQL Mode",
				Type:        "string",
				Default:     "",
				Description: "Optional MySQL sql_mode override (empty uses the selected MySQL version default).",
				Advanced:    true,
			},
			{
				Key:         "custom_conf",
				Label:       "Custom my.cnf",
				Type:        "string",
				Default:     "",
				Description: "Additional key = value directives appended to [mysqld] in my.cnf (newline or semicolon separated).",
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
		return fmt.Errorf("mysql service requires a non-empty DataDir")
	}

	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.Port <= 0 {
		opts.Port = 3306
	}

	version := seriesToken(optString(opts.Options, "version", defaultMySQLVersion))
	database := optString(opts.Options, "database", defaultMySQLDatabase)
	username := optString(opts.Options, "username", defaultMySQLUsername)
	binaryDir := strings.TrimSpace(optString(opts.Options, "binary_dir", ""))
	downloadURL := strings.TrimSpace(optString(opts.Options, "download_url", ""))
	autoDownload := optBool(opts.Options, "auto_download", true)
	bufferPoolSize := optString(opts.Options, "buffer_pool_size", defaultMySQLBufferPool)
	maxConnections := optInt(opts.Options, "max_connections", defaultMySQLMaxConns)
	durability := normalizeMySQLDurability(optString(opts.Options, "durability", mysqlDurabilitySafe))
	sqlMode := strings.TrimSpace(optString(opts.Options, "sql_mode", ""))
	if maxConnections < 5 || maxConnections > 1000 {
		maxConnections = defaultMySQLMaxConns
	}
	if err := validateMySQLIdentName(database); err != nil {
		return fmt.Errorf("invalid default database name %q: %w", database, err)
	}
	if err := validateMySQLIdentName(username); err != nil {
		return fmt.Errorf("invalid username %q: %w", username, err)
	}
	customConf, err := parseCustomMySQLConf(optString(opts.Options, "custom_conf", ""))
	if err != nil {
		return err
	}

	rtMgr := rt.NewManager(rt.DefaultCacheDir())
	s.beginStartupPhase("connecting", version, 0, true)

	resolved, err := rtMgr.Resolve(ctx, rt.Spec{
		Engine:       rt.EngineMySQL,
		Version:      version,
		BinaryDir:    binaryDir,
		DownloadURL:  downloadURL,
		AutoDownload: autoDownload,
		CacheDir:     rtMgr.CacheDir(),
		OnProgress:   s.onRuntimeProgress,
	})
	if err != nil {
		if ctx.Err() != nil {
			s.setStartupProgress(nil)
		} else {
			s.markStartupFailed(version, err)
		}
		return fmt.Errorf("resolve mysql %s runtime: %w", version, err)
	}

	initVer := resolved.Version
	if initVer == "" {
		initVer = version
	}
	s.beginStartupPhase("initializing", initVer, 100, false)

	effectiveSeries := seriesToken(resolved.Version)
	if effectiveSeries == "" || effectiveSeries == "unknown" {
		effectiveSeries = seriesToken(version)
	}
	snapMgr := snapshot.NewManager(resolveVersionDataDir(opts.DataDir, effectiveSeries))
	if err := snapMgr.EnsureActiveDir(); err != nil {
		s.setStartupProgress(nil)
		return fmt.Errorf("prepare mysql active directory: %w", err)
	}

	activeDir := snapMgr.ActiveDir()
	firstInit := !isDataDirInitialized(activeDir)
	if firstInit {
		if err := runInitializeInsecure(ctx, resolved.BinDir, activeDir, durability, opts.Logger); err != nil {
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
	s.bufferPoolSize = bufferPoolSize
	s.maxConnections = maxConnections
	s.durability = durability
	s.sqlMode = sqlMode
	s.customConf = customConf
	s.mu.Unlock()

	if err := s.bootProcessLocked(ctx); err != nil {
		s.setStartupProgress(nil)
		return err
	}

	// Capture server_version from MySQL wire handshake.
	s.detectServerVersion(ctx)

	// Automatically capture the initial "clean" system snapshot after first bootstrap.
	if firstInit {
		if _, err := snapMgr.Get("clean"); err != nil {
			ver := s.displayVersion()
			if ver == "" {
				ver = version
			}
			_, snapErr := snapMgr.Create(ctx, "clean", snapshot.CreateOptions{
				Description: "Initial clean database state",
				Engine:      "mysql",
				Version:     ver,
				System:      true,
				Overwrite:   false,
				Hooks:       s.quiesceHooksLocked(),
			})
			if snapErr != nil {
				if opts.Logger != nil {
					opts.Logger.Warn("mysql.clean_snapshot", "failed to create initial clean snapshot", map[string]any{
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
		opts.Logger.Info("mysql.started", "managed MySQL ready", map[string]any{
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
	bufPool := s.bufferPoolSize
	maxConns := s.maxConnections
	durability := s.durability
	sqlMode := s.sqlMode
	customConf := append([]mysqlConfKV(nil), s.customConf...)
	username := s.username
	database := s.database
	logger := s.logger
	s.mu.RUnlock()

	baseDir := filepath.Dir(binDir)
	socketPath := shortSocketPath(activeDir)
	confParams := mysqlConfParams{
		BaseDir:        baseDir,
		DataDir:        activeDir,
		LcMessagesDir:  detectLcMessagesDir(baseDir),
		SocketPath:     socketPath,
		PIDPath:        filepath.Join(activeDir, "mysqld.pid"),
		Host:           opts.Host,
		Port:           opts.Port,
		BufferPoolSize: bufPool,
		MaxConnections: maxConns,
		Durability:     durability,
		SQLMode:        sqlMode,
		CustomConf:     customConf,
	}

	tlsEnabled, err := writeConfigFiles(activeDir, confParams, opts.TLSConfig, username, database)
	if err != nil {
		return err
	}

	proc, err := startMySQLProcess(binDir, activeDir, socketPath, logger)
	if err != nil {
		return err
	}

	wireCfg := s.wireConfig("")
	if err := waitForMySQLReady(ctx, proc, wireCfg); err != nil {
		_ = stopMySQLProcess(context.Background(), proc, logger)

		// Fallback if a custom local MySQL binary was built without SSL support.
		if tlsEnabled && strings.Contains(strings.ToLower(err.Error()), "ssl") {
			confParams.SSLEnabled = false
			confPath := filepath.Join(activeDir, "my.cnf")
			if writeErr := writeFileAtomic(confPath, []byte(renderMySQLConf(confParams)), 0o600); writeErr == nil {
				proc2, startErr := startMySQLProcess(binDir, activeDir, socketPath, logger)
				if startErr == nil {
					wireCfg.TLSMode = "disable"
					if readyErr := waitForMySQLReady(ctx, proc2, wireCfg); readyErr == nil {
						s.mu.Lock()
						s.proc = proc2
						s.tlsEnabled = false
						s.mu.Unlock()
						return nil
					}
					_ = stopMySQLProcess(context.Background(), proc2, logger)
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
	return stopMySQLProcess(ctx, proc, logger)
}

func (s *Service) detectServerVersion(ctx context.Context) {
	c, err := Dial(ctx, s.wireConfig(""))
	if err != nil {
		return
	}
	defer c.Close()
	if ver := strings.TrimSpace(c.ServerVersion()); ver != "" {
		if idx := strings.IndexAny(ver, "-+ "); idx > 0 {
			ver = ver[:idx]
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
	s.mu.RUnlock()

	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	if port <= 0 {
		port = 3306
	}
	if user == "" {
		user = defaultMySQLUsername
	}
	return WireConfig{
		Host:     host,
		Port:     port,
		User:     user,
		Database: database,
		Timeout:  10 * time.Second,
		TLSMode:  "prefer",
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
	mysqlConnRefreshIntervalTicks    = 5
	mysqlStorageRefreshIntervalTicks = 60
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
			if ticks%mysqlConnRefreshIntervalTicks == 0 {
				s.refreshConnections()
				s.refreshProcessResources()
			}
			if ticks%mysqlStorageRefreshIntervalTicks == 0 {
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
				logger.Error("mysql.exited", "managed MySQL child process exited unexpectedly", map[string]any{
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

	const connQuery = "SHOW GLOBAL STATUS LIKE 'Threads_connected'"
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	for attempt := 0; attempt < 2; attempt++ {
		if s.telemetryClient == nil {
			cfg := s.wireConfig("")
			cfg.TLSMode = "disable"
			cfg.Timeout = 500 * time.Millisecond
			client, err := Dial(ctx, cfg)
			if err != nil {
				return
			}
			s.telemetryClient = client
		}
		res, err := s.telemetryClient.Query(ctx, connQuery)
		if err == nil {
			if len(res.Rows) > 0 && len(res.Rows[0]) >= 2 {
				total := asInt64(res.Rows[0][1])
				if total > 0 {
					total-- // exclude MidBox's own telemetry connection
				}
				s.conns.Store(total)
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
