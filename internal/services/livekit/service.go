package livekit

import (
	"context"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
	lkRuntime "github.com/leo/midbox/internal/runtime"
)

const (
	defaultLKVersion    = "1"
	defaultLKPort       = 7880
	defaultLKTCPPort    = 7881
	defaultLKUDPPort    = 7882
	defaultLKAPIKey     = "devkey"
	defaultLKAPISecret  = "secret"
	defaultLKNodeIP     = "127.0.0.1"
	defaultLKLogLevel   = "info"
	lkPollIntervalTicks = 5
)

// Service implements MidBox's Managed Native LiveKit Server middleware.
type Service struct {
	lifecycleMu sync.Mutex

	mu            sync.RWMutex
	opts          core.StartOptions
	logger        *core.ServiceLogger
	runtimeMgr    *lkRuntime.Manager
	resolved      *lkRuntime.Resolved
	proc          *lkProcess
	version       string
	serverVersion string
	apiKey        string
	apiSecret     string
	nodeIP        string
	tcpPort       int
	udpPort       int
	forceTCP      bool
	logLevel      string
	binaryDir     string
	downloadURL   string
	autoDownload  bool
	customYAML    string
	startedAt     time.Time

	running       atomic.Bool
	roomCount     atomic.Int64
	partCount     atomic.Int64
	totalOps      atomic.Int64
	errorCount    atomic.Int64
	opsPerSec     atomic.Uint64
	memoryBytes   atomic.Int64
	cpuHundredths atomic.Int64
	procCount     atomic.Int32

	stopCh chan struct{}
	wg     sync.WaitGroup

	startupMu   sync.RWMutex
	startupProg *core.StartupProgress
}

// New creates a new unstarted Managed Native LiveKit middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:                        "livekit",
		DisplayName:                 "LiveKit",
		Category:                    "rtc",
		Engine:                      "Managed Native LiveKit",
		Protocol:                    "HTTP/WS + WebRTC",
		DefaultHost:                 "127.0.0.1",
		DefaultPort:                 defaultLKPort,
		Workbench:                   "livekit",
		AutoIncrementPortOnConflict: true,
		ManagedRuntime:              true,
		Description:                 "Managed native LiveKit WebRTC SFU server (HTTP/WS + ICE/TCP + UDP mux) with dev keys, Twirp RoomService inspector, and JWT minting.",
		Options: []core.OptionSpec{
			{
				Key:         "version",
				Label:       "LiveKit Version",
				Type:        "select",
				Default:     defaultLKVersion,
				Choices:     []string{"1"},
				Description: "Major LiveKit server version managed by the native runtime engine.",
			},
			{
				Key:         "api_key",
				Label:       "API Key",
				Type:        "string",
				Default:     defaultLKAPIKey,
				Description: "LiveKit API key used for JWT signing and Twirp RoomService requests.",
			},
			{
				Key:         "api_secret",
				Label:       "API Secret",
				Type:        "string",
				Default:     defaultLKAPISecret,
				Description: "LiveKit API secret paired with api_key (short dev secrets are allowed in development mode).",
			},
			{
				Key:         "rtc_tcp_port",
				Label:       "WebRTC TCP Port",
				Type:        "int",
				Default:     defaultLKTCPPort,
				Description: "Port for WebRTC ICE over TCP (0 disables TCP listener; ideal for localhost voice dev without coturn).",
			},
			{
				Key:         "rtc_udp_port",
				Label:       "WebRTC UDP Mux Port",
				Type:        "int",
				Default:     defaultLKUDPPort,
				Description: "Single-port UDP mux for WebRTC media traffic (0 disables single-port UDP mux).",
			},
			{
				Key:         "rtc_force_tcp",
				Label:       "Force WebRTC TCP",
				Type:        "bool",
				Default:     false,
				Description: "Force WebRTC ICE over TCP instead of UDP (useful for localhost loopback voice dev without coturn).",
			},
			{
				Key:         "node_ip",
				Label:       "Advertised Node IP",
				Type:        "string",
				Default:     defaultLKNodeIP,
				Description: "IP address advertised in ICE candidates (loopback IPs auto-enable enable_loopback_candidate).",
			},
			{
				Key:         "log_level",
				Label:       "Log Level",
				Type:        "select",
				Default:     defaultLKLogLevel,
				Choices:     []string{"debug", "info", "warn", "error"},
				Description: "LiveKit server log verbosity.",
			},
			{
				Key:         "binary_dir",
				Label:       "Binary Directory",
				Type:        "string",
				Default:     "",
				Description: "Optional local directory containing the livekit-server binary.",
			},
			{
				Key:         "download_url",
				Label:       "Custom Download URL",
				Type:        "string",
				Default:     "",
				Description: "Optional custom archive URL (.tar.gz/.zip) or LiveKit releases mirror base URL.",
			},
			{
				Key:         "auto_download",
				Label:       "Auto Download Runtime",
				Type:        "bool",
				Default:     true,
				Description: "Automatically download managed livekit-server binary if not cached or installed locally.",
			},
			{
				Key:         "custom_yaml",
				Label:       "Custom livekit.yaml",
				Type:        "string",
				Default:     "",
				Description: "Optional YAML snippet deep-merged into generated livekit.yaml (supports overriding nested keys such as rtc/room/turn).",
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
		return fmt.Errorf("livekit service requires a non-empty DataDir")
	}

	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.Port <= 0 {
		opts.Port = defaultLKPort
	}

	version := optString(opts.Options, "version", defaultLKVersion)
	apiKey := strings.TrimSpace(optString(opts.Options, "api_key", defaultLKAPIKey))
	apiSecret := strings.TrimSpace(optString(opts.Options, "api_secret", defaultLKAPISecret))
	if apiKey == "" {
		apiKey = defaultLKAPIKey
	}
	if apiSecret == "" {
		apiSecret = defaultLKAPISecret
	}
	nodeIP := strings.TrimSpace(optString(opts.Options, "node_ip", defaultLKNodeIP))
	if nodeIP == "" {
		nodeIP = defaultLKNodeIP
	}
	logLevel := normalizeLogLevel(optString(opts.Options, "log_level", defaultLKLogLevel))
	binaryDir := strings.TrimSpace(optString(opts.Options, "binary_dir", ""))
	downloadURL := strings.TrimSpace(optString(opts.Options, "download_url", ""))
	autoDownload := optBool(opts.Options, "auto_download", true)
	forceTCP := optBool(opts.Options, "rtc_force_tcp", false)
	customYAML := optString(opts.Options, "custom_yaml", "")

	tcpPortOpt, tcpPresent := optIntExplicit(opts.Options, "rtc_tcp_port", defaultLKTCPPort)
	udpPortOpt, udpPresent := optIntExplicit(opts.Options, "rtc_udp_port", defaultLKUDPPort)
	// Supervisor merges OptionSpec defaults into opts.Options, so default values must
	// remain auto-shiftable when HTTP port auto-increments (e.g. 7880 -> 7881) or another
	// LiveKit instance already holds 7881/7882.
	tcpExplicit := tcpPresent && tcpPortOpt != defaultLKTCPPort
	udpExplicit := udpPresent && udpPortOpt != defaultLKUDPPort

	tcpPort, err := resolveSecondaryTCPPort(opts.Host, tcpPortOpt, opts.Port, tcpExplicit)
	if err != nil {
		return err
	}
	udpPort, err := resolveSecondaryUDPPort(opts.Host, udpPortOpt, udpExplicit)
	if err != nil {
		return err
	}

	rtMgr := lkRuntime.NewManager(lkRuntime.DefaultCacheDir())
	s.beginStartupPhase("connecting", version, 0, true)

	resolved, err := rtMgr.Resolve(ctx, lkRuntime.Spec{
		Engine:       lkRuntime.EngineLiveKit,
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
		return fmt.Errorf("resolve livekit %s runtime: %w", version, err)
	}

	initVer := resolved.Version
	if initVer == "" {
		initVer = version
	}
	s.beginStartupPhase("initializing", initVer, 100, false)

	confPath, err := writeLiveKitConfig(opts.DataDir, lkConfigParams{
		Host:       opts.Host,
		Port:       opts.Port,
		APIKey:     apiKey,
		APISecret:  apiSecret,
		NodeIP:     nodeIP,
		TCPPort:    tcpPort,
		UDPPort:    udpPort,
		ForceTCP:   forceTCP,
		LogLevel:   logLevel,
		CustomYAML: customYAML,
	})
	if err != nil {
		s.setStartupProgress(nil)
		return err
	}

	proc, err := startLKProcess(resolved.BinDir, opts.DataDir, confPath, opts.Logger)
	if err != nil {
		s.setStartupProgress(nil)
		return err
	}

	healthURL := fmt.Sprintf("http://%s/", net.JoinHostPort(connectHost(opts.Host), strconv.Itoa(opts.Port)))
	if err := waitForLKReady(ctx, proc, healthURL); err != nil {
		_ = stopLKProcess(context.Background(), proc, opts.DataDir, opts.Logger)
		s.setStartupProgress(nil)
		return err
	}

	s.mu.Lock()
	s.opts = opts
	s.logger = opts.Logger
	s.runtimeMgr = rtMgr
	s.resolved = resolved
	s.proc = proc
	s.version = version
	s.serverVersion = resolved.Version
	s.apiKey = apiKey
	s.apiSecret = apiSecret
	s.nodeIP = nodeIP
	s.tcpPort = tcpPort
	s.udpPort = udpPort
	s.forceTCP = forceTCP
	s.logLevel = logLevel
	s.binaryDir = binaryDir
	s.downloadURL = downloadURL
	s.autoDownload = autoDownload
	s.customYAML = customYAML
	s.startedAt = time.Now()
	s.stopCh = make(chan struct{})
	s.mu.Unlock()

	s.setStartupProgress(nil)
	s.running.Store(true)
	s.refreshProcessResources()

	s.wg.Add(1)
	go s.metricsLoop(s.stopCh)

	if opts.Logger != nil {
		opts.Logger.Info("livekit.started", "managed LiveKit server ready", map[string]any{
			"host":           opts.Host,
			"port":           opts.Port,
			"rtc_tcp_port":   tcpPort,
			"rtc_udp_port":   udpPort,
			"version":        s.displayVersion(),
			"runtime_source": resolved.Source,
			"api_key":        apiKey,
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
	proc := s.proc
	s.proc = nil
	dataDir := s.opts.DataDir
	logger := s.logger
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	s.wg.Wait()
	s.clearProcessResources()
	s.roomCount.Store(0)
	s.partCount.Store(0)

	return stopLKProcess(ctx, proc, dataDir, logger)
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.RLock()
	running := s.running.Load()
	startedAt := s.startedAt
	version := s.displayVersionLocked()
	runtimeSource := ""
	if s.resolved != nil {
		runtimeSource = s.resolved.Source
	}
	tcpPort := s.tcpPort
	udpPort := s.udpPort
	forceTCP := s.forceTCP
	apiKey := s.apiKey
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
		Connections:   s.partCount.Load(),
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     math.Round(float64(s.opsPerSec.Load())) / 100,
		ErrorCount:    s.errorCount.Load(),
		ItemCount:     s.roomCount.Load(),
		MemoryBytes:   s.memoryBytes.Load(),
		CPUPercent:    math.Round(float64(s.cpuHundredths.Load())) / 100,
		ProcessCount:  int(s.procCount.Load()),
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"version":        version,
			"runtime_source": runtimeSource,
			"rtc_tcp_port":   tcpPort,
			"rtc_udp_port":   udpPort,
			"rtc_force_tcp":  forceTCP,
			"api_key":        apiKey,
			"rooms":          s.roomCount.Load(),
			"participants":   s.partCount.Load(),
			"pid":            pid,
		},
	}
}

func (s *Service) metricsLoop(stopCh <-chan struct{}) {
	defer s.wg.Done()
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
			if ticks%lkPollIntervalTicks == 0 {
				s.refreshProcessResources()
				s.refreshRoomCounts()
			}
		}
	}
}

func (s *Service) checkProcessAlive() {
	s.mu.RLock()
	proc := s.proc
	logger := s.logger
	s.mu.RUnlock()

	if proc == nil || !s.running.Load() {
		return
	}
	select {
	case <-proc.done:
		if s.running.CompareAndSwap(true, false) {
			s.roomCount.Store(0)
			s.partCount.Store(0)
			s.errorCount.Add(1)
			if logger != nil {
				logger.Error("livekit.exited", "managed LiveKit child process exited unexpectedly", map[string]any{
					"pid": proc.pid,
				})
			}
		}
	default:
	}
}

func (s *Service) refreshRoomCounts() {
	if !s.running.Load() {
		return
	}
	client := s.newTwirpClient()
	if client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rooms, err := client.ListRooms(ctx, nil)
	if err != nil {
		return
	}
	var totalParts int64
	for _, r := range rooms {
		totalParts += int64(r.NumParticipants)
	}
	s.roomCount.Store(int64(len(rooms)))
	s.partCount.Store(totalParts)
}

func (s *Service) displayVersion() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.displayVersionLocked()
}

func (s *Service) displayVersionLocked() string {
	if s.serverVersion != "" {
		return s.serverVersion
	}
	if s.resolved != nil && s.resolved.Version != "" {
		return s.resolved.Version
	}
	return s.version
}

func (s *Service) newTwirpClient() *TwirpClient {
	s.mu.RLock()
	host := connectHost(s.opts.Host)
	port := s.opts.Port
	key := s.apiKey
	secret := s.apiSecret
	s.mu.RUnlock()
	if port <= 0 || key == "" || secret == "" {
		return nil
	}
	return NewTwirpClient(fmt.Sprintf("http://%s", net.JoinHostPort(host, strconv.Itoa(port))), key, secret)
}
