package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/config"
)

// instanceRecord is the lightweight per-process metadata stored in <registry_dir>/<pid>.json.
type instanceRecord struct {
	PID        int       `json:"pid"`
	Addr       string    `json:"addr"`
	WorkDir    string    `json:"workdir"`
	ConfigPath string    `json:"config_path,omitempty"`
	DataDir    string    `json:"data_dir,omitempty"`
	LogFile    string    `json:"log_file,omitempty"`
	PIDFile    string    `json:"pid_file,omitempty"`
	Exe        string    `json:"exe,omitempty"`
	StartedAt  time.Time `json:"started_at"`
}

// discoveredInstance represents a live MidBox instance discovered via registry and/or OS scan,
// enriched with live HTTP telemetry from /api/overview (or /api/health).
type discoveredInstance struct {
	PID           int        `json:"pid"`
	Status        string     `json:"status"`
	Healthy       bool       `json:"healthy"`
	Addr          string     `json:"addr"`
	ConsoleURL    string     `json:"console_url"`
	WorkDir       string     `json:"workdir"`
	ConfigPath    string     `json:"config_path,omitempty"`
	DataDir       string     `json:"data_dir,omitempty"`
	LogFile       string     `json:"log_file,omitempty"`
	PIDFile       string     `json:"pid_file,omitempty"`
	ActiveProject string     `json:"active_project,omitempty"`
	RunningCount  int        `json:"running_count"`
	TotalServices int        `json:"total_services"`
	UptimeSeconds int64      `json:"uptime_seconds"`
	MemoryMB      float64    `json:"memory_mb"`
	Version       string     `json:"version,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	Current       bool       `json:"current"`

	exe string
}

// osProcessInfo holds raw MidBox server process metadata gathered from OS process tables.
type osProcessInfo struct {
	PID        int
	Exe        string
	Args       []string
	WorkDir    string
	Addr       string
	ConfigPath string
	DataDir    string
	PIDFile    string
}

func currentWorkDir() string {
	wd, err := os.Getwd()
	if err != nil {
		return ""
	}
	return filepath.Clean(wd)
}

func sameResolvedPath(a, b string) bool {
	if a == b {
		return true
	}
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if ca == cb {
		return true
	}
	if ra, err := filepath.EvalSymlinks(ca); err == nil {
		ca = ra
	}
	if rb, err := filepath.EvalSymlinks(cb); err == nil {
		cb = rb
	}
	return ca == cb
}

// instanceRegistryDir resolves the global per-user instance registry directory:
// MIDBOX_REGISTRY_DIR > os.UserCacheDir()/midbox/instances > ~/.midbox/instances.
func instanceRegistryDir() string {
	if env := strings.TrimSpace(os.Getenv("MIDBOX_REGISTRY_DIR")); env != "" {
		if abs, err := filepath.Abs(env); err == nil {
			return abs
		}
		return filepath.Clean(env)
	}
	if cacheDir, err := os.UserCacheDir(); err == nil && strings.TrimSpace(cacheDir) != "" {
		return filepath.Join(cacheDir, "midbox", "instances")
	}
	if homeDir, err := os.UserHomeDir(); err == nil && strings.TrimSpace(homeDir) != "" {
		return filepath.Join(homeDir, ".midbox", "instances")
	}
	return filepath.Join(os.TempDir(), "midbox-instances")
}

func instanceRecordPath(pid int) string {
	return filepath.Join(instanceRegistryDir(), strconv.Itoa(pid)+".json")
}

func writeInstanceRecordAtomic(path string, rec instanceRecord) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create instance registry dir: %w", err)
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp := fmt.Sprintf("%s.%d.tmp", path, os.Getpid())
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write instance record: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename instance record: %w", err)
	}
	return nil
}

func readInstanceRecord(path string) (instanceRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return instanceRecord{}, err
	}
	var rec instanceRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return instanceRecord{}, fmt.Errorf("parse instance record %s: %w", path, err)
	}
	return rec, nil
}

func removeInstanceRecordIfMatches(pid int) {
	if pid <= 0 {
		return
	}
	path := instanceRecordPath(pid)
	rec, err := readInstanceRecord(path)
	if err != nil {
		return
	}
	if rec.PID == pid {
		_ = os.Remove(path)
	}
}

// registerGlobalInstance writes <registry_dir>/<pid>.json on server startup and returns
// a cleanup callback that removes the record on graceful shutdown if the PID matches.
// Errors are non-fatal (best-effort) so read-only filesystems never block `midbox serve`.
func registerGlobalInstance(rec instanceRecord, logger *slog.Logger) func() {
	selfPID := os.Getpid()
	rec.PID = selfPID
	if rec.Exe == "" {
		rec.Exe = currentExecutablePath()
	}
	if rec.WorkDir == "" {
		rec.WorkDir = currentWorkDir()
	}
	if rec.Addr != "" {
		_, disp := normalizeBaseURL(rec.Addr)
		rec.Addr = disp
	}
	if rec.StartedAt.IsZero() {
		rec.StartedAt = time.Now().UTC()
	}

	path := instanceRecordPath(selfPID)
	if err := writeInstanceRecordAtomic(path, rec); err != nil {
		if logger != nil {
			logger.Debug("failed to register global instance record", "path", path, "err", err)
		}
		return func() {}
	}
	return func() {
		removeInstanceRecordIfMatches(selfPID)
	}
}

func discoveryRegistryOnly() bool {
	if strings.EqualFold(strings.TrimSpace(os.Getenv("MIDBOX_DISCOVERY_SCOPE")), "registry") {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("MIDBOX_DISCOVERY_MODE")), "registry") {
		return true
	}
	return false
}

// discoverGlobalInstances finds all live MidBox server processes on the machine,
// combining the per-user registry (auto-pruning stale entries) with OS process scanning,
// then concurrently enriching each instance with live HTTP telemetry.
func discoverGlobalInstances(ctx context.Context) []discoveredInstance {
	byPID := make(map[int]*discoveredInstance)

	// 1. Load per-user registry entries and auto-prune dead/recycled PIDs.
	regDir := instanceRegistryDir()
	if entries, err := os.ReadDir(regDir); err == nil {
		for _, de := range entries {
			if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
				continue
			}
			fullPath := filepath.Join(regDir, de.Name())
			rec, err := readInstanceRecord(fullPath)
			if err != nil || rec.PID <= 0 {
				continue
			}
			meta := pidMetadata{PID: rec.PID, WorkDir: rec.WorkDir, Exe: rec.Exe, StartedAt: rec.StartedAt}
			if !processAlive(rec.PID) || !processIsMidbox(rec.PID, meta) {
				_ = os.Remove(fullPath)
				continue
			}
			baseURL, dispAddr := "", ""
			if strings.TrimSpace(rec.Addr) != "" {
				baseURL, dispAddr = normalizeBaseURL(rec.Addr)
			}
			var startedAt *time.Time
			if !rec.StartedAt.IsZero() {
				t := rec.StartedAt.UTC()
				startedAt = &t
			}
			byPID[rec.PID] = &discoveredInstance{
				PID:        rec.PID,
				Status:     "unreachable",
				Addr:       dispAddr,
				ConsoleURL: baseURL,
				WorkDir:    rec.WorkDir,
				ConfigPath: rec.ConfigPath,
				DataDir:    rec.DataDir,
				LogFile:    rec.LogFile,
				PIDFile:    rec.PIDFile,
				StartedAt:  startedAt,
				exe:        rec.Exe,
			}
		}
	}

	// 2. Supplement with OS process scan unless scoped to registry-only.
	if !discoveryRegistryOnly() {
		osProcs := scanOSMidboxProcesses(ctx)
		for _, p := range osProcs {
			if p.PID <= 0 || p.PID == os.Getpid() {
				continue
			}
			existing, ok := byPID[p.PID]
			if ok {
				// Registry fields take precedence when non-empty; OS scan fills gaps.
				if existing.WorkDir == "" && p.WorkDir != "" {
					existing.WorkDir = p.WorkDir
				}
				if existing.Addr == "" && p.Addr != "" {
					existing.ConsoleURL, existing.Addr = normalizeBaseURL(p.Addr)
				}
				if existing.ConfigPath == "" && p.ConfigPath != "" {
					existing.ConfigPath = p.ConfigPath
				}
				if existing.DataDir == "" && p.DataDir != "" {
					existing.DataDir = p.DataDir
				}
				if existing.PIDFile == "" && p.PIDFile != "" {
					existing.PIDFile = p.PIDFile
				}
				if existing.exe == "" && p.Exe != "" {
					existing.exe = p.Exe
				}
				continue
			}
			baseURL, dispAddr := "", ""
			if p.Addr != "" {
				baseURL, dispAddr = normalizeBaseURL(p.Addr)
			}
			byPID[p.PID] = &discoveredInstance{
				PID:        p.PID,
				Status:     "unreachable",
				Addr:       dispAddr,
				ConsoleURL: baseURL,
				WorkDir:    p.WorkDir,
				ConfigPath: p.ConfigPath,
				DataDir:    p.DataDir,
				PIDFile:    p.PIDFile,
				exe:        p.Exe,
			}
		}
	}

	if len(byPID) == 0 {
		return []discoveredInstance{}
	}

	// Backfill missing WorkDir via OS cwd lookup.
	var missingCWDs []int
	for pid, inst := range byPID {
		if inst.WorkDir == "" {
			missingCWDs = append(missingCWDs, pid)
		}
	}
	if len(missingCWDs) > 0 {
		if cwds := lookupProcessCWDs(ctx, missingCWDs); len(cwds) > 0 {
			for pid, wd := range cwds {
				if inst, ok := byPID[pid]; ok && inst.WorkDir == "" && wd != "" {
					inst.WorkDir = filepath.Clean(wd)
				}
			}
		}
	}

	// Resolve relative paths and infer default addr from config if still missing.
	instances := make([]discoveredInstance, 0, len(byPID))
	for _, inst := range byPID {
		if inst.ConfigPath != "" && !filepath.IsAbs(inst.ConfigPath) && inst.WorkDir != "" {
			inst.ConfigPath = filepath.Join(inst.WorkDir, inst.ConfigPath)
		}
		if inst.DataDir != "" && !filepath.IsAbs(inst.DataDir) && inst.WorkDir != "" {
			inst.DataDir = filepath.Join(inst.WorkDir, inst.DataDir)
		}
		if inst.PIDFile != "" && !filepath.IsAbs(inst.PIDFile) && inst.WorkDir != "" {
			inst.PIDFile = filepath.Join(inst.WorkDir, inst.PIDFile)
		}
		if inst.Addr == "" {
			rawAddr := ""
			if inst.ConfigPath != "" {
				if meta, ok := readRootConfig(inst.ConfigPath); ok && strings.TrimSpace(meta.ConsoleAddr) != "" {
					rawAddr = strings.TrimSpace(meta.ConsoleAddr)
				}
			}
			if rawAddr == "" && inst.WorkDir != "" {
				if meta, ok := readRootConfig(config.DefaultConfigPath(inst.WorkDir)); ok && strings.TrimSpace(meta.ConsoleAddr) != "" {
					rawAddr = strings.TrimSpace(meta.ConsoleAddr)
				}
			}
			if rawAddr == "" {
				rawAddr = config.DefaultConsoleAddr
			}
			inst.ConsoleURL, inst.Addr = normalizeBaseURL(rawAddr)
		}
		instances = append(instances, *inst)
	}

	// 3. Concurrent live HTTP enrichment (bounded concurrency, short timeout).
	enrichInstances(ctx, instances)

	// Backfill default <data_dir>/midbox.pid when missing and owned by this PID
	// (e.g. foreground `midbox serve` discovered via OS scan without --pid-file).
	for i := range instances {
		if instances[i].PIDFile == "" && instances[i].DataDir != "" {
			candidate := filepath.Join(instances[i].DataDir, "midbox.pid")
			if meta, err := readPIDFile(candidate); err == nil && meta.PID == instances[i].PID {
				instances[i].PIDFile = candidate
			}
		}
	}

	// Sort deterministically by PID ascending and mark current instance.
	sort.Slice(instances, func(i, j int) bool {
		return instances[i].PID < instances[j].PID
	})

	cwd := currentWorkDir()
	_, defaultAddr := resolveConsoleAddr("", "")
	for i := range instances {
		if instances[i].WorkDir != "" && cwd != "" && sameResolvedPath(instances[i].WorkDir, cwd) {
			instances[i].Current = true
		} else if instances[i].Addr != "" && defaultAddr != "" && strings.EqualFold(instances[i].Addr, defaultAddr) {
			instances[i].Current = true
		}
	}

	return instances
}

func enrichInstances(ctx context.Context, instances []discoveredInstance) {
	if len(instances) == 0 {
		return
	}
	const maxConcurrency = 8
	const probeTimeout = 600 * time.Millisecond

	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup
	for i := range instances {
		if instances[i].ConsoleURL == "" {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			inst := &instances[idx]
			probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
			defer cancel()

			api := newAPIClient(inst.ConsoleURL, inst.Addr, probeTimeout)
			if ov, err := api.Overview(probeCtx); err == nil {
				inst.Healthy = true
				inst.Status = "running"
				inst.ActiveProject = ov.ActiveProject
				inst.RunningCount = ov.RunningCount
				inst.TotalServices = ov.TotalServices
				inst.UptimeSeconds = ov.UptimeSeconds
				inst.MemoryMB = ov.MemoryMB
				inst.Version = ov.Version
				if inst.ConfigPath == "" && ov.ConfigPath != "" {
					inst.ConfigPath = ov.ConfigPath
				}
				if inst.DataDir == "" && ov.DataDir != "" {
					inst.DataDir = ov.DataDir
				}
				return
			}
			// Fallback to /api/health.
			healthCtx, cancelHealth := context.WithTimeout(ctx, probeTimeout)
			defer cancelHealth()
			if err := api.Health(healthCtx); err == nil {
				inst.Healthy = true
				inst.Status = "running"
			} else {
				inst.Healthy = false
				inst.Status = "unreachable"
			}
		}(i)
	}
	wg.Wait()
}

func formatUptime(seconds int64) string {
	if seconds < 0 {
		seconds = 0
	}
	if seconds < 60 {
		return fmt.Sprintf("%ds", seconds)
	}
	if seconds < 3600 {
		return fmt.Sprintf("%dm%ds", seconds/60, seconds%60)
	}
	if seconds < 86400 {
		return fmt.Sprintf("%dh%dm", seconds/3600, (seconds%3600)/60)
	}
	return fmt.Sprintf("%dd%dh", seconds/86400, (seconds%86400)/3600)
}
