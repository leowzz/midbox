package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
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
			meta := pidMetadata{PID: rec.PID, WorkDir: rec.WorkDir, Exe: rec.Exe}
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
				if meta, ok := readRootConfig(filepath.Join(inst.WorkDir, "midbox.json")); ok && strings.TrimSpace(meta.ConsoleAddr) != "" {
					rawAddr = strings.TrimSpace(meta.ConsoleAddr)
				}
			}
			if rawAddr == "" {
				rawAddr = "127.0.0.1:8080"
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

// isMidboxServerBinary returns true if path looks like a compiled MidBox executable
// (excluding Go test binaries like midbox.test).
func isMidboxServerBinary(path string) bool {
	path = strings.TrimSpace(path)
	if path == "" {
		return false
	}
	if idx := strings.LastIndexAny(path, `/\`); idx >= 0 {
		path = path[idx+1:]
	}
	base := strings.ToLower(path)
	if strings.HasSuffix(base, ".test") || strings.HasSuffix(base, ".test.exe") {
		return false
	}
	return base == "midbox" || base == "midbox.exe" ||
		strings.HasPrefix(base, "midbox-") || strings.HasPrefix(base, "midbox_")
}

// isMidboxServerArgs returns true if argv[1:] invokes `midbox` in server mode
// (either `midbox`, `midbox --flag ...`, or `midbox serve ...`), excluding help/version
// and all client subcommands (`ps`, `status`, `down`, `up`, `list`, `describe`, etc.).
func isMidboxServerArgs(args []string) bool {
	if len(args) == 0 {
		return true
	}
	first := args[0]
	if first == "serve" {
		for _, a := range args[1:] {
			if a == "-h" || a == "--help" || a == "-help" {
				return false
			}
		}
		return true
	}
	if strings.HasPrefix(first, "-") {
		for _, a := range args {
			if a == "-h" || a == "--help" || a == "-help" || a == "-v" || a == "--version" || a == "-version" {
				return false
			}
		}
		return true
	}
	// Any other first positional token is a subcommand (ps, status, up, down, redis, etc.).
	return false
}

// parseServeFlagsFromArgs extracts --addr, --config, --data, --pid-file from exact server argv[1:].
func parseServeFlagsFromArgs(args []string) (addr, configPath, dataDir, pidFile string) {
	return parseServeFlagsInternal(args, false)
}

// parseServeFlagsFromPSArgs extracts --addr, --config, --data, --pid-file from flattened `ps` tokens,
// rejoining space-containing path values for --config, --data, and --pid-file until the next flag token.
func parseServeFlagsFromPSArgs(args []string) (addr, configPath, dataDir, pidFile string) {
	return parseServeFlagsInternal(args, true)
}

func parseServeFlagsInternal(args []string, rejoinPathSpaces bool) (addr, configPath, dataDir, pidFile string) {
	if len(args) > 0 && args[0] == "serve" {
		args = args[1:]
	}
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			continue
		}
		trimmed := strings.TrimLeft(tok, "-")
		name := trimmed
		val := ""
		hasEq := false
		if eqIdx := strings.IndexByte(trimmed, '='); eqIdx >= 0 {
			name = trimmed[:eqIdx]
			val = trimmed[eqIdx+1:]
			hasEq = true
		}
		switch name {
		case "addr", "config", "data", "pid-file":
			if !hasEq {
				if i+1 >= len(args) {
					continue
				}
				i++
				val = args[i]
			}
			if rejoinPathSpaces && name != "addr" {
				for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
					i++
					val += " " + args[i]
				}
			}
			switch name {
			case "addr":
				addr = strings.TrimSpace(val)
			case "config":
				configPath = strings.TrimSpace(val)
			case "data":
				dataDir = strings.TrimSpace(val)
			case "pid-file":
				pidFile = strings.TrimSpace(val)
			}
		}
	}
	return addr, configPath, dataDir, pidFile
}

// parsePSCommandLine splits a `ps -o command=` line into executable path and arguments,
// returning ok=true only if the executable is a MidBox binary.
func parsePSCommandLine(cmdLine string) (exe string, args []string, ok bool) {
	return parsePSCommandLineWithHint(cmdLine, "")
}

func parsePSCommandLineWithHint(cmdLine, workDirHint string) (exe string, args []string, ok bool) {
	cmdLine = strings.TrimSpace(cmdLine)
	if cmdLine == "" {
		return "", nil, false
	}
	fields := strings.Fields(cmdLine)
	if len(fields) == 0 {
		return "", nil, false
	}
	if isMidboxServerBinary(fields[0]) {
		return fields[0], fields[1:], true
	}
	// Handle executable paths containing spaces (e.g. "/Users/foo/my dir/midbox serve ...").
	if strings.HasPrefix(cmdLine, "/") || strings.HasPrefix(cmdLine, "./") || strings.HasPrefix(cmdLine, "../") {
		// If the first whitespace-delimited token already points to an existing non-MidBox file
		// (e.g. `/usr/bin/vim /tmp/my dir/midbox`), it cannot be a space-containing MidBox binary path.
		if info, err := os.Stat(fields[0]); err == nil && !info.IsDir() {
			return "", nil, false
		}
		lower := strings.ToLower(cmdLine)
		searchFrom := 0
		for {
			idx := strings.Index(lower[searchFrom:], "/midbox")
			if idx < 0 {
				break
			}
			pos := searchFrom + idx
			end := pos + len("/midbox")
			for end < len(cmdLine) && cmdLine[end] != ' ' && cmdLine[end] != '\t' {
				end++
			}
			candidate := cmdLine[:end]
			if isMidboxServerBinary(candidate) {
				exists := false
				if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
					exists = true
				} else if workDirHint != "" && !filepath.IsAbs(candidate) {
					if info, err := os.Stat(filepath.Join(workDirHint, candidate)); err == nil && !info.IsDir() {
						exists = true
					}
				}
				if exists {
					rest := strings.TrimSpace(cmdLine[end:])
					if rest == "" {
						return candidate, nil, true
					}
					return candidate, strings.Fields(rest), true
				}
			}
			searchFrom = end
		}
	}
	return "", nil, false
}

// parseLsofCWDOutput parses `lsof -a -p <pids> -d cwd -Fn` output into a pid -> cwd map.
func parseLsofCWDOutput(raw []byte) map[int]string {
	result := make(map[int]string)
	curPID := 0
	inCWD := false
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimRight(line, "\r")
		if len(line) < 2 {
			continue
		}
		switch line[0] {
		case 'p':
			if pid, err := strconv.Atoi(line[1:]); err == nil && pid > 0 {
				curPID = pid
			} else {
				curPID = 0
			}
			inCWD = false
		case 'f':
			inCWD = line[1:] == "cwd"
		case 'n':
			if curPID > 0 && inCWD {
				result[curPID] = line[1:]
				inCWD = false
			}
		}
	}
	return result
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isPositiveIntString(s string) (int, bool) {
	if !isAllDigits(s) {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

func looksLikeAddr(s string) bool {
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return true
	}
	if strings.HasPrefix(s, ":") {
		_, ok := isPositiveIntString(s[1:])
		return ok
	}
	if _, port, err := net.SplitHostPort(s); err == nil {
		_, ok := isPositiveIntString(port)
		return ok
	}
	return false
}

func expandHomePath(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func formatAmbiguousMatchesError(selector string, matches []discoveredInstance) error {
	var sb strings.Builder
	fmt.Fprintf(&sb, "multiple MidBox instances match %q:\n", selector)
	for _, m := range matches {
		wd := m.WorkDir
		if wd == "" {
			wd = "-"
		}
		fmt.Fprintf(&sb, "  pid=%-7d addr=%-22s workdir=%s\n", m.PID, m.Addr, wd)
	}
	sb.WriteString("specify a unique PID (e.g. --pid <pid> or -i <pid>) or full directory path")
	return fmt.Errorf("%s", sb.String())
}

// resolveInstanceSelector discovers live MidBox instances and resolves selector / pid to one target.
// Returns (instance, matchedDiscovered, err). When allowDirectAddr is true and selector looks like
// a network address not found in discovery, returns a synthetic instance with matchedDiscovered=false.
func resolveInstanceSelector(ctx context.Context, selector string, pid int, allowDirectAddr bool) (discoveredInstance, bool, error) {
	instances := discoverGlobalInstances(ctx)
	return matchInstanceSelector(instances, selector, pid, allowDirectAddr)
}

func matchInstanceSelector(instances []discoveredInstance, selector string, pid int, allowDirectAddr bool) (discoveredInstance, bool, error) {
	selector = strings.TrimSpace(selector)

	// 1. Explicit --pid or pure-integer --instance.
	if pid > 0 {
		for _, inst := range instances {
			if inst.PID == pid {
				return inst, true, nil
			}
		}
		return discoveredInstance{}, false, fmt.Errorf("no running MidBox instance found with PID %d (run 'midbox ps -a' to list running instances)", pid)
	}
	if selector == "" {
		return discoveredInstance{}, false, fmt.Errorf("empty instance selector")
	}
	if isAllDigits(selector) {
		parsedPID, ok := isPositiveIntString(selector)
		if !ok {
			return discoveredInstance{}, false, fmt.Errorf("invalid PID selector %q (must be a positive integer)", selector)
		}
		for _, inst := range instances {
			if inst.PID == parsedPID {
				return inst, true, nil
			}
		}
		return discoveredInstance{}, false, fmt.Errorf("no running MidBox instance found with PID %d (run 'midbox ps -a' to list running instances)", parsedPID)
	}

	// 2. Exact / normalized address match (host:port, :port, http://...).
	if looksLikeAddr(selector) {
		baseURL, dispAddr := normalizeBaseURL(selector)
		var addrMatches []discoveredInstance
		for _, inst := range instances {
			if strings.EqualFold(inst.Addr, dispAddr) {
				addrMatches = append(addrMatches, inst)
			}
		}
		if len(addrMatches) == 1 {
			return addrMatches[0], true, nil
		}
		if len(addrMatches) > 1 {
			// Prefer a single healthy instance if duplicates exist.
			var healthy []discoveredInstance
			for _, m := range addrMatches {
				if m.Healthy {
					healthy = append(healthy, m)
				}
			}
			if len(healthy) == 1 {
				return healthy[0], true, nil
			}
			return discoveredInstance{}, false, formatAmbiguousMatchesError(selector, addrMatches)
		}
		if allowDirectAddr {
			return discoveredInstance{
				Addr:       dispAddr,
				ConsoleURL: baseURL,
			}, false, nil
		}
		return discoveredInstance{}, false, fmt.Errorf("no running MidBox instance found at %s (run 'midbox ps -a' to list running instances)", dispAddr)
	}

	// 3. Exact working directory match (handles ".", relative paths, "~/...").
	expanded := expandHomePath(selector)
	if absSel, err := filepath.Abs(expanded); err == nil {
		var pathMatches []discoveredInstance
		for _, inst := range instances {
			if inst.WorkDir != "" && sameResolvedPath(inst.WorkDir, absSel) {
				pathMatches = append(pathMatches, inst)
			}
		}
		if len(pathMatches) == 1 {
			return pathMatches[0], true, nil
		}
		if len(pathMatches) > 1 {
			return discoveredInstance{}, false, formatAmbiguousMatchesError(selector, pathMatches)
		}
	}

	// 4a. Exact basename match on workdir (case-insensitive fallback).
	var exactBaseMatches []discoveredInstance
	var foldBaseMatches []discoveredInstance
	for _, inst := range instances {
		if inst.WorkDir == "" {
			continue
		}
		base := filepath.Base(inst.WorkDir)
		if base == selector {
			exactBaseMatches = append(exactBaseMatches, inst)
		} else if strings.EqualFold(base, selector) {
			foldBaseMatches = append(foldBaseMatches, inst)
		}
	}
	if len(exactBaseMatches) == 1 {
		return exactBaseMatches[0], true, nil
	}
	if len(exactBaseMatches) > 1 {
		return discoveredInstance{}, false, formatAmbiguousMatchesError(selector, exactBaseMatches)
	}
	if len(foldBaseMatches) == 1 {
		return foldBaseMatches[0], true, nil
	}
	if len(foldBaseMatches) > 1 {
		return discoveredInstance{}, false, formatAmbiguousMatchesError(selector, foldBaseMatches)
	}

	// 4b. Unique substring match on workdir.
	lowerSel := strings.ToLower(selector)
	var subMatches []discoveredInstance
	for _, inst := range instances {
		if inst.WorkDir != "" && strings.Contains(strings.ToLower(inst.WorkDir), lowerSel) {
			subMatches = append(subMatches, inst)
		}
	}
	if len(subMatches) == 1 {
		return subMatches[0], true, nil
	}
	if len(subMatches) > 1 {
		return discoveredInstance{}, false, formatAmbiguousMatchesError(selector, subMatches)
	}

	return discoveredInstance{}, false, fmt.Errorf("no running MidBox instance matches %q (run 'midbox ps -a' to list running instances)", selector)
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
