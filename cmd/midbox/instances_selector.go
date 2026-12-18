package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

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
