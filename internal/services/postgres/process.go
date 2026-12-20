package postgres

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	pgStartReadyTimeout = 25 * time.Second
	pgStopGraceTimeout  = 6 * time.Second
	maxLogRingLines     = 40
)

type pgProcess struct {
	cmd  *exec.Cmd
	pid  int
	done chan error

	logMu    sync.Mutex
	logLines []string
}

func (p *pgProcess) appendLog(line string) {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	if len(p.logLines) >= maxLogRingLines {
		copy(p.logLines, p.logLines[1:])
		p.logLines[len(p.logLines)-1] = line
		return
	}
	p.logLines = append(p.logLines, line)
}

func (p *pgProcess) tailLogs() string {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return strings.Join(p.logLines, "\n")
}

func binaryPath(binDir, name string) string {
	if runtime.GOOS == "windows" && !strings.HasSuffix(strings.ToLower(name), ".exe") {
		name += ".exe"
	}
	return filepath.Join(binDir, name)
}

func cleanPGEnv(binDir string) []string {
	libDir := filepath.Join(filepath.Dir(binDir), "lib")
	hasLibDir := false
	if info, err := os.Stat(libDir); err == nil && info.IsDir() {
		hasLibDir = true
	}

	dropPrefixes := []string{
		"PGDATA=",
		"PGPORT=",
		"PGHOST=",
		"PGUSER=",
		"PGDATABASE=",
		"PGPASSWORD=",
		"PGOPTIONS=",
		"LC_ALL=",
		"LANG=",
		"LC_CTYPE=",
		"LC_COLLATE=",
		"LC_MESSAGES=",
	}
	if hasLibDir {
		switch runtime.GOOS {
		case "darwin":
			dropPrefixes = append(dropPrefixes, "DYLD_LIBRARY_PATH=")
		case "linux":
			dropPrefixes = append(dropPrefixes, "LD_LIBRARY_PATH=")
		}
	}

	base := os.Environ()
	out := make([]string, 0, len(base)+4)
	for _, kv := range base {
		skip := false
		for _, pfx := range dropPrefixes {
			if strings.HasPrefix(kv, pfx) {
				skip = true
				break
			}
		}
		if !skip {
			out = append(out, kv)
		}
	}
	out = append(out,
		"LC_ALL=C",
		"LANG=C",
		"LC_MESSAGES=C",
	)
	// Include sibling lib dir in dynamic library path if bundled (e.g. Zonky binaries on Linux/macOS).
	if hasLibDir {
		switch runtime.GOOS {
		case "darwin":
			if cur := os.Getenv("DYLD_LIBRARY_PATH"); cur != "" {
				out = append(out, "DYLD_LIBRARY_PATH="+libDir+":"+cur)
			} else {
				out = append(out, "DYLD_LIBRARY_PATH="+libDir)
			}
		case "linux":
			if cur := os.Getenv("LD_LIBRARY_PATH"); cur != "" {
				out = append(out, "LD_LIBRARY_PATH="+libDir+":"+cur)
			} else {
				out = append(out, "LD_LIBRARY_PATH="+libDir)
			}
		}
	}
	return out
}

func isDataDirInitialized(activeDir string) bool {
	_, err := os.Stat(filepath.Join(activeDir, "PG_VERSION"))
	return err == nil
}

func runInitDB(ctx context.Context, binDir, activeDir, username, durability string, logger *core.ServiceLogger) error {
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		return fmt.Errorf("create PGDATA directory: %w", err)
	}
	_ = os.Chmod(activeDir, 0o700)

	initdbBin := binaryPath(binDir, "initdb")
	args := []string{
		"-D", activeDir,
		"-U", username,
		"--auth=trust",
		"--encoding=UTF8",
		"--locale=C",
	}
	if normalizePGDurability(durability) == pgDurabilityFast {
		args = append(args, "--no-sync")
	}

	initCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	cmd := exec.CommandContext(initCtx, initdbBin, args...)
	cmd.Env = cleanPGEnv(binDir)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	if logger != nil {
		logger.Info("postgres.initdb", "initializing PostgreSQL cluster", map[string]any{
			"bin":  initdbBin,
			"dir":  activeDir,
			"user": username,
		})
	}

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(out.String())
		if msg != "" {
			return fmt.Errorf("initdb failed: %w: %s", err, msg)
		}
		return fmt.Errorf("initdb failed: %w", err)
	}
	return nil
}

type existingPIDInfo struct {
	alive          bool
	isSamePostgres bool
	ppid           int
	command        string
}

func cleanStalePostmasterPID(activeDir string, logger *core.ServiceLogger) error {
	pidPath := filepath.Join(activeDir, "postmaster.pid")
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read postmaster.pid: %w", err)
	}

	firstLine := strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
	pid, parseErr := strconv.Atoi(firstLine)
	if parseErr == nil && pid > 0 {
		info := inspectExistingPID(pid, activeDir)
		if info.alive && info.isSamePostgres {
			if info.ppid == 1 {
				// Orphaned PostgreSQL process left behind by a previously force-killed MidBox instance.
				if logger != nil {
					logger.Warn("postgres.orphan_cleanup", "stopping orphaned PostgreSQL process for active PGDATA", map[string]any{
						"pid": pid,
						"dir": activeDir,
					})
				}
				if termErr := terminateOrphanPG(pid, pgStopGraceTimeout); termErr != nil {
					return fmt.Errorf("stop orphaned PostgreSQL (pid %d): %w", pid, termErr)
				}
			} else if info.ppid > 1 {
				return fmt.Errorf("PostgreSQL is already running for this data directory (pid %d, parent pid %d; another MidBox instance may be sharing %s)", pid, info.ppid, activeDir)
			} else {
				return fmt.Errorf("postmaster.pid indicates PostgreSQL is already running (pid %d)", pid)
			}
		} else if info.alive && !info.isSamePostgres && logger != nil {
			logger.Warn("postgres.stale_pid_reused", "ignoring postmaster.pid whose PID now belongs to a different process", map[string]any{
				"pid": pid,
				"dir": activeDir,
			})
		}
	}

	if err := os.Remove(pidPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale postmaster.pid: %w", err)
	}
	if logger != nil {
		logger.Warn("postgres.stale_pid", "removed stale postmaster.pid", map[string]any{
			"pid": pid,
			"dir": activeDir,
		})
	}
	return nil
}

func startPGProcess(binDir, activeDir string, logger *core.ServiceLogger) (*pgProcess, error) {
	// PostgreSQL requires strict 0700 (or 0750) permissions on PGDATA.
	if err := os.Chmod(activeDir, 0o700); err != nil {
		return nil, fmt.Errorf("chmod PGDATA 0700: %w", err)
	}
	if err := cleanStalePostmasterPID(activeDir, logger); err != nil {
		return nil, err
	}

	pgBin := binaryPath(binDir, "postgres")
	cmd := exec.Command(pgBin, "-D", activeDir)
	cmd.Env = cleanPGEnv(binDir)
	configureProcAttr(cmd)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("postgres stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("postgres stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start postgres %s: %w", pgBin, err)
	}

	proc := &pgProcess{
		cmd:  cmd,
		pid:  cmd.Process.Pid,
		done: make(chan error, 1),
	}

	var pipeWG sync.WaitGroup
	pipeWG.Add(2)
	go func() {
		defer pipeWG.Done()
		streamPGOutput(stdoutPipe, "stdout", proc, logger)
	}()
	go func() {
		defer pipeWG.Done()
		streamPGOutput(stderrPipe, "stderr", proc, logger)
	}()

	go func() {
		pipeWG.Wait()
		err := cmd.Wait()
		proc.done <- err
		close(proc.done)
	}()

	return proc, nil
}

func streamPGOutput(r io.Reader, stream string, proc *pgProcess, logger *core.ServiceLogger) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 8*1024), 256*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		proc.appendLog(line)
		if logger == nil {
			continue
		}
		upper := strings.ToUpper(line)
		switch {
		case strings.Contains(upper, "FATAL:") || strings.Contains(upper, "PANIC:") || strings.Contains(upper, "ERROR:"):
			logger.ErrorLimited("postgres.stderr", line, map[string]any{"stream": stream})
		case strings.Contains(upper, "WARNING:"):
			logger.WarnLimited("postgres.stderr", line, map[string]any{"stream": stream})
		}
	}
}

func waitForPGReady(ctx context.Context, proc *pgProcess, wireCfg WireConfig) error {
	deadline := time.Now().Add(pgStartReadyTimeout)
	if ctxDl, ok := ctx.Deadline(); ok && ctxDl.Before(deadline) {
		deadline = ctxDl
	}

	interval := 50 * time.Millisecond
	var lastErr error
	for {
		select {
		case exitErr := <-proc.done:
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("postgres exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("postgres exited during startup: %v", exitErr)
		case <-ctx.Done():
			return fmt.Errorf("context canceled waiting for postgres: %w", ctx.Err())
		default:
		}

		pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		err := Ping(pingCtx, wireCfg)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err

		if time.Now().After(deadline) {
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("timed out waiting for postgres readiness (%v): %s", lastErr, tail)
			}
			return fmt.Errorf("timed out waiting for postgres readiness: %w", lastErr)
		}

		timer := time.NewTimer(interval)
		select {
		case exitErr := <-proc.done:
			timer.Stop()
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("postgres exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("postgres exited during startup: %v", exitErr)
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("context canceled waiting for postgres: %w", ctx.Err())
		case <-timer.C:
		}
		if interval < 200*time.Millisecond {
			interval += 25 * time.Millisecond
		}
	}
}

func stopPGProcess(ctx context.Context, proc *pgProcess, logger *core.ServiceLogger) error {
	if proc == nil || proc.cmd == nil || proc.cmd.Process == nil {
		return nil
	}

	// Fast-path if already exited.
	select {
	case <-proc.done:
		return nil
	default:
	}

	if err := sendFastShutdown(proc.cmd); err != nil {
		_ = proc.cmd.Process.Kill()
	}

	timer := time.NewTimer(pgStopGraceTimeout)
	defer timer.Stop()

	select {
	case <-proc.done:
		return nil
	case <-ctx.Done():
		_ = proc.cmd.Process.Kill()
		<-proc.done
		return ctx.Err()
	case <-timer.C:
		if logger != nil {
			logger.Warn("postgres.sigkill", "escalating PostgreSQL shutdown to SIGKILL after grace timeout", map[string]any{
				"pid": proc.pid,
			})
		}
		_ = proc.cmd.Process.Kill()
		<-proc.done
		return nil
	}
}
