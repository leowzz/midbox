package mysql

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
	mysqlStartReadyTimeout = 30 * time.Second
	mysqlStopGraceTimeout  = 6 * time.Second
	maxLogRingLines        = 40
)

type mysqlProcess struct {
	cmd        *exec.Cmd
	pid        int
	socketPath string
	done       chan error

	logMu    sync.Mutex
	logLines []string
}

func (p *mysqlProcess) appendLog(line string) {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	if len(p.logLines) >= maxLogRingLines {
		copy(p.logLines, p.logLines[1:])
		p.logLines[len(p.logLines)-1] = line
		return
	}
	p.logLines = append(p.logLines, line)
}

func (p *mysqlProcess) tailLogs() string {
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

func cleanMySQLEnv(binDir string) []string {
	baseDir := filepath.Dir(binDir)
	libDirs := collectRuntimeLibDirs(baseDir)

	dropPrefixes := []string{
		"MYSQL_HOME=",
		"MYSQL_TCP_PORT=",
		"MYSQL_UNIX_PORT=",
		"MYSQL_HOST=",
		"MYSQL_PWD=",
		"MYSQL_GROUP_SUFFIX=",
		"MYSQL_HISTFILE=",
		"LC_ALL=",
		"LANG=",
		"LC_CTYPE=",
		"LC_COLLATE=",
		"LC_MESSAGES=",
	}
	if len(libDirs) > 0 {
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

	if len(libDirs) > 0 {
		joined := strings.Join(libDirs, ":")
		switch runtime.GOOS {
		case "darwin":
			if cur := os.Getenv("DYLD_LIBRARY_PATH"); cur != "" {
				out = append(out, "DYLD_LIBRARY_PATH="+joined+":"+cur)
			} else {
				out = append(out, "DYLD_LIBRARY_PATH="+joined)
			}
		case "linux":
			if cur := os.Getenv("LD_LIBRARY_PATH"); cur != "" {
				out = append(out, "LD_LIBRARY_PATH="+joined+":"+cur)
			} else {
				out = append(out, "LD_LIBRARY_PATH="+joined)
			}
		}
	}
	return out
}

func collectRuntimeLibDirs(baseDir string) []string {
	var dirs []string
	for _, sub := range []string{"lib", filepath.Join("lib", "private")} {
		p := filepath.Join(baseDir, sub)
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			dirs = append(dirs, p)
		}
	}
	if runtime.GOOS == "linux" {
		if shim := ensureLinuxLibaioShim(); shim != "" {
			dirs = append(dirs, shim)
		}
	}
	return dirs
}

// ensureLinuxLibaioShim bridges Ubuntu 24.04 / Debian 13's libaio.so.1t64
// to libaio.so.1 in a temporary directory without requiring root privileges.
func ensureLinuxLibaioShim() string {
	archDirs := []string{
		"/usr/lib/x86_64-linux-gnu",
		"/usr/lib/aarch64-linux-gnu",
		"/lib/x86_64-linux-gnu",
		"/lib/aarch64-linux-gnu",
		"/usr/lib64",
		"/usr/lib",
	}
	for _, dir := range archDirs {
		if _, err := os.Stat(filepath.Join(dir, "libaio.so.1")); err == nil {
			return ""
		}
	}
	var target string
	for _, dir := range archDirs {
		cand := filepath.Join(dir, "libaio.so.1t64")
		if _, err := os.Stat(cand); err == nil {
			target = cand
			break
		}
	}
	if target == "" {
		return ""
	}
	shimDir := filepath.Join(os.TempDir(), "midbox-mysql-libshim")
	if err := os.MkdirAll(shimDir, 0o755); err != nil {
		return ""
	}
	linkPath := filepath.Join(shimDir, "libaio.so.1")
	_ = os.Remove(linkPath)
	if err := os.Symlink(target, linkPath); err != nil {
		return ""
	}
	return shimDir
}

func isDataDirInitialized(activeDir string) bool {
	mysqlDir, err := os.Stat(filepath.Join(activeDir, "mysql"))
	if err != nil || !mysqlDir.IsDir() {
		return false
	}
	_, err = os.Stat(filepath.Join(activeDir, "ibdata1"))
	return err == nil
}

// runInitializeInsecure bootstraps an empty MySQL data directory with
// passwordless root@localhost using `mysqld --no-defaults --initialize-insecure`.
func runInitializeInsecure(ctx context.Context, binDir, activeDir, durability string, logger *core.ServiceLogger) error {
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		return fmt.Errorf("create MySQL datadir: %w", err)
	}
	_ = os.Chmod(activeDir, 0o700)

	// Remove any transient files (e.g. .DS_Store) so --initialize-insecure sees an empty dir.
	if entries, err := os.ReadDir(activeDir); err == nil {
		for _, e := range entries {
			if e.Name() == ".DS_Store" {
				_ = os.Remove(filepath.Join(activeDir, e.Name()))
			}
		}
	}

	baseDir := filepath.Dir(binDir)
	mysqldBin := binaryPath(binDir, "mysqld")
	args := []string{
		"--no-defaults",
		"--initialize-insecure",
		"--basedir=" + formatMySQLPath(baseDir),
		"--datadir=" + formatMySQLPath(activeDir),
		"--explicit_defaults_for_timestamp=ON",
		"--character-set-server=utf8mb4",
		"--collation-server=utf8mb4_unicode_ci",
		"--performance_schema=OFF",
		"--loose-skip-log-bin=ON",
		"--innodb_buffer_pool_size=32M",
	}
	if lcDir := detectLcMessagesDir(baseDir); lcDir != "" {
		args = append(args, "--lc-messages-dir="+formatMySQLPath(lcDir))
	}
	if normalizeMySQLDurability(durability) == mysqlDurabilityFast {
		args = append(args, "--innodb_flush_log_at_trx_commit=0", "--innodb_doublewrite=0")
	}

	initCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	cmd := exec.CommandContext(initCtx, mysqldBin, args...)
	cmd.Env = cleanMySQLEnv(binDir)
	configureProcAttr(cmd)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	if logger != nil {
		logger.Info("mysql.init", "initializing MySQL data directory", map[string]any{
			"bin": mysqldBin,
			"dir": activeDir,
		})
	}

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(out.String())
		if msg != "" {
			return fmt.Errorf("mysqld --initialize-insecure failed: %w: %s", err, msg)
		}
		return fmt.Errorf("mysqld --initialize-insecure failed: %w", err)
	}
	return nil
}

type existingPIDInfo struct {
	alive       bool
	isSameMySQL bool
	ppid        int
	command     string
}

func cleanStalePIDFile(activeDir string, logger *core.ServiceLogger) error {
	pidPath := filepath.Join(activeDir, "mysqld.pid")
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read mysqld.pid: %w", err)
	}

	firstLine := strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
	pid, parseErr := strconv.Atoi(firstLine)
	if parseErr == nil && pid > 0 {
		info := inspectExistingPID(pid, activeDir)
		if info.alive && info.isSameMySQL {
			if info.ppid == 1 {
				if logger != nil {
					logger.Warn("mysql.orphan_cleanup", "stopping orphaned MySQL process for active datadir", map[string]any{
						"pid": pid,
						"dir": activeDir,
					})
				}
				if termErr := terminateOrphanMySQL(pid, mysqlStopGraceTimeout); termErr != nil {
					return fmt.Errorf("stop orphaned MySQL (pid %d): %w", pid, termErr)
				}
			} else if info.ppid > 1 {
				return fmt.Errorf("MySQL is already running for this data directory (pid %d, parent pid %d; another MidBox instance may be sharing %s)", pid, info.ppid, activeDir)
			} else {
				return fmt.Errorf("mysqld.pid indicates MySQL is already running (pid %d)", pid)
			}
		} else if info.alive && !info.isSameMySQL && logger != nil {
			logger.Warn("mysql.stale_pid_reused", "ignoring mysqld.pid whose PID now belongs to a different process", map[string]any{
				"pid": pid,
				"dir": activeDir,
			})
		}
	}

	if err := os.Remove(pidPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale mysqld.pid: %w", err)
	}
	if logger != nil {
		logger.Warn("mysql.stale_pid", "removed stale mysqld.pid", map[string]any{
			"pid": pid,
			"dir": activeDir,
		})
	}
	return nil
}

func startMySQLProcess(binDir, activeDir, socketPath string, logger *core.ServiceLogger) (*mysqlProcess, error) {
	if err := os.Chmod(activeDir, 0o700); err != nil {
		return nil, fmt.Errorf("chmod MySQL datadir 0700: %w", err)
	}
	if err := cleanStalePIDFile(activeDir, logger); err != nil {
		return nil, err
	}
	if socketPath != "" {
		_ = os.Remove(socketPath)
		_ = os.Remove(socketPath + ".lock")
	}

	mysqldBin := binaryPath(binDir, "mysqld")
	confPath := filepath.Join(activeDir, "my.cnf")
	initPath := filepath.Join(activeDir, "midbox-init.sql")

	// --defaults-file MUST be the first argument to mysqld so host /etc/my.cnf is ignored.
	args := []string{
		"--defaults-file=" + formatMySQLPath(confPath),
		"--init-file=" + formatMySQLPath(initPath),
		"--console",
	}
	cmd := exec.Command(mysqldBin, args...)
	cmd.Env = cleanMySQLEnv(binDir)
	configureProcAttr(cmd)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("mysql stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("mysql stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start mysqld %s: %w", mysqldBin, err)
	}

	proc := &mysqlProcess{
		cmd:        cmd,
		pid:        cmd.Process.Pid,
		socketPath: socketPath,
		done:       make(chan error, 1),
	}

	var pipeWG sync.WaitGroup
	pipeWG.Add(2)
	go func() {
		defer pipeWG.Done()
		streamMySQLOutput(stdoutPipe, "stdout", proc, logger)
	}()
	go func() {
		defer pipeWG.Done()
		streamMySQLOutput(stderrPipe, "stderr", proc, logger)
	}()

	go func() {
		pipeWG.Wait()
		err := cmd.Wait()
		proc.done <- err
		close(proc.done)
	}()

	return proc, nil
}

func streamMySQLOutput(r io.Reader, stream string, proc *mysqlProcess, logger *core.ServiceLogger) {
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
		case strings.Contains(upper, "[ERROR]") || strings.Contains(upper, "FATAL"):
			logger.ErrorLimited("mysql.stderr", line, map[string]any{"stream": stream})
		case strings.Contains(upper, "[WARNING]"):
			logger.WarnLimited("mysql.stderr", line, map[string]any{"stream": stream})
		}
	}
}

func waitForMySQLReady(ctx context.Context, proc *mysqlProcess, wireCfg WireConfig) error {
	deadline := time.Now().Add(mysqlStartReadyTimeout)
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
				return fmt.Errorf("mysqld exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("mysqld exited during startup: %v", exitErr)
		case <-ctx.Done():
			return fmt.Errorf("context canceled waiting for mysql: %w", ctx.Err())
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
				return fmt.Errorf("timed out waiting for mysql readiness (%v): %s", lastErr, tail)
			}
			return fmt.Errorf("timed out waiting for mysql readiness: %w", lastErr)
		}

		timer := time.NewTimer(interval)
		select {
		case exitErr := <-proc.done:
			timer.Stop()
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("mysqld exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("mysqld exited during startup: %v", exitErr)
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("context canceled waiting for mysql: %w", ctx.Err())
		case <-timer.C:
		}
		if interval < 200*time.Millisecond {
			interval += 25 * time.Millisecond
		}
	}
}

func stopMySQLProcess(ctx context.Context, proc *mysqlProcess, logger *core.ServiceLogger) error {
	if proc == nil || proc.cmd == nil || proc.cmd.Process == nil {
		return nil
	}
	defer func() {
		if proc.socketPath != "" {
			_ = os.Remove(proc.socketPath)
			_ = os.Remove(proc.socketPath + ".lock")
		}
	}()

	select {
	case <-proc.done:
		return nil
	default:
	}

	if err := sendGracefulShutdown(proc.cmd); err != nil {
		_ = proc.cmd.Process.Kill()
	}

	timer := time.NewTimer(mysqlStopGraceTimeout)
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
			logger.Warn("mysql.sigkill", "escalating MySQL shutdown to SIGKILL after grace timeout", map[string]any{
				"pid": proc.pid,
			})
		}
		_ = proc.cmd.Process.Kill()
		<-proc.done
		return nil
	}
}
