package livekit

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/fsutil"
)

const (
	lkStartReadyTimeout = 15 * time.Second
	lkStopGraceTimeout  = 5 * time.Second
	maxLogRingLines     = 40
	lkPIDFileName       = "livekit.pid"
)

type lkProcess struct {
	cmd  *exec.Cmd
	pid  int
	done chan error

	logMu    sync.Mutex
	logLines []string
}

func (p *lkProcess) appendLog(line string) {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	if len(p.logLines) >= maxLogRingLines {
		copy(p.logLines, p.logLines[1:])
		p.logLines[len(p.logLines)-1] = line
		return
	}
	p.logLines = append(p.logLines, line)
}

func (p *lkProcess) tailLogs() string {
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

func cleanLKEnv() []string {
	dropPrefixes := []string{
		"LIVEKIT_",
		"NODE_IP=",
		"UDP_PORT=",
		"REDIS_HOST=",
		"REDIS_PASSWORD=",
	}
	base := os.Environ()
	out := make([]string, 0, len(base))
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
	return out
}

type existingPIDInfo struct {
	alive         bool
	isSameLiveKit bool
	ppid          int
	command       string
}

func cleanStaleLiveKitPID(dataDir string, logger *core.ServiceLogger) error {
	pidPath := filepath.Join(dataDir, lkPIDFileName)
	data, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read %s: %w", lkPIDFileName, err)
	}

	firstLine := strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
	pid, parseErr := strconv.Atoi(firstLine)
	if parseErr == nil && pid > 0 {
		info := inspectExistingPID(pid, dataDir)
		if info.alive && info.isSameLiveKit {
			if info.ppid == 1 {
				if logger != nil {
					logger.Warn("livekit.orphan_cleanup", "stopping orphaned livekit-server process for data dir", map[string]any{
						"pid": pid,
						"dir": dataDir,
					})
				}
				if termErr := terminateOrphanLK(pid, lkStopGraceTimeout); termErr != nil {
					return fmt.Errorf("stop orphaned livekit-server (pid %d): %w", pid, termErr)
				}
			} else if info.ppid > 1 {
				return fmt.Errorf("livekit-server is already running for this data directory (pid %d, parent pid %d; another MidBox instance may be sharing %s)", pid, info.ppid, dataDir)
			} else {
				return fmt.Errorf("livekit.pid indicates livekit-server is already running (pid %d)", pid)
			}
		} else if info.alive && !info.isSameLiveKit && logger != nil {
			logger.Warn("livekit.stale_pid_reused", "ignoring livekit.pid whose PID now belongs to a different process", map[string]any{
				"pid": pid,
				"dir": dataDir,
			})
		}
	}

	if err := os.Remove(pidPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale %s: %w", lkPIDFileName, err)
	}
	if logger != nil {
		logger.Warn("livekit.stale_pid", "removed stale livekit.pid", map[string]any{
			"pid": pid,
			"dir": dataDir,
		})
	}
	return nil
}

func startLKProcess(binDir, dataDir, confPath string, logger *core.ServiceLogger) (*lkProcess, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create livekit data dir: %w", err)
	}
	_ = os.Chmod(dataDir, 0o700)
	if err := cleanStaleLiveKitPID(dataDir, logger); err != nil {
		return nil, err
	}

	lkBin := binaryPath(binDir, "livekit-server")
	cmd := exec.Command(lkBin, "--config", confPath)
	cmd.Dir = dataDir
	cmd.Env = cleanLKEnv()
	configureProcAttr(cmd)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("livekit stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("livekit stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start livekit-server %s: %w", lkBin, err)
	}

	pidPath := filepath.Join(dataDir, lkPIDFileName)
	_ = fsutil.AtomicWriteFile(pidPath, []byte(strconv.Itoa(cmd.Process.Pid)+"\n"), 0o600)

	proc := &lkProcess{
		cmd:  cmd,
		pid:  cmd.Process.Pid,
		done: make(chan error, 1),
	}

	var pipeWG sync.WaitGroup
	pipeWG.Add(2)
	go func() {
		defer pipeWG.Done()
		streamLKOutput(stdoutPipe, "stdout", proc, logger)
	}()
	go func() {
		defer pipeWG.Done()
		streamLKOutput(stderrPipe, "stderr", proc, logger)
	}()

	go func() {
		pipeWG.Wait()
		err := cmd.Wait()
		removePIDFileIfMatches(pidPath, proc.pid)
		proc.done <- err
		close(proc.done)
	}()

	return proc, nil
}

func removePIDFileIfMatches(pidPath string, pid int) {
	data, err := os.ReadFile(pidPath)
	if err != nil {
		return
	}
	if strings.TrimSpace(string(data)) == strconv.Itoa(pid) {
		_ = os.Remove(pidPath)
	}
}

func streamLKOutput(r io.Reader, stream string, proc *lkProcess, logger *core.ServiceLogger) {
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
		case strings.Contains(upper, "ERROR") || strings.Contains(upper, "FATAL") || strings.Contains(upper, "PANIC"):
			logger.ErrorLimited("livekit.log", line, map[string]any{"stream": stream})
		case strings.Contains(upper, "WARN"):
			logger.WarnLimited("livekit.log", line, map[string]any{"stream": stream})
		}
	}
}

func waitForLKReady(ctx context.Context, proc *lkProcess, healthURL string) error {
	deadline := time.Now().Add(lkStartReadyTimeout)
	if ctxDl, ok := ctx.Deadline(); ok && ctxDl.Before(deadline) {
		deadline = ctxDl
	}

	client := &http.Client{Timeout: 800 * time.Millisecond}
	interval := 40 * time.Millisecond
	var lastErr error

	for {
		select {
		case exitErr := <-proc.done:
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("livekit-server exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("livekit-server exited during startup: %v", exitErr)
		case <-ctx.Done():
			return fmt.Errorf("context canceled waiting for livekit-server: %w", ctx.Err())
		default:
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
		if reqErr == nil {
			resp, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return nil
				}
				lastErr = fmt.Errorf("HTTP %d from %s", resp.StatusCode, healthURL)
			} else {
				lastErr = err
			}
		} else {
			lastErr = reqErr
		}

		if time.Now().After(deadline) {
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("timed out waiting for livekit-server readiness (%v): %s", lastErr, tail)
			}
			return fmt.Errorf("timed out waiting for livekit-server readiness: %w", lastErr)
		}

		timer := time.NewTimer(interval)
		select {
		case exitErr := <-proc.done:
			timer.Stop()
			tail := proc.tailLogs()
			if tail != "" {
				return fmt.Errorf("livekit-server exited during startup (%v): %s", exitErr, tail)
			}
			return fmt.Errorf("livekit-server exited during startup: %v", exitErr)
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("context canceled waiting for livekit-server: %w", ctx.Err())
		case <-timer.C:
		}
		if interval < 200*time.Millisecond {
			interval += 20 * time.Millisecond
		}
	}
}

func stopLKProcess(ctx context.Context, proc *lkProcess, dataDir string, logger *core.ServiceLogger) error {
	if proc == nil || proc.cmd == nil || proc.cmd.Process == nil {
		return nil
	}
	defer removePIDFileIfMatches(filepath.Join(dataDir, lkPIDFileName), proc.pid)

	select {
	case <-proc.done:
		return nil
	default:
	}

	if err := sendGracefulShutdown(proc.cmd); err != nil {
		_ = proc.cmd.Process.Kill()
	} else {
		// LiveKit's first SIGTERM begins a long drain; a second SIGTERM triggers
		// server.Stop(true) for immediate clean shutdown in local dev.
		fastTimer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-proc.done:
			fastTimer.Stop()
			return nil
		case <-ctx.Done():
			fastTimer.Stop()
			_ = proc.cmd.Process.Kill()
			<-proc.done
			return ctx.Err()
		case <-fastTimer.C:
			_ = sendGracefulShutdown(proc.cmd)
		}
	}

	timer := time.NewTimer(lkStopGraceTimeout)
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
			logger.Warn("livekit.sigkill", "escalating livekit-server shutdown to SIGKILL after grace timeout", map[string]any{
				"pid": proc.pid,
			})
		}
		_ = proc.cmd.Process.Kill()
		<-proc.done
		return nil
	}
}
