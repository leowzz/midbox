//go:build unix

package scenario

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// startRedis starts only the explicitly supplied, trusted executable. Never
// inherit server options, a DB directory, credentials or a TCP listener.
func startRedis(ctx context.Context, binary string) (string, string, func() error, error) {
	if !filepath.IsAbs(binary) {
		return "", "", nil, errors.New("redis-server requires an absolute path")
	}
	info, err := os.Stat(binary)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return "", "", nil, errors.New("redis-server executable unavailable")
	}
	// A short directory avoids the platform-specific AF_UNIX path limit.
	dir, err := os.MkdirTemp("/tmp", "midbox-redis-")
	if err != nil {
		return "", "", nil, errors.New("private runtime directory unavailable")
	}
	addr := filepath.Join(dir, "local.sock")
	cmd := exec.Command(binary, "--port", "0", "--unixsocket", addr, "--unixsocketperm", "700",
		"--save", "", "--appendonly", "no", "--dir", dir, "--daemonize", "no",
		"--maxmemory", "32mb", "--maxclients", "16", "--loglevel", "warning")
	cmd.Env = []string{"HOME=" + dir, "LC_ALL=C"}
	cmd.Dir = dir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(dir)
		return "", "", nil, errors.New("cannot start private redis-server")
	}

	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	stop := func() error {
		pgid := -cmd.Process.Pid
		_ = syscall.Kill(pgid, syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			_ = syscall.Kill(pgid, syscall.SIGKILL)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				return errors.New("redis-server did not exit")
			}
		}
		// A wrapper may leave a child behind even if its leader has exited.
		_ = syscall.Kill(pgid, syscall.SIGKILL)
		return os.RemoveAll(dir)
	}

	startCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-startCtx.Done():
			return "", "", nil, errors.Join(errors.New("redis-server readiness timed out"), stop())
		case <-done:
			return "", "", nil, errors.Join(errors.New("redis-server exited before readiness"), stop())
		case <-tick.C:
			if version := redisVersion(startCtx, addr); version != "" {
				return addr, version, stop, nil
			}
		}
	}
}

// Use the private server's reported version, not its path or arbitrary output
// from a subprocess. INFO server responds with one RESP bulk string.
func redisVersion(ctx context.Context, addr string) string {
	conn, closeConn, err := dial(ctx, "unix", addr)
	if err != nil {
		return ""
	}
	defer closeConn()
	if _, err := io.WriteString(conn, "INFO server\r\n"); err != nil {
		return ""
	}
	r := bufio.NewReader(io.LimitReader(conn, 65536))
	header, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(header, "$") {
		return ""
	}
	size, err := strconv.Atoi(strings.TrimSpace(header[1:]))
	if err != nil || size <= 0 || size > 64000 {
		return ""
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return ""
	}
	for _, line := range strings.Split(string(body), "\r\n") {
		if v, ok := strings.CutPrefix(line, "redis_version:"); ok && buildLabel.MatchString(v) {
			return v
		}
	}
	return ""
}
