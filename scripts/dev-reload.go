//go:build ignore

// Zero-dependency Go hot-reloader for `make dev` and `make dev-api`.
// Watches cmd/, internal/ (excluding internal/console/dist), and go.mod,
// incrementally rebuilds ./cmd/midbox, and gracefully restarts the server on change.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type fileSig struct {
	modUnixNano int64
	size        int64
}

func main() {
	race := flag.Bool("race", true, "Build with Go race detector (-race)")
	poll := flag.Duration("poll", 250*time.Millisecond, "Filesystem poll interval")
	debounce := flag.Duration("debounce", 200*time.Millisecond, "Debounce window after change")
	findFreeAddr := flag.String("find-free-addr", "", "Resolve a free TCP host:port starting from the given address, print it, and exit")
	flag.Parse()

	if target := strings.TrimSpace(*findFreeAddr); target != "" {
		resolved, err := resolveFreeTCPAddr(target)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[dev-reload] failed to find free address near %s: %v\n", target, err)
			os.Exit(1)
		}
		if resolved != target {
			fmt.Fprintf(os.Stderr, "[dev-reload] %s is already in use; switched to %s\n", target, resolved)
		}
		fmt.Println(resolved)
		return
	}

	serverArgs := flag.Args()
	if len(serverArgs) == 0 {
		serverArgs = []string{"serve", "--debug"}
	}

	tmpDir, err := os.MkdirTemp("", "midbox-dev-bin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "[dev-reload] failed to create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	binPath := filepath.Join(tmpDir, "midbox")
	nextBinPath := filepath.Join(tmpDir, "midbox.next")

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	initialPPID := os.Getppid()

	var currentCmd *exec.Cmd
	var currentDone chan error

	stopCurrent := func() {
		if currentCmd == nil || currentCmd.Process == nil {
			return
		}
		_ = currentCmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-currentDone:
		case <-time.After(7 * time.Second):
			_ = currentCmd.Process.Kill()
			<-currentDone
		}
		currentCmd = nil
		currentDone = nil
	}
	defer stopCurrent()

	buildAndSwap := func(reason string) bool {
		t0 := time.Now()
		fmt.Fprintf(os.Stderr, "[dev-reload] %s -> building ./cmd/midbox...\n", reason)
		buildArgs := []string{"build"}
		if *race {
			buildArgs = append(buildArgs, "-race")
		}
		buildArgs = append(buildArgs, "-o", nextBinPath, "./cmd/midbox")
		buildCmd := exec.Command("go", buildArgs...)
		buildCmd.Stdout = os.Stdout
		buildCmd.Stderr = os.Stderr
		if err := buildCmd.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "[dev-reload] build failed (%v); keeping previous server running\n", err)
			return false
		}

		stopCurrent()

		if err := os.Rename(nextBinPath, binPath); err != nil {
			fmt.Fprintf(os.Stderr, "[dev-reload] failed to swap binary: %v\n", err)
			return false
		}

		cmd := exec.Command(binPath, serverArgs...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "[dev-reload] failed to start midbox: %v\n", err)
			return false
		}
		done := make(chan error, 1)
		go func() {
			done <- cmd.Wait()
		}()
		currentCmd = cmd
		currentDone = done
		fmt.Fprintf(os.Stderr, "[dev-reload] restarted in %dms (pid %d)\n", time.Since(t0).Milliseconds(), cmd.Process.Pid)
		return true
	}

	prevSnap := scanTree()
	if !buildAndSwap("initial start") {
		os.Exit(1)
	}

	ticker := time.NewTicker(*poll)
	defer ticker.Stop()

	var pendingReason string
	var lastChange time.Time

	for {
		select {
		case sig := <-sigCh:
			fmt.Fprintf(os.Stderr, "\n[dev-reload] received %s, shutting down...\n", sig)
			return

		case err := <-currentDone:
			// Server exited unexpectedly (e.g. port in use); keep watching so user can fix & save.
			if err != nil && !errors.Is(err, os.ErrProcessDone) {
				fmt.Fprintf(os.Stderr, "[dev-reload] server exited (%v); waiting for Go file changes to restart...\n", err)
			} else {
				fmt.Fprintf(os.Stderr, "[dev-reload] server exited; waiting for Go file changes to restart...\n")
			}
			currentCmd = nil
			currentDone = nil

		case <-ticker.C:
			if os.Getppid() != initialPPID {
				fmt.Fprintf(os.Stderr, "[dev-reload] parent exited, shutting down...\n")
				return
			}
			curSnap := scanTree()
			if changed := diffSnap(prevSnap, curSnap); changed != "" {
				prevSnap = curSnap
				pendingReason = changed
				lastChange = time.Now()
			}
			if pendingReason != "" && time.Since(lastChange) >= *debounce {
				reason := pendingReason
				pendingReason = ""
				buildAndSwap(reason)
			}
		}
	}
}

func scanTree() map[string]fileSig {
	out := make(map[string]fileSig, 128)
	watchRoots := []string{"cmd", "internal", "go.mod"}
	for _, root := range watchRoots {
		info, err := os.Stat(root)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			out[root] = fileSig{modUnixNano: info.ModTime().UnixNano(), size: info.Size()}
			continue
		}
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			clean := filepath.ToSlash(p)
			if d.IsDir() {
				name := d.Name()
				if strings.HasPrefix(name, ".") || clean == "internal/console/dist" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			out[clean] = fileSig{modUnixNano: fi.ModTime().UnixNano(), size: fi.Size()}
			return nil
		})
	}
	return out
}

func diffSnap(prev, cur map[string]fileSig) string {
	for p, sig := range cur {
		old, ok := prev[p]
		if !ok {
			return "added " + p
		}
		if old != sig {
			return "changed " + p
		}
	}
	for p := range prev {
		if _, ok := cur[p]; !ok {
			return "removed " + p
		}
	}
	return ""
}

func resolveFreeTCPAddr(preferred string) (string, error) {
	host, portStr, err := net.SplitHostPort(preferred)
	if err != nil {
		return "", fmt.Errorf("invalid address %q: %w", preferred, err)
	}
	basePort, err := strconv.Atoi(portStr)
	if err != nil || basePort < 0 || basePort > 65535 {
		return "", fmt.Errorf("invalid port %q", portStr)
	}

	tryBind := func(port int) (string, bool) {
		cand := net.JoinHostPort(host, strconv.Itoa(port))
		ln, err := net.Listen("tcp", cand)
		if err != nil {
			return "", false
		}
		actualPort := port
		if ta, ok := ln.Addr().(*net.TCPAddr); ok {
			actualPort = ta.Port
		}
		_ = ln.Close()
		return net.JoinHostPort(host, strconv.Itoa(actualPort)), true
	}

	if basePort == 0 {
		if addr, ok := tryBind(0); ok {
			return addr, nil
		}
		return "", fmt.Errorf("no ephemeral port available on %q", host)
	}

	const maxScan = 100
	for step := 0; step <= maxScan && basePort+step <= 65535; step++ {
		if addr, ok := tryBind(basePort + step); ok {
			return addr, nil
		}
	}
	if addr, ok := tryBind(0); ok {
		return addr, nil
	}
	return "", fmt.Errorf("no free port found near %s", preferred)
}
