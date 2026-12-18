//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMatchesMidboxCommandLineAndExecutable(t *testing.T) {
	// Reject .test and unrelated binaries whose names merely contain "midbox".
	for _, bad := range []string{
		"/tmp/midbox.test",
		"/usr/local/bin/kill-midbox",
		"/usr/local/bin/not-midbox",
	} {
		if matchesMidboxExecutable(bad, "") {
			t.Fatalf("matchesMidboxExecutable(%q) should be false", bad)
		}
	}

	// Reject MidBox client subcommands even when expectedExe matches!
	for _, clientCmd := range []string{
		"/usr/local/bin/midbox health --wait 60s",
		"/usr/local/bin/midbox ps -a",
		"/usr/local/bin/midbox down --all",
		"/usr/local/bin/midbox status --json",
		"/usr/local/bin/midbox up --enable redis",
		"/usr/local/bin/midbox serve --help",
		"/usr/local/bin/midbox --version",
	} {
		if matchesMidboxCommandLine(clientCmd, "/usr/local/bin/midbox", "") {
			t.Fatalf("matchesMidboxCommandLine(%q) must reject client/help subcommand", clientCmd)
		}
	}

	// Accept real MidBox server invocations.
	for _, serverCmd := range []string{
		"/usr/local/bin/midbox",
		"/usr/local/bin/midbox serve --addr 127.0.0.1:8080",
		"/usr/local/bin/midbox --addr :9090 --no-autostart",
	} {
		if !matchesMidboxCommandLine(serverCmd, "/usr/local/bin/midbox", "") {
			t.Fatalf("matchesMidboxCommandLine(%q) should be true", serverCmd)
		}
	}

	// Space-containing binary path: both symlinked absolute path and relative path with workDirHint.
	root := t.TempDir()
	realDir := filepath.Join(root, "real space dir")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	realBin := filepath.Join(realDir, "midbox")
	if err := os.WriteFile(realBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(root, "link space dir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	linkBin := filepath.Join(linkDir, "midbox")

	// Symlinked path with spaces vs resolved meta.Exe.
	if !matchesMidboxCommandLine(linkBin+" serve --addr 127.0.0.1:8080", realBin, "") {
		t.Fatalf("expected symlinked space-containing path %q to match resolved %q", linkBin, realBin)
	}
	// Client subcommand on symlinked space-containing path must still be rejected.
	if matchesMidboxCommandLine(linkBin+" health --wait 30s", realBin, "") {
		t.Fatalf("expected client subcommand on space-containing path to be rejected")
	}
	// Relative space-containing path with workDirHint.
	if !matchesMidboxCommandLine("./real space dir/midbox serve --addr :8080", realBin, root) {
		t.Fatalf("expected relative space-containing path with workDirHint to match")
	}

	// Unrelated editor/tool referencing a MidBox binary path must NEVER match.
	for _, unrelated := range []string{
		"vim " + realBin,
		"grep midbox /var/log/syslog",
		"tail -f midbox.log",
		"/bin/sh -c " + realBin,
	} {
		if matchesMidboxCommandLine(unrelated, "", "") {
			t.Fatalf("matchesMidboxCommandLine(%q) must be false", unrelated)
		}
	}
}
