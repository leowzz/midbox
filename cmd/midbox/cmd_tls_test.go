package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/leo/midbox/internal/core"
)

func runTLSTestCLI(args ...string) (int, string, string) {
	var out, errBuf bytes.Buffer
	code := runCLI(args, ioStreams{
		in:  strings.NewReader(""),
		out: &out,
		err: &errBuf,
	})
	return code, out.String(), errBuf.String()
}

func TestCLITLSCAAndStatus(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")

	// Before CA exists, `midbox tls status --data <dir> --json` reports exists=false without creating CA.
	code, out, errOut := runTLSTestCLI("tls", "status", "--data", dataDir, "--json")
	if code != exitOK {
		t.Fatalf("tls status before init failed (code=%d): err=%s out=%s", code, errOut, out)
	}
	var before map[string]any
	if err := json.Unmarshal([]byte(out), &before); err != nil {
		t.Fatalf("decode tls status json: %v (%s)", err, out)
	}
	if before["exists"] != false || before["trusted"] != false {
		t.Fatalf("expected exists=false trusted=false, got %+v", before)
	}

	// `midbox tls ca --data <dir>` initializes and prints the persistent CA path.
	code, out, errOut = runTLSTestCLI("tls", "ca", "--data", dataDir)
	if code != exitOK {
		t.Fatalf("tls ca failed (code=%d): err=%s out=%s", code, errOut, out)
	}
	caPath := strings.TrimSpace(out)
	if !strings.HasSuffix(caPath, filepath.Join("_tls", "ca.crt")) {
		t.Fatalf("unexpected CA path: %q", caPath)
	}
	if _, err := os.Stat(caPath); err != nil {
		t.Fatalf("expected CA cert file at %s: %v", caPath, err)
	}

	// `midbox tls ca --pem --data <dir>` outputs PEM bytes.
	code, pemOut, errOut := runTLSTestCLI("tls", "ca", "--pem", "--data", dataDir)
	if code != exitOK {
		t.Fatalf("tls ca --pem failed (code=%d): err=%s", code, errOut)
	}
	if !strings.Contains(pemOut, "BEGIN CERTIFICATE") {
		t.Fatalf("expected PEM certificate output, got: %s", pemOut)
	}

	// `midbox tls status --data <dir> --json` now inspects the generated CA.
	code, statusOut, errOut := runTLSTestCLI("tls", "status", "--data", dataDir, "--json")
	if code != exitOK {
		t.Fatalf("tls status after init failed (code=%d): err=%s", code, errOut)
	}
	var after map[string]any
	if err := json.Unmarshal([]byte(statusOut), &after); err != nil {
		t.Fatalf("decode tls status json: %v", err)
	}
	if after["cert_path"] != caPath || after["subject"] != "MidBox Local Dev Root CA" {
		t.Fatalf("unexpected status metadata: %+v", after)
	}
}

func TestCLITLSCrossDirectoryInstanceDiscovery(t *testing.T) {
	emptyCwd := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })
	if err := os.Chdir(emptyCwd); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Setenv("MIDBOX_CONFIG", "")
	t.Setenv("MIDBOX_HOME", "")

	// Prepare an external running instance's data dir + CA.
	extDataDir := filepath.Join(t.TempDir(), "ext-data")
	extMgr, err := core.NewTLSManager(extDataDir, "", "")
	if err != nil {
		t.Fatalf("init external CA: %v", err)
	}

	origDiscover := discoverTLSInstances
	t.Cleanup(func() { discoverTLSInstances = origDiscover })

	// 1. Single running instance in another directory -> automatically reuses its CA.
	discoverTLSInstances = func(_ context.Context) []discoveredInstance {
		return []discoveredInstance{
			{PID: 4242, Addr: "127.0.0.1:20480", WorkDir: "/tmp/doudouai2", DataDir: extDataDir},
		}
	}
	code, out, errOut := runTLSTestCLI("tls", "ca")
	if code != exitOK {
		t.Fatalf("tls ca cross-dir failed (code=%d): err=%s", code, errOut)
	}
	if strings.TrimSpace(out) != extMgr.CACertPath() {
		t.Fatalf("expected external instance CA %q, got %q", extMgr.CACertPath(), strings.TrimSpace(out))
	}
	if _, err := os.Stat(filepath.Join(emptyCwd, ".midbox")); !os.IsNotExist(err) {
		t.Fatalf("should not create stray .midbox/ in current directory when reusing running instance")
	}

	// 2. Multiple running instances with no local .midbox/ -> refuses with clear disambiguation error.
	discoverTLSInstances = func(_ context.Context) []discoveredInstance {
		return []discoveredInstance{
			{PID: 1001, Addr: "127.0.0.1:20480", WorkDir: "/tmp/app-a", DataDir: extDataDir},
			{PID: 1002, Addr: "127.0.0.1:20481", WorkDir: "/tmp/app-b", DataDir: extDataDir},
		}
	}
	code, _, errOut = runTLSTestCLI("tls", "ca")
	if code != exitUsage || !strings.Contains(errOut, "multiple running MidBox instances") {
		t.Fatalf("expected usage error for ambiguous instances, got code=%d err=%q", code, errOut)
	}
}

func TestCLIDescribeAndEnvIncludesLiveKitAndTLS(t *testing.T) {
	code, out, errOut := runTLSTestCLI("describe", "--json")
	if code != exitOK {
		t.Fatalf("describe --json failed (code=%d): %s", code, errOut)
	}
	var desc fullDescription
	if err := json.Unmarshal([]byte(out), &desc); err != nil {
		t.Fatalf("unmarshal describe json: %v", err)
	}
	foundTLS := false
	for _, c := range desc.Commands {
		if c.Name == "tls" {
			foundTLS = true
			break
		}
	}
	if !foundTLS {
		t.Fatalf("expected 'tls' command in describe output")
	}

	foundLK := false
	for _, s := range desc.Services {
		if s.Type == "livekit" {
			foundLK = true
			if s.DefaultPort != 7880 || !s.ManagedRuntime {
				t.Fatalf("unexpected livekit service meta: %+v", s)
			}
			break
		}
	}
	if !foundLK {
		t.Fatalf("expected 'livekit' service in describe output")
	}

	// Verify env var generation prefers live Metrics.Extra RTC ports when shifted on conflict.
	entries := buildServiceEnvVars(core.ServiceSnapshot{
		Host:  "127.0.0.1",
		Port:  27880,
		State: core.StateRunning,
		Meta:  core.ServiceMeta{Type: "livekit", DefaultPort: 7880},
		Options: map[string]any{
			"api_key":      "mykey",
			"api_secret":   "mysecret",
			"rtc_tcp_port": 7881,
			"rtc_udp_port": 7882,
		},
		Metrics: core.ServiceMetrics{
			Extra: map[string]any{
				"rtc_tcp_port": float64(27881),
				"rtc_udp_port": float64(27882),
			},
		},
	})
	kv := make(map[string]string, len(entries))
	for _, e := range entries {
		kv[e.Key] = e.Value
	}
	if kv["LIVEKIT_URL"] != "ws://127.0.0.1:27880" ||
		kv["LIVEKIT_HTTP_URL"] != "http://127.0.0.1:27880" ||
		kv["LIVEKIT_API_KEY"] != "mykey" ||
		kv["LIVEKIT_API_SECRET"] != "mysecret" ||
		kv["LIVEKIT_RTC_TCP_PORT"] != "27881" ||
		kv["LIVEKIT_RTC_UDP_PORT"] != "27882" {
		t.Fatalf("unexpected livekit env vars: %+v", kv)
	}
}
