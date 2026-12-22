package main

import (
	"bytes"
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

	// Verify env var generation for livekit.
	entries := buildServiceEnvVars(core.ServiceSnapshot{
		Host: "127.0.0.1",
		Port: 27880,
		Meta: core.ServiceMeta{Type: "livekit", DefaultPort: 7880},
		Options: map[string]any{
			"api_key":      "mykey",
			"api_secret":   "mysecret",
			"rtc_tcp_port": 27881,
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
		kv["LIVEKIT_RTC_TCP_PORT"] != "27881" {
		t.Fatalf("unexpected livekit env vars: %+v", kv)
	}
}
