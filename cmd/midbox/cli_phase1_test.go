package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestHoistLeadingGlobalFlags(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		wantOK   bool
		wantCmd  string
		wantArgs []string
	}{
		{
			name:     "addr before pg",
			args:     []string{"--addr", "127.0.0.1:20489", "pg", "SELECT 1"},
			wantOK:   true,
			wantCmd:  "pg",
			wantArgs: []string{"--addr", "127.0.0.1:20489", "SELECT 1"},
		},
		{
			name:     "addr and json before ns fork",
			args:     []string{"--addr=127.0.0.1:20489", "--json", "ns", "fork", "default@seed", "slot2"},
			wantOK:   true,
			wantCmd:  "ns",
			wantArgs: []string{"fork", "--addr=127.0.0.1:20489", "--json", "default@seed", "slot2"},
		},
		{
			name:     "addr before down",
			args:     []string{"--addr", "127.0.0.1:20489", "down", "--json"},
			wantOK:   true,
			wantCmd:  "down",
			wantArgs: []string{"--addr", "127.0.0.1:20489", "--json"},
		},
		{
			name:   "serve fallback with enable",
			args:   []string{"--addr", "127.0.0.1:20480", "--enable", "redis"},
			wantOK: false,
		},
		{
			name:   "serve fallback with addr only",
			args:   []string{"--addr", "127.0.0.1:20480"},
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd, gotArgs, ok := hoistLeadingGlobalFlags(tc.args)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v, want %v (cmd=%q args=%v)", ok, tc.wantOK, cmd, gotArgs)
			}
			if !ok {
				return
			}
			if cmd != tc.wantCmd || !reflect.DeepEqual(gotArgs, tc.wantArgs) {
				t.Fatalf("got (%q, %v), want (%q, %v)", cmd, gotArgs, tc.wantCmd, tc.wantArgs)
			}
		})
	}
}

func TestCmdDownHonorsAddrWithoutTouchingLocalPID(t *testing.T) {
	t.Setenv("MIDBOX_REGISTRY_DIR", t.TempDir())
	var out, errBuf bytes.Buffer
	code := runCLI([]string{"--addr", "127.0.0.1:49999", "down", "--json"}, ioStreams{out: &out, err: &errBuf})
	if code != exitOK {
		t.Fatalf("expected exit 0, got %d (out=%s err=%s)", code, out.String(), errBuf.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
		t.Fatalf("invalid json: %v (%s)", err, out.String())
	}
	if resp["status"] != "not_running" || resp["stopped"] != false || resp["addr"] != "127.0.0.1:49999" {
		t.Fatalf("unexpected down response: %+v", resp)
	}
}

func TestNSForkAndStartEnabledCLI(t *testing.T) {
	var lastMethod, lastPath string
	var lastBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.Path
		lastBody = nil
		_ = json.NewDecoder(r.Body).Decode(&lastBody)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/projects/default/fork":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"source":      "default",
				"target":      "slot2",
				"snapshot":    "memory-seeded",
				"started":     []string{"postgres"},
				"duration_ms": 12.3,
			})
		case "/api/services/start-enabled":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":  "ok",
				"project": r.URL.Query().Get("project"),
				"started": []string{"postgres", "redis"},
				"errors":  map[string]any{},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	code := runCLI([]string{"--addr", srv.URL, "ns", "fork", "default@memory-seeded", "slot2", "--json"}, ioStreams{out: &out, err: &errBuf})
	if code != exitOK {
		t.Fatalf("ns fork failed: code=%d err=%s out=%s", code, errBuf.String(), out.String())
	}
	if lastMethod != http.MethodPost || lastPath != "/api/projects/default/fork" {
		t.Fatalf("unexpected request: %s %s", lastMethod, lastPath)
	}
	if lastBody["target"] != "slot2" || lastBody["snapshot"] != "memory-seeded" || lastBody["start"] != true {
		t.Fatalf("unexpected fork payload: %+v", lastBody)
	}

	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"--addr", srv.URL, "start", "--enabled", "--ns", "slot2", "--json"}, ioStreams{out: &out, err: &errBuf})
	if code != exitOK {
		t.Fatalf("start --enabled failed: code=%d err=%s out=%s", code, errBuf.String(), out.String())
	}
	if lastPath != "/api/services/start-enabled" {
		t.Fatalf("unexpected start-enabled path: %s", lastPath)
	}
}

func TestEphemeralSafetyAndRuntimeExtCLI(t *testing.T) {
	if isSafeEphemeralCleanupDir("/tmp/important") {
		t.Fatalf("expected non-ephemeral dir to be rejected")
	}
	if !isSafeEphemeralCleanupDir("/tmp/midbox-ephemeral-12345") {
		t.Fatalf("expected midbox-ephemeral-* dir to be allowed")
	}

	// Reject combining --ephemeral with --config.
	var out, errBuf bytes.Buffer
	code := runCLI([]string{"up", "--ephemeral", "--config", filepath.Join(t.TempDir(), "x.json")}, ioStreams{out: &out, err: &errBuf})
	if code != exitUsage || !strings.Contains(errBuf.String(), "ephemeral") {
		t.Fatalf("expected usage error for --ephemeral + --config, got code=%d err=%s", code, errBuf.String())
	}

	// runtime ext list works offline cleanly.
	out.Reset()
	errBuf.Reset()
	code = runCLI([]string{"runtime", "ext", "list", "postgres", "--version", "18", "--cache-dir", t.TempDir(), "--json"}, ioStreams{out: &out, err: &errBuf})
	if code != exitOK {
		t.Fatalf("runtime ext list failed: code=%d err=%s out=%s", code, errBuf.String(), out.String())
	}
}

func TestEphemeralAutoPortsStopResumeAndInitFailCleanupE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping E2E in short mode")
	}
	bin := buildMidboxTestBin(t)
	regDir := t.TempDir()
	neutralDir := t.TempDir()
	env := append(os.Environ(), "MIDBOX_REGISTRY_DIR="+regDir, "MIDBOX_DISCOVERY_SCOPE=registry")

	runBin := func(args ...string) ([]byte, error) {
		cmd := exec.Command(bin, args...)
		cmd.Dir = neutralDir
		cmd.Env = env
		return cmd.CombinedOutput()
	}

	// Best-effort occupy default ports so ephemeral must auto-allocate free ports for non-PG services.
	var listeners []net.Listener
	for _, port := range []int{6379, 4222, 4318, 9789} {
		if ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port))); err == nil {
			listeners = append(listeners, ln)
		}
	}
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()

	// 1. Ephemeral up with multiple non-PG services must succeed without port conflicts.
	upOut, err := runBin("up", "--ephemeral", "--enable", "redis,nats,otlp,webhook", "--wait", "15s", "--json")
	if err != nil {
		t.Fatalf("up --ephemeral failed: %v\n%s", err, string(upOut))
	}
	var upResp struct {
		PID      int    `json:"pid"`
		Addr     string `json:"addr"`
		Services []struct {
			Meta struct {
				Type string `json:"type"`
			} `json:"meta"`
			State string `json:"state"`
			Port  int    `json:"port"`
		} `json:"services"`
	}
	if err := json.Unmarshal(upOut, &upResp); err != nil {
		t.Fatalf("decode up json: %v\n%s", err, string(upOut))
	}
	defer func() {
		_, _ = runBin("down", "--addr", upResp.Addr, "--json")
	}()

	stateBySvc := make(map[string]string)
	for _, s := range upResp.Services {
		stateBySvc[s.Meta.Type] = s.State
	}
	for _, wantSvc := range []string{"redis", "nats", "otlp", "webhook"} {
		if stateBySvc[wantSvc] != "running" {
			t.Fatalf("expected %s running in ephemeral mode, got %q (all=%+v)", wantSvc, stateBySvc[wantSvc], stateBySvc)
		}
	}

	// 2. stop all must preserve enabled bits so start --enabled restores all 4 services.
	if out, err := runBin("--addr", upResp.Addr, "stop", "all", "--json"); err != nil {
		t.Fatalf("stop all failed: %v\n%s", err, string(out))
	}
	startOut, err := runBin("--addr", upResp.Addr, "start", "--enabled", "--json")
	if err != nil {
		t.Fatalf("start --enabled failed: %v\n%s", err, string(startOut))
	}
	var startResp struct {
		Started []string `json:"started"`
	}
	if err := json.Unmarshal(startOut, &startResp); err != nil {
		t.Fatalf("decode start --enabled: %v\n%s", err, string(startOut))
	}
	if len(startResp.Started) != 4 {
		t.Fatalf("expected 4 services resumed by start --enabled after stop all, got %v", startResp.Started)
	}

	if out, err := runBin("down", "--addr", upResp.Addr, "--json"); err != nil {
		t.Fatalf("down ephemeral failed: %v\n%s", err, string(out))
	}

	// 3. Ephemeral up --manifest with failing init hook must inject MIDBOX_ADDR/MIDBOX_NS and NOT leak daemon.
	if runtime.GOOS == "windows" {
		return
	}
	mDir := t.TempDir()
	capturedFile := filepath.Join(mDir, "hook.env")
	manifestPath := filepath.Join(mDir, "midbox.yaml")
	manifest := "namespace: default\nservices:\n  redis:\n    enabled: true\ninit:\n  - \"printf '%s|%s' \\\"$MIDBOX_ADDR\\\" \\\"$MIDBOX_NS\\\" > " + capturedFile + " && exit 1\"\n"
	if err := os.WriteFile(manifestPath, []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	failOut, failErr := runBin("up", "--ephemeral", "--manifest", manifestPath, "--wait", "15s", "--json")
	if failErr == nil {
		t.Fatalf("expected up --ephemeral --manifest with failing init to fail, got:\n%s", string(failOut))
	}
	hookEnv, err := os.ReadFile(capturedFile)
	if err != nil {
		t.Fatalf("expected init hook to run and write %s: %v", capturedFile, err)
	}
	parts := strings.Split(string(hookEnv), "|")
	if len(parts) != 2 || parts[0] == "" || parts[0] == "127.0.0.1:20480" || parts[1] != "default" {
		t.Fatalf("unexpected init hook MIDBOX_ADDR|MIDBOX_NS = %q", string(hookEnv))
	}
	// Verify no leaked ephemeral daemon remains registered/alive in isolated registry.
	psOut, err := runBin("ps", "-a", "--json")
	if err != nil {
		t.Fatalf("ps -a failed: %v\n%s", err, string(psOut))
	}
	var psResp struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(psOut, &psResp); err != nil {
		t.Fatalf("decode ps -a: %v\n%s", err, string(psOut))
	}
	if psResp.Count != 0 {
		t.Fatalf("expected 0 leaked midbox instances after failed ephemeral manifest init, got %d:\n%s", psResp.Count, string(psOut))
	}
}
