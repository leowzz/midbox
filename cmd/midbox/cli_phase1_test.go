package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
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
