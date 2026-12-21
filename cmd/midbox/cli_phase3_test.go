package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestPhase3DiffCanaryExportImportAndBundleCLI(t *testing.T) {
	canaryClean := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/overview":
			_ = json.NewEncoder(w).Encode(map[string]any{"active_project": "default"})
		case "/api/services":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "default", "services": []any{}})
		case "/api/world/diff":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "default", "from": "w1", "to": "active", "changed": true})
		case "/api/world/canaries":
			total := 0
			if !canaryClean {
				total = 1
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"project":          "default",
				"clean":            canaryClean,
				"checked_canaries": []string{"tok"},
				"total_hits":       total,
				"hits":             []any{},
			})
		case "/api/world/snapshots/w1/export":
			_ = json.NewEncoder(w).Encode(map[string]any{"archive_path": "/tmp/w1.tar.gz", "sha256": "deadbeef", "size_bytes": 123})
		case "/api/world/snapshots/import":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "default", "snapshot": map[string]any{"name": "w1-imp"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	run := func(args ...string) int {
		t.Helper()
		var out, errBuf bytes.Buffer
		return runCLI(append([]string{"--addr", srv.URL}, args...), ioStreams{out: &out, err: &errBuf})
	}

	if code := run("diff", "w1", "active", "--json"); code != exitOK {
		t.Fatalf("diff failed with exit %d", code)
	}
	if code := run("canary", "tok", "--assert-zero", "--json"); code != exitOK {
		t.Fatalf("canary clean assert-zero failed with exit %d", code)
	}
	canaryClean = false
	if code := run("canary", "tok", "--assert-zero", "--json"); code != exitErr {
		t.Fatalf("expected exit 1 on canary hit with --assert-zero, got %d", code)
	}
	if code := run("snapshot", "export", "world", "w1", "--out", "/tmp/w1.tar.gz", "--json"); code != exitOK {
		t.Fatalf("snapshot export failed with exit %d", code)
	}
	if code := run("snapshot", "import", "world", "--from", "/tmp/w1.tar.gz", "--name", "w1-imp", "--json"); code != exitOK {
		t.Fatalf("snapshot import failed with exit %d", code)
	}

	bundleOut := filepath.Join(t.TempDir(), "forensic.tar.gz")
	canaryClean = true
	if code := run("bundle", "export", "--out", bundleOut, "--baseline", "w1", "--canaries", "tok", "--json"); code != exitOK {
		t.Fatalf("bundle export failed with exit %d", code)
	}
}
