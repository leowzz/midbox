package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestSnapshotWorldAndMountsCLI(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/world/snapshots"):
			if strings.HasSuffix(r.URL.Path, "/apply") {
				_ = json.NewEncoder(w).Encode(map[string]any{"active_snapshot": "w1", "backup_name": "_last", "duration_ms": 11.2})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{"snapshot": map[string]any{"name": "w1"}, "duration_ms": 9.8})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/world/snapshots":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "default", "active_snapshot": "w1", "snapshots": []any{}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/world/snapshots/w1":
			_ = json.NewEncoder(w).Encode(map[string]any{"deleted": "w1", "project": "default"})
		case r.Method == http.MethodPut && r.URL.Path == "/api/projects/eval/mounts/data_root":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "eval", "alias": "data_root", "path": "/tmp/data_root"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/projects/eval/mounts":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "eval", "mounted_dirs": map[string]any{"data_root": "/tmp/data_root"}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/projects/eval/mounts/data_root":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "eval", "deleted": "data_root"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	run := func(args ...string) {
		t.Helper()
		var out, errBuf bytes.Buffer
		code := runCLI(append([]string{"--addr", srv.URL}, args...), ioStreams{out: &out, err: &errBuf})
		if code != exitOK {
			t.Fatalf("cli %v failed: code=%d err=%s out=%s", args, code, errBuf.String(), out.String())
		}
	}

	run("snapshot", "create", "world", "w1", "--json")
	run("snapshot", "list", "--world", "--json")
	run("snapshot", "apply", "--world", "w1", "--json")
	run("snapshot", "delete", "world", "w1", "--json")
	run("ns", "mount", "data_root", "/tmp/data_root", "--ns", "eval", "--json")
	run("ns", "mounts", "--ns", "eval", "--json")
	run("ns", "unmount", "data_root", "--ns", "eval", "--json")

	joined := strings.Join(seen, "\n")
	for _, want := range []string{
		"POST /api/world/snapshots",
		"GET /api/world/snapshots",
		"POST /api/world/snapshots/w1/apply",
		"DELETE /api/world/snapshots/w1",
		"PUT /api/projects/eval/mounts/data_root",
		"GET /api/projects/eval/mounts",
		"DELETE /api/projects/eval/mounts/data_root",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected request %q in:\n%s", want, joined)
		}
	}
}

func TestEnvRenderTemplatesAndMountVars(t *testing.T) {
	entries := []envEntry{
		{Key: "POSTGRES_URL", Value: "postgresql://postgres@127.0.0.1:5433/iris_test"},
		{Key: "REDIS_URL", Value: "redis://127.0.0.1:6380/0"},
	}
	entries = appendMountEnvEntries(entries, map[string]string{"data-root": "/tmp/slot/data"})
	vars := buildEnvTemplateVars("slot-2", entries)

	got, err := renderEnvTemplate("ns={{.MIDBOX_NS}}\nspaced={{ .REDIS_URL }}\ntrim= {{- .MIDBOX_NS -}} \nmissing={{.NO_SUCH_VAR}}\ncomment={{/* ignore */}}\ndsn=${POSTGRES_ASYNC_URL}\nfallback=${MISSING_KEY:-def}\nmount=${MIDBOX_MOUNT_DATA_ROOT}\n", vars)
	if err != nil {
		t.Fatalf("renderEnvTemplate failed: %v", err)
	}
	want := "ns=slot-2\nspaced=redis://127.0.0.1:6380/0\ntrim=slot-2missing=\ncomment=\ndsn=postgresql+asyncpg://postgres@127.0.0.1:5433/iris_test\nfallback=def\nmount=/tmp/slot/data\n"
	if got != want {
		t.Fatalf("rendered:\n%q\nwant:\n%q", got, want)
	}
	if _, err := renderEnvTemplate("broken={{.MIDBOX_NS", vars); err == nil {
		t.Fatalf("expected error for unclosed template action")
	}

	outPath := filepath.Join(t.TempDir(), "common.yaml")
	tmplPath := filepath.Join(t.TempDir(), "common.tmpl.yaml")
	_ = os.WriteFile(tmplPath, []byte("db: ${POSTGRES_ASYNC_URL}\n"), 0o644)
	var out bytes.Buffer
	if err := runEnvRender(tmplPath, outPath, "slot-2", entries, ioStreams{out: &out}); err != nil {
		t.Fatalf("runEnvRender failed: %v", err)
	}
	data, _ := os.ReadFile(outPath)
	if string(data) != "db: postgresql+asyncpg://postgres@127.0.0.1:5433/iris_test\n" {
		t.Fatalf("unexpected rendered file: %q", string(data))
	}
}

func TestApplyProfileInjectsMidboxAddrAndNS(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell init hook test")
	}
	t.Setenv("MIDBOX_ADDR", "127.0.0.1:20480")
	t.Setenv("MIDBOX_NS", "wrong-ns")
	t.Setenv("MIDBOX_INSTANCE", "99999")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/projects":
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]any{{"name": "default"}}})
		case r.Method == http.MethodPut && r.URL.Path == "/api/projects/default":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "updated"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/services":
			_ = json.NewEncoder(w).Encode(map[string]any{"project": "default", "services": []any{}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	outFile := filepath.Join(dir, "captured.env")
	manifestPath := filepath.Join(dir, "midbox.yaml")
	manifest := "namespace: default\ninit:\n  - \"printf '%s|%s|%s' \\\"$MIDBOX_ADDR\\\" \\\"$MIDBOX_NS\\\" \\\"$MIDBOX_INSTANCE\\\" > " + outFile + "\"\n"
	if err := os.WriteFile(manifestPath, []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}

	_, disp := normalizeBaseURL(srv.URL)
	api := newAPIClient(srv.URL, disp, 5*time.Second)
	var out, errBuf bytes.Buffer
	if _, err := applyProfile(context.Background(), api, manifestPath, "", "", 5*time.Second, false, ioStreams{out: &out, err: &errBuf}); err != nil {
		t.Fatalf("applyProfile failed: %v (err=%s)", err, errBuf.String())
	}

	gotBytes, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read captured env: %v", err)
	}
	want := disp + "|default|"
	if string(gotBytes) != want {
		t.Fatalf("init hook env = %q, want %q", string(gotBytes), want)
	}
}
