package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func runTestCLI(stdin string, args ...string) (int, string, string) {
	var out, errBuf bytes.Buffer
	code := runCLI(args, ioStreams{
		in:  strings.NewReader(stdin),
		out: &out,
		err: &errBuf,
	})
	return code, out.String(), errBuf.String()
}

func TestPostgresEnvExports(t *testing.T) {
	svc := core.ServiceSnapshot{
		Meta:  core.ServiceMeta{Type: "postgres", DefaultPort: 5432},
		Host:  "0.0.0.0",
		Port:  5439,
		State: core.StateRunning,
		Options: map[string]any{
			"username": "devuser",
			"database": "shop_dev",
		},
	}

	entries := buildEnvEntries("http://127.0.0.1:8080", []core.ServiceSnapshot{svc}, nil, false)
	kv := make(map[string]string, len(entries))
	for _, e := range entries {
		kv[e.Key] = e.Value
	}

	wantURL := "postgresql://devuser@127.0.0.1:5439/shop_dev"
	wantAsyncURL := "postgresql+asyncpg://devuser@127.0.0.1:5439/shop_dev"
	checks := map[string]string{
		"POSTGRES_HOST":      "127.0.0.1",
		"POSTGRES_PORT":      "5439",
		"POSTGRES_USER":      "devuser",
		"POSTGRES_PASSWORD":  "",
		"POSTGRES_DB":        "shop_dev",
		"POSTGRES_URL":       wantURL,
		"POSTGRES_ASYNC_URL": wantAsyncURL,
		"DATABASE_URL":       wantURL,
	}
	for k, want := range checks {
		if got := kv[k]; got != want {
			t.Fatalf("env %s = %q, want %q", k, got, want)
		}
	}

	// Default options fallback when Options is nil and Port is 0.
	defEntries := buildServiceEnvVars(core.ServiceSnapshot{
		Meta:  core.ServiceMeta{Type: "postgres", DefaultPort: 5432},
		Host:  "127.0.0.1",
		Port:  0,
		State: core.StateRunning,
	})
	defKV := make(map[string]string, len(defEntries))
	for _, e := range defEntries {
		defKV[e.Key] = e.Value
	}
	if defKV["DATABASE_URL"] != "postgresql://postgres@127.0.0.1:5432/midbox" {
		t.Fatalf("default DATABASE_URL = %q", defKV["DATABASE_URL"])
	}
	if defKV["POSTGRES_URL"] != defKV["DATABASE_URL"] {
		t.Fatalf("POSTGRES_URL (%q) != DATABASE_URL (%q)", defKV["POSTGRES_URL"], defKV["DATABASE_URL"])
	}
}

func TestDescribeAndListIncludePostgresAndCommands(t *testing.T) {
	code, out, errOut := runTestCLI("", "list", "--json")
	if code != exitOK {
		t.Fatalf("midbox list --json failed: code=%d err=%s", code, errOut)
	}
	var metas []core.ServiceMeta
	if err := json.Unmarshal([]byte(out), &metas); err != nil {
		t.Fatalf("decode list --json: %v", err)
	}
	foundPG := false
	for _, m := range metas {
		if m.Type == "postgres" {
			foundPG = true
			if m.DefaultPort != 5432 || m.Workbench != "sql" {
				t.Fatalf("unexpected postgres meta: %+v", m)
			}
		}
	}
	if !foundPG {
		t.Fatalf("postgres missing from midbox list: %+v", metas)
	}

	// Full describe
	code, out, errOut = runTestCLI("", "describe", "--json")
	if code != exitOK {
		t.Fatalf("describe --json failed: code=%d err=%s", code, errOut)
	}
	var full fullDescription
	if err := json.Unmarshal([]byte(out), &full); err != nil {
		t.Fatalf("decode describe --json: %v", err)
	}
	cmdSet := map[string]bool{}
	for _, c := range full.Commands {
		cmdSet[c.Name] = true
	}
	for _, want := range []string{"pg", "snapshot", "runtime"} {
		if !cmdSet[want] {
			t.Fatalf("describe missing command %q", want)
		}
	}
	if full.EnvVars["MIDBOX_RUNTIME_DIR"] == "" {
		t.Fatalf("describe missing MIDBOX_RUNTIME_DIR env var")
	}

	// Service-specific describe postgres
	code, out, errOut = runTestCLI("", "describe", "postgres", "--json")
	if code != exitOK {
		t.Fatalf("describe postgres --json failed: code=%d err=%s", code, errOut)
	}
	var pgDesc serviceDescription
	if err := json.Unmarshal([]byte(out), &pgDesc); err != nil {
		t.Fatalf("decode describe postgres: %v", err)
	}
	if pgDesc.Type != "postgres" || pgDesc.SeedAction != "seed" {
		t.Fatalf("unexpected postgres description: %+v", pgDesc)
	}
	if len(pgDesc.EnvVars) < 7 {
		t.Fatalf("expected at least 7 postgres env vars, got %v", pgDesc.EnvVars)
	}
	if len(pgDesc.InspectActions) < 14 {
		t.Fatalf("expected 14 postgres inspect actions, got %d", len(pgDesc.InspectActions))
	}
	if seedActionForService("postgres") != "seed" {
		t.Fatalf("seedActionForService(postgres) = %q, want seed", seedActionForService("postgres"))
	}
}

func TestSnapshotCLICommands(t *testing.T) {
	type capturedReq struct {
		Path    string
		Project string
		Action  string
		Params  map[string]any
	}
	var last capturedReq
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Action string         `json:"action"`
			Params map[string]any `json:"params"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		last = capturedReq{
			Path:    r.URL.Path,
			Project: r.URL.Query().Get("project"),
			Action:  body.Action,
			Params:  body.Params,
		}
		w.Header().Set("Content-Type", "application/json")
		switch body.Action {
		case "snapshots.list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"active_snapshot": "seeded",
				"snapshots": []map[string]any{
					{
						"name":        "seeded",
						"description": "Seeded baseline",
						"engine":      "postgres",
						"version":     "18.6",
						"created_at":  now,
						"size_bytes":  42 * 1024 * 1024,
						"clone_mode":  "cow",
						"active":      true,
					},
					{
						"name":        "clean",
						"description": "Initial clean database state",
						"engine":      "postgres",
						"version":     "18.6",
						"created_at":  now,
						"size_bytes":  38 * 1024 * 1024,
						"clone_mode":  "cow",
						"system":      true,
					},
				},
			})
		case "snapshots.create":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"snapshot": map[string]any{
					"name":       body.Params["name"],
					"clone_mode": "cow",
					"size_bytes": 45 * 1024 * 1024,
				},
				"duration_ms": 142.5,
			})
		case "snapshots.apply":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"active_snapshot": body.Params["name"],
				"backup_name":     "_last",
				"duration_ms":     188.2,
			})
		case "snapshots.delete":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"deleted": body.Params["name"],
			})
		default:
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "unknown action"})
		}
	}))
	defer srv.Close()

	// 1. list (text + explicit service)
	code, out, errOut := runTestCLI("", "snapshot", "list", "postgres", "--addr", srv.URL, "--ns", "staging")
	if code != exitOK {
		t.Fatalf("snapshot list failed: code=%d err=%s", code, errOut)
	}
	if last.Path != "/api/services/postgres/inspect" || last.Project != "staging" || last.Action != "snapshots.list" {
		t.Fatalf("unexpected request: %+v", last)
	}
	if !strings.Contains(out, "seeded") || !strings.Contains(out, "cow") || !strings.Contains(out, "42.0 MiB") {
		t.Fatalf("unexpected list output:\n%s", out)
	}

	// 2. list defaulting service to postgres with --json
	code, out, errOut = runTestCLI("", "snapshot", "list", "--addr", srv.URL, "--json")
	if code != exitOK {
		t.Fatalf("snapshot list --json failed: code=%d err=%s", code, errOut)
	}
	var listJSON map[string]any
	if err := json.Unmarshal([]byte(out), &listJSON); err != nil || listJSON["active_snapshot"] != "seeded" {
		t.Fatalf("unexpected list JSON: err=%v out=%s", err, out)
	}

	// 3. create with --desc and --overwrite
	code, out, errOut = runTestCLI("", "snapshot", "create", "postgres", "before-mig", "--desc", "Pre migration", "--overwrite", "--addr", srv.URL)
	if code != exitOK {
		t.Fatalf("snapshot create failed: code=%d err=%s", code, errOut)
	}
	if last.Action != "snapshots.create" || last.Params["name"] != "before-mig" || last.Params["description"] != "Pre migration" || last.Params["overwrite"] != true {
		t.Fatalf("unexpected create params: %+v", last)
	}
	if !strings.Contains(out, "created snapshot before-mig for postgres") {
		t.Fatalf("unexpected create output: %s", out)
	}

	// 4. apply (default service postgres when 1 arg given)
	code, out, errOut = runTestCLI("", "snapshot", "apply", "before-mig", "--addr", srv.URL)
	if code != exitOK {
		t.Fatalf("snapshot apply failed: code=%d err=%s", code, errOut)
	}
	if last.Path != "/api/services/postgres/inspect" || last.Action != "snapshots.apply" || last.Params["name"] != "before-mig" {
		t.Fatalf("unexpected apply request: %+v", last)
	}
	if !strings.Contains(out, "applied snapshot before-mig to postgres") || !strings.Contains(out, "backup=_last") {
		t.Fatalf("unexpected apply output: %s", out)
	}

	// 5. delete
	code, out, errOut = runTestCLI("", "snapshot", "delete", "postgres", "before-mig", "--addr", srv.URL, "--json")
	if code != exitOK {
		t.Fatalf("snapshot delete failed: code=%d err=%s", code, errOut)
	}
	if last.Action != "snapshots.delete" || last.Params["name"] != "before-mig" {
		t.Fatalf("unexpected delete request: %+v", last)
	}
	if !strings.Contains(out, `"deleted": "before-mig"`) {
		t.Fatalf("unexpected delete JSON: %s", out)
	}

	// 6. usage errors
	code, _, _ = runTestCLI("", "snapshot", "unknown")
	if code != exitUsage {
		t.Fatalf("expected exitUsage for unknown snapshot subcommand, got %d", code)
	}
	code, _, _ = runTestCLI("", "snapshot", "create")
	if code != exitUsage {
		t.Fatalf("expected exitUsage for missing snapshot name, got %d", code)
	}

	// 7. Leading PID injection helper for snapshot
	gotInjected := injectLeadingPID("snapshot", "28390", []string{"list", "postgres", "--json"})
	if strings.Join(gotInjected, " ") != "list --pid 28390 postgres --json" {
		t.Fatalf("injectLeadingPID snapshot = %v", gotInjected)
	}
}

func TestPGCLICommand(t *testing.T) {
	var lastAction string
	var lastParams map[string]any
	var lastNS string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Action string         `json:"action"`
			Params map[string]any `json:"params"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		lastAction = body.Action
		lastParams = body.Params
		lastNS = r.URL.Query().Get("project")

		w.Header().Set("Content-Type", "application/json")
		sqlStr, _ := body.Params["sql"].(string)
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sqlStr)), "CREATE ") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"columns":     []any{},
				"rows":        []any{},
				"row_count":   0,
				"command_tag": "CREATE TABLE",
				"duration_ms": 1.25,
				"truncated":   false,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"columns": []map[string]any{
				{"name": "id", "type_oid": 20, "type_name": "int8"},
				{"name": "email", "type_oid": 25, "type_name": "text"},
				{"name": "notes", "type_oid": 25, "type_name": "text"},
			},
			"rows": [][]any{
				{1, "alice@midbox.dev", nil},
				{2, "bob@midbox.dev", "line1\nline2"},
			},
			"row_count":   2,
			"command_tag": "SELECT 2",
			"duration_ms": 0.85,
			"truncated":   true,
		})
	}))
	defer srv.Close()

	// 1. Table output with --db, --limit, --ns
	code, out, errOut := runTestCLI("", "pg", "--addr", srv.URL, "--ns", "dev", "--db", "analytics", "--limit", "2", "SELECT", "id,", "email,", "notes", "FROM", "users")
	if code != exitOK {
		t.Fatalf("pg query failed: code=%d err=%s", code, errOut)
	}
	if lastAction != "query" || lastNS != "dev" || lastParams["database"] != "analytics" || lastParams["limit"] != float64(2) {
		t.Fatalf("unexpected pg params: action=%s ns=%s params=%+v", lastAction, lastNS, lastParams)
	}
	if lastParams["sql"] != "SELECT id, email, notes FROM users" {
		t.Fatalf("unexpected sql: %q", lastParams["sql"])
	}
	if !strings.Contains(out, "alice@midbox.dev") || !strings.Contains(out, "NULL") || !strings.Contains(out, `line1\nline2`) || !strings.Contains(out, "(2 rows, truncated, 0.85ms)") {
		t.Fatalf("unexpected pg table output:\n%s", out)
	}

	// 2. JSON output
	code, out, errOut = runTestCLI("", "pg", "--addr", srv.URL, "--json", "SELECT 1")
	if code != exitOK {
		t.Fatalf("pg --json failed: code=%d err=%s", code, errOut)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(out), &decoded); err != nil || decoded["command_tag"] != "SELECT 2" {
		t.Fatalf("unexpected pg JSON: err=%v out=%s", err, out)
	}

	// 3. DDL command tag output via stdin '-'
	code, out, errOut = runTestCLI("CREATE TABLE t(id int);\n", "pg", "--addr", srv.URL, "-")
	if code != exitOK {
		t.Fatalf("pg stdin failed: code=%d err=%s", code, errOut)
	}
	if strings.TrimSpace(out) != "CREATE TABLE (1.25ms)" {
		t.Fatalf("unexpected DDL output: %q", out)
	}

	// 4. wantsJSON for pg must not trigger on SQL tokens after positional SQL starts
	if wantsJSON("pg", []string{"SELECT", "'--json'"}) {
		t.Fatalf("expected wantsJSON false when --json appears in SQL")
	}
	if !wantsJSON("pg", []string{"--db", "app", "--limit", "10", "--json", "SELECT 1"}) {
		t.Fatalf("expected wantsJSON true for leading --json on pg")
	}

	// 5. Usage error when SQL missing
	code, _, _ = runTestCLI("", "pg", "--addr", srv.URL)
	if code != exitUsage {
		t.Fatalf("expected exitUsage when SQL is missing, got %d", code)
	}
}

func TestRuntimeCLIOfflineImportStatusListRemove(t *testing.T) {
	cacheDir := t.TempDir()
	srcRoot := t.TempDir()
	srcBin := filepath.Join(srcRoot, "bin")
	if err := os.MkdirAll(srcBin, 0o755); err != nil {
		t.Fatal(err)
	}

	pgBinName := "postgres"
	initdbName := "initdb"
	if runtime.GOOS == "windows" {
		pgBinName += ".exe"
		initdbName += ".exe"
	}
	fakeScript := "#!/bin/sh\necho 'postgres (PostgreSQL) 17.12'\n"
	if err := os.WriteFile(filepath.Join(srcBin, pgBinName), []byte(fakeScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcBin, initdbName), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Empty list
	code, out, errOut := runTestCLI("", "runtime", "list", "--cache-dir", cacheDir, "--json")
	if code != exitOK {
		t.Fatalf("runtime list failed: code=%d err=%s", code, errOut)
	}
	var listRes struct {
		CacheDir  string `json:"cache_dir"`
		Installed []any  `json:"installed"`
	}
	if err := json.Unmarshal([]byte(out), &listRes); err != nil || listRes.CacheDir != cacheDir || len(listRes.Installed) != 0 {
		t.Fatalf("unexpected empty runtime list: err=%v out=%s", err, out)
	}

	// 2. Import local mock directory as PG 17
	code, out, errOut = runTestCLI("", "runtime", "import", "postgres", "--version", "17", "--from", srcRoot, "--cache-dir", cacheDir, "--json")
	if code != exitOK {
		t.Fatalf("runtime import failed: code=%d err=%s", code, errOut)
	}
	var impRes struct {
		Engine  string `json:"engine"`
		Version string `json:"version"`
		BinDir  string `json:"bin_dir"`
		Source  string `json:"source"`
	}
	if err := json.Unmarshal([]byte(out), &impRes); err != nil || impRes.Engine != "postgres" || impRes.BinDir == "" {
		t.Fatalf("unexpected import JSON: err=%v out=%s", err, out)
	}

	// 3. Status finds cached version 17
	code, out, errOut = runTestCLI("", "runtime", "status", "postgres", "--version", "17", "--cache-dir", cacheDir, "--json")
	if code != exitOK {
		t.Fatalf("runtime status failed: code=%d err=%s", code, errOut)
	}
	var statusRes struct {
		Engine   string `json:"engine"`
		Version  string `json:"version"`
		Resolved *struct {
			Source string `json:"source"`
			BinDir string `json:"bin_dir"`
		} `json:"resolved"`
		Installed []any `json:"installed"`
	}
	if err := json.Unmarshal([]byte(out), &statusRes); err != nil {
		t.Fatalf("decode runtime status: %v", err)
	}
	if statusRes.Resolved == nil || statusRes.Resolved.Source != "cache" || len(statusRes.Installed) != 1 {
		t.Fatalf("unexpected runtime status: %s", out)
	}

	// 4. List text output shows installed runtime
	code, out, errOut = runTestCLI("", "runtime", "list", "postgres", "--cache-dir", cacheDir)
	if code != exitOK {
		t.Fatalf("runtime list text failed: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "postgres") || !strings.Contains(out, "cache") {
		t.Fatalf("unexpected runtime list text:\n%s", out)
	}

	// 5. Remove version 17
	code, out, errOut = runTestCLI("", "runtime", "remove", "postgres", "--version", "17", "--cache-dir", cacheDir, "--json")
	if code != exitOK {
		t.Fatalf("runtime remove failed: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, `"status": "removed"`) {
		t.Fatalf("unexpected runtime remove output: %s", out)
	}

	// 6. Reject leading PID for runtime (local offline command)
	code, _, errOut = runTestCLI("", "28390", "runtime", "list", "--json")
	if code != exitUsage || !strings.Contains(errOut, "does not accept a target instance PID") {
		t.Fatalf("expected leading PID rejection for runtime: code=%d err=%s", code, errOut)
	}

	// 7. Missing required flags return usage error
	code, _, _ = runTestCLI("", "runtime", "import", "postgres", "--cache-dir", cacheDir)
	if code != exitUsage {
		t.Fatalf("expected exitUsage for import without --from, got %d", code)
	}
	code, _, _ = runTestCLI("", "runtime", "remove", "postgres", "--cache-dir", cacheDir)
	if code != exitUsage {
		t.Fatalf("expected exitUsage for remove without --version, got %d", code)
	}
}
