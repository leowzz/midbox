package postgres

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pgRuntime "github.com/leo/midbox/internal/runtime"
)

func TestRenderPostgresConfExtensionsAndCustomConf(t *testing.T) {
	conf := renderPostgresConf(pgConfParams{
		Host:                   "127.0.0.1",
		Port:                   5432,
		SharedBuffers:          "64MB",
		MaxConnections:         100,
		Durability:             pgDurabilityFast,
		SharedPreloadLibraries: []string{"pg_stat_statements", "auto_explain"},
		DynamicLibraryPath:     "/opt/midbox/overlay/lib:$libdir",
		ExtensionControlPath:   "/opt/midbox/overlay/share:$system",
		CustomConf: []pgConfKV{
			{Key: "work_mem", Value: "16MB"},
			{Key: "random_page_cost", Value: "1.1"},
			{Key: "track_io_timing", Value: "on"},
		},
	})

	for _, want := range []string{
		"shared_preload_libraries = 'pg_stat_statements,auto_explain'",
		"dynamic_library_path = '/opt/midbox/overlay/lib:$libdir'",
		"extension_control_path = '/opt/midbox/overlay/share:$system'",
		"work_mem = '16MB'",
		"random_page_cost = 1.1",
		"track_io_timing = on",
	} {
		if !strings.Contains(conf, want) {
			t.Fatalf("expected postgresql.conf to contain %q\n--- conf ---\n%s", want, conf)
		}
	}
}

func TestOverlayConfPathsRespectsPG18Gate(t *testing.T) {
	ovShare := t.TempDir()
	ovLib := t.TempDir()
	// Populate one dummy file in each dir so HasOverlayFiles returns true.
	if err := writeFileAtomic(ovShare+"/vector.control", []byte("default_version = '1.0'\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(ovLib+"/vector.so", []byte("so"), 0o755); err != nil {
		t.Fatal(err)
	}

	svc := &Service{}
	resolved := &pgRuntime.Resolved{
		OverlayShareDir: ovShare,
		OverlayLibDir:   ovLib,
	}

	dyn17, ctrl17 := svc.overlayConfPaths(resolved, "17")
	if dyn17 == "" {
		t.Fatalf("expected dynamic_library_path for PG 17")
	}
	if ctrl17 != "" {
		t.Fatalf("expected NO extension_control_path for PG 17, got %q", ctrl17)
	}

	dyn18, ctrl18 := svc.overlayConfPaths(resolved, "18")
	if dyn18 == "" || ctrl18 == "" {
		t.Fatalf("expected both dynamic_library_path and extension_control_path for PG 18, got (%q, %q)", dyn18, ctrl18)
	}
}

func TestParseCustomConfValidation(t *testing.T) {
	kvs, err := parseCustomConf("# comment\nwork_mem = 32MB; maintenance_work_mem = 64MB\n")
	if err != nil {
		t.Fatalf("parseCustomConf failed: %v", err)
	}
	if len(kvs) != 2 || kvs[0].Key != "work_mem" || kvs[1].Key != "maintenance_work_mem" {
		t.Fatalf("unexpected custom conf kvs: %+v", kvs)
	}

	for _, bad := range []string{
		"port = 9999",
		"listen_addresses = '*'",
		"data_directory = '/tmp'",
		"ssl_key_file = '/tmp/k'",
		"missing_equals",
	} {
		if _, err := parseCustomConf(bad); err == nil {
			t.Fatalf("expected parseCustomConf(%q) to fail", bad)
		}
	}
}

func TestParseExtensionAndLibraryLists(t *testing.T) {
	exts, err := parseExtensionList("pgvector, pg_trgm, vector")
	if err != nil {
		t.Fatalf("parseExtensionList failed: %v", err)
	}
	if len(exts) != 2 || exts[0] != "vector" || exts[1] != "pg_trgm" {
		t.Fatalf("got exts=%v, want [vector pg_trgm]", exts)
	}
	if _, err := parseExtensionList("bad;drop"); err == nil {
		t.Fatalf("expected SQL injection extension name to be rejected")
	}

	libs, err := parseLibraryList("pg_stat_statements, auto_explain")
	if err != nil {
		t.Fatalf("parseLibraryList failed: %v", err)
	}
	if len(libs) != 2 {
		t.Fatalf("got libs=%v, want 2 entries", libs)
	}
	if _, err := parseLibraryList("bad'lib"); err == nil {
		t.Fatalf("expected invalid library entry to be rejected")
	}
}

func TestInspectOfflineExtensionsLifecycle(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	srcDir := t.TempDir()

	if err := os.WriteFile(
		filepath.Join(srcDir, "vector.control"),
		[]byte("default_version = '0.8.0'\ncomment = 'vector data type'\n"),
		0o644,
	); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		filepath.Join(srcDir, "vector--0.8.0.sql"),
		[]byte("-- mock sql\n"),
		0o644,
	); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(
		filepath.Join(srcDir, "vector.so"),
		[]byte("mock-shared-lib"),
		0o755,
	); err != nil {
		t.Fatal(err)
	}

	svc := &Service{runtimeMgr: pgRuntime.NewManager(cacheDir)}
	dataDir := t.TempDir()
	opts := map[string]any{
		"version":    "17",
		"extensions": "vector",
	}

	// 1. Import into overlay offline
	impRaw, err := svc.InspectOffline(ctx, dataDir, opts, "extensions.import", map[string]any{
		"from": srcDir,
	})
	if err != nil {
		t.Fatalf("InspectOffline(extensions.import) failed: %v", err)
	}
	impRes, ok := impRaw.(map[string]any)
	if !ok {
		t.Fatalf("unexpected import result type: %T", impRaw)
	}
	if impRes["restart_recommended"] != false {
		t.Fatalf("expected restart_recommended=false when offline, got %v", impRes["restart_recommended"])
	}

	// 2. List extensions offline and verify overlay entry is present
	listRaw, err := svc.InspectOffline(ctx, dataDir, opts, "extensions", nil)
	if err != nil {
		t.Fatalf("InspectOffline(extensions) failed: %v", err)
	}
	listRes := listRaw.(map[string]any)
	exts, _ := listRes["extensions"].([]pgRuntime.ExtensionInfo)
	found := false
	for _, e := range exts {
		if e.Name == "vector" && e.Source == "overlay" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected imported overlay extension 'vector' in offline list, got %+v", listRes["extensions"])
	}

	// 3. Remove overlay extension offline
	remRaw, err := svc.InspectOffline(ctx, dataDir, opts, "extensions.remove", map[string]any{
		"name": "vector",
	})
	if err != nil {
		t.Fatalf("InspectOffline(extensions.remove) failed: %v", err)
	}
	if remRes := remRaw.(map[string]any); remRes["removed"] != "vector" {
		t.Fatalf("expected removed=vector, got %+v", remRes)
	}

	// 4. Verify invalid extension name is rejected on enable/disable
	if _, err := svc.inspectExtensionEnable(ctx, "midbox", "bad;name", false); err == nil {
		t.Fatalf("expected invalid extension name on enable to fail")
	}
	if _, err := svc.inspectExtensionDisable(ctx, "midbox", "bad;name", false); err == nil {
		t.Fatalf("expected invalid extension name on disable to fail")
	}
}
