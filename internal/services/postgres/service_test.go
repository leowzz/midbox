package postgres

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
	pgRuntime "github.com/leo/midbox/internal/runtime"
	"github.com/leo/midbox/internal/snapshot"
)

func findFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("findFreePort: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func findLocalPGBinDir() string {
	pgPath, err := exec.LookPath("postgres")
	if err != nil {
		return ""
	}
	binDir := filepath.Dir(pgPath)
	if _, err := exec.LookPath(filepath.Join(binDir, "initdb")); err != nil {
		return ""
	}
	return binDir
}

func resolveTestPGBinDir(t *testing.T) string {
	t.Helper()
	if binDir := findLocalPGBinDir(); binDir != "" {
		return binDir
	}

	requireNative := os.Getenv("MIDBOX_REQUIRE_NATIVE_PG") == "1"
	rtMgr := pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	timeout := 15 * time.Second
	if requireNative {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resolved, err := rtMgr.Resolve(ctx, pgRuntime.Spec{
		Engine:       "postgres",
		Version:      defaultPGVersion,
		AutoDownload: requireNative,
		CacheDir:     rtMgr.CacheDir(),
	})
	if err != nil {
		if requireNative {
			t.Fatalf("MIDBOX_REQUIRE_NATIVE_PG=1 is set, but resolving postgres %s runtime failed: %v", defaultPGVersion, err)
		}
		t.Skipf("postgres %s runtime not found in PATH or cache (%v); skipping live lifecycle test", defaultPGVersion, err)
	}
	return resolved.BinDir
}

func TestMetaAndRegistration(t *testing.T) {
	reg := core.NewRegistry()
	reg.MustRegister(New)

	meta, ok := reg.Meta("postgres")
	if !ok {
		t.Fatal("postgres not registered")
	}
	if meta.DefaultPort != 5432 || meta.Workbench != "sql" || meta.Category != "database" {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if !meta.AutoIncrementPortOnConflict {
		t.Fatalf("expected AutoIncrementPortOnConflict=true on postgres meta")
	}
	if len(meta.Options) != 12 {
		t.Fatalf("expected 12 options, got %d", len(meta.Options))
	}
	var foundVersion, foundDownloadURL, foundDurability, foundExtensions, foundPreload, foundCustomConf bool
	for _, opt := range meta.Options {
		switch opt.Key {
		case "version":
			foundVersion = true
			if !opt.AffectsDataDir || !opt.AutoSnapshotOnChange {
				t.Fatalf("expected version option to set AffectsDataDir & AutoSnapshotOnChange, got %+v", opt)
			}
		case "download_url":
			foundDownloadURL = true
		case "durability":
			foundDurability = true
		case "extensions":
			foundExtensions = true
		case "shared_preload_libraries":
			foundPreload = true
		case "custom_conf":
			foundCustomConf = true
		}
	}
	if !foundVersion || !foundDownloadURL || !foundDurability || !foundExtensions || !foundPreload || !foundCustomConf {
		t.Fatalf("missing expected options: version=%v download_url=%v durability=%v extensions=%v preload=%v custom_conf=%v",
			foundVersion, foundDownloadURL, foundDurability, foundExtensions, foundPreload, foundCustomConf)
	}
}

func TestStoppedServiceOfflineInspect(t *testing.T) {
	ctx := context.Background()
	svc := New().(*Service)

	// Calling Inspect directly on an unstarted service must not panic.
	rtRaw, err := svc.Inspect(ctx, "runtime.status", nil)
	if err != nil {
		t.Fatalf("unstarted runtime.status failed: %v", err)
	}
	if rtRaw.(map[string]any)["engine"] != "postgres" {
		t.Fatalf("unexpected runtime.status: %+v", rtRaw)
	}
	snapsRaw, err := svc.Inspect(ctx, "snapshots.list", nil)
	if err != nil {
		t.Fatalf("unstarted snapshots.list failed: %v", err)
	}
	if len(snapsRaw.(map[string]any)["snapshots"].([]snapshot.SnapshotMeta)) != 0 {
		t.Fatalf("expected empty snapshots on unstarted service, got %+v", snapsRaw)
	}

	// InspectOffline resolves versioned snapshots from persisted dataDir and supports delete while stopped.
	baseDir := t.TempDir()
	verDir := resolveVersionDataDir(baseDir, "18")
	snapMgr := snapshot.NewManager(verDir)
	if err := snapMgr.EnsureActiveDir(); err != nil {
		t.Fatalf("ensure active dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(snapMgr.ActiveDir(), "PG_VERSION"), []byte("18\n"), 0o600); err != nil {
		t.Fatalf("write PG_VERSION: %v", err)
	}
	if _, err := snapMgr.Create(ctx, "offline-snap", snapshot.CreateOptions{Engine: "postgres", Version: "18"}); err != nil {
		t.Fatalf("create test snapshot: %v", err)
	}

	opts := map[string]any{"version": "18"}
	offlineRT, err := svc.InspectOffline(ctx, baseDir, opts, "runtime.status", nil)
	if err != nil || offlineRT.(map[string]any)["version"] != "18" {
		t.Fatalf("unexpected offline runtime.status: %+v err=%v", offlineRT, err)
	}
	offlineList, err := svc.InspectOffline(ctx, baseDir, opts, "snapshots.list", nil)
	if err != nil {
		t.Fatalf("offline snapshots.list failed: %v", err)
	}
	list := offlineList.(map[string]any)["snapshots"].([]snapshot.SnapshotMeta)
	if len(list) != 1 || list[0].Name != "offline-snap" {
		t.Fatalf("expected offline-snap in offline list, got %+v", list)
	}

	if _, err := svc.InspectOffline(ctx, baseDir, opts, "snapshots.delete", map[string]any{"name": "offline-snap"}); err != nil {
		t.Fatalf("offline snapshots.delete failed: %v", err)
	}
	afterDel, err := svc.InspectOffline(ctx, baseDir, opts, "snapshots.list", nil)
	if err != nil || len(afterDel.(map[string]any)["snapshots"].([]snapshot.SnapshotMeta)) != 0 {
		t.Fatalf("expected 0 snapshots after offline delete, got %+v err=%v", afterDel, err)
	}

	if _, err := svc.InspectOffline(ctx, baseDir, opts, "overview", nil); err == nil {
		t.Fatalf("expected live-only action 'overview' to fail in InspectOffline")
	}
}

func TestManagedPostgresLifecycleAndSnapshotRollback(t *testing.T) {
	binDir := resolveTestPGBinDir(t)

	port := findFreePort(t)
	dataDir := t.TempDir()
	tlsMgr, err := core.NewTLSManager(t.TempDir(), "", "")
	if err != nil {
		t.Fatalf("NewTLSManager: %v", err)
	}

	svc := New().(*Service)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	err = svc.Start(ctx, core.StartOptions{
		Project:   "testproj",
		Host:      "127.0.0.1",
		Port:      port,
		DataDir:   dataDir,
		TLSConfig: tlsMgr.ServerTLSConfig(),
		Options: map[string]any{
			"version":         "18",
			"database":        "midbox",
			"username":        "postgres",
			"binary_dir":      binDir,
			"auto_download":   false,
			"shared_buffers":  "16MB",
			"max_connections": 25,
		},
	})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		if stopErr := svc.Stop(stopCtx); stopErr != nil {
			t.Errorf("Stop failed: %v", stopErr)
		}
	}()

	// 1. Verify overview + initial automatic "clean" snapshot
	overviewRaw, err := svc.Inspect(ctx, "overview", nil)
	if err != nil {
		t.Fatalf("Inspect overview failed: %v", err)
	}
	overview := overviewRaw.(map[string]any)
	if overview["database"] != "midbox" || overview["snapshot_count"].(int) < 1 {
		t.Fatalf("unexpected overview: %+v", overview)
	}
	if overview["tls_enabled"] != true {
		t.Fatalf("expected tls_enabled=true, got %v", overview["tls_enabled"])
	}

	// Verify both TLS and plaintext connections work on the same port
	if err := Ping(ctx, WireConfig{Host: "127.0.0.1", Port: port, User: "postgres", Database: "midbox", TLSMode: "require"}); err != nil {
		t.Fatalf("TLS ping failed: %v", err)
	}
	if err := Ping(ctx, WireConfig{Host: "127.0.0.1", Port: port, User: "postgres", Database: "midbox", TLSMode: "disable"}); err != nil {
		t.Fatalf("plaintext ping failed: %v", err)
	}

	// 2. Seed sample tables and verify tables, schema, rows, filter, and query
	seedRes, err := svc.Inspect(ctx, "seed", nil)
	if err != nil {
		t.Fatalf("Inspect seed failed: %v", err)
	}
	if seedRes.(map[string]any)["seeded"] != true {
		t.Fatalf("unexpected seed response: %+v", seedRes)
	}

	tablesRes, err := svc.Inspect(ctx, "tables", map[string]any{"database": "midbox"})
	if err != nil {
		t.Fatalf("Inspect tables failed: %v", err)
	}
	tables := tablesRes.(map[string]any)["tables"].([]tableInfo)
	if len(tables) < 2 {
		t.Fatalf("expected at least 2 seeded tables, got %+v", tables)
	}

	schemaRes, err := svc.Inspect(ctx, "table.schema", map[string]any{"database": "midbox", "schema": "public", "table": "orders"})
	if err != nil {
		t.Fatalf("Inspect table.schema failed: %v", err)
	}
	schemaMap := schemaRes.(map[string]any)
	if len(schemaMap["columns"].([]tableColumnInfo)) < 6 || len(schemaMap["foreign_keys"].([]tableForeignKeyInfo)) < 1 {
		t.Fatalf("unexpected orders schema: %+v", schemaMap)
	}

	rowsRes, err := svc.Inspect(ctx, "table.rows", map[string]any{
		"database":  "midbox",
		"schema":    "public",
		"table":     "users",
		"order_by":  "email",
		"order_dir": "desc",
		"filter":    "alice",
	})
	if err != nil {
		t.Fatalf("Inspect table.rows failed: %v", err)
	}
	rowsMap := rowsRes.(map[string]any)
	if rowsMap["total"].(int64) != 1 {
		t.Fatalf("expected 1 filtered row for alice, got %+v", rowsMap)
	}

	predRowsRes, err := svc.Inspect(ctx, "table.rows", map[string]any{
		"database": "midbox",
		"schema":   "public",
		"table":    "orders",
		"filter":   "status = 'paid' AND amount > 100",
	})
	if err != nil {
		t.Fatalf("Inspect table.rows predicate failed: %v", err)
	}
	if predRowsRes.(map[string]any)["total"].(int64) != 2 {
		t.Fatalf("expected 2 paid orders > 100, got %+v", predRowsRes)
	}

	// 3. Create snapshot "seeded"
	snapCreateRaw, err := svc.Inspect(ctx, "snapshots.create", map[string]any{
		"name":        "seeded",
		"description": "After seeding users & orders",
	})
	if err != nil {
		t.Fatalf("snapshots.create failed: %v", err)
	}
	if snapCreateRaw.(map[string]any)["snapshot"] == nil {
		t.Fatalf("expected snapshot metadata, got %+v", snapCreateRaw)
	}

	// 4. Mutate database destructively (drop orders, insert extra user)
	_, err = svc.Inspect(ctx, "query", map[string]any{
		"database": "midbox",
		"sql":      "DROP TABLE public.orders; INSERT INTO public.users (email, full_name) VALUES ('temp@midbox.dev', 'Temp User');",
	})
	if err != nil {
		t.Fatalf("destructive query failed: %v", err)
	}

	// 5. Rollback to "seeded" snapshot and verify orders table is back & temp user is gone!
	applyRaw, err := svc.Inspect(ctx, "snapshots.apply", map[string]any{"name": "seeded"})
	if err != nil {
		t.Fatalf("snapshots.apply(seeded) failed: %v", err)
	}
	applyMap := applyRaw.(map[string]any)
	if applyMap["active_snapshot"] != "seeded" || applyMap["backup_name"] == "" {
		t.Fatalf("unexpected snapshots.apply result: %+v", applyMap)
	}

	qResRaw, err := svc.Inspect(ctx, "query", map[string]any{
		"database": "midbox",
		"sql":      "SELECT (SELECT count(*) FROM public.users) AS u_cnt, (SELECT count(*) FROM public.orders) AS o_cnt",
	})
	if err != nil {
		t.Fatalf("post-rollback query failed: %v", err)
	}
	qMap := qResRaw.(map[string]any)
	qRows := qMap["rows"].([][]any)
	if len(qRows) != 1 || qRows[0][0] != int64(5) || qRows[0][1] != int64(6) {
		t.Fatalf("expected 5 users and 6 orders after rollback, got %#v", qRows)
	}

	// 6. Rollback to initial "clean" snapshot and verify seeded tables no longer exist
	if _, err := svc.Inspect(ctx, "snapshots.apply", map[string]any{"name": "clean"}); err != nil {
		t.Fatalf("snapshots.apply(clean) failed: %v", err)
	}
	cleanTablesRaw, err := svc.Inspect(ctx, "tables", map[string]any{"database": "midbox"})
	if err != nil {
		t.Fatalf("tables after clean rollback failed: %v", err)
	}
	if len(cleanTablesRaw.(map[string]any)["tables"].([]tableInfo)) != 0 {
		t.Fatalf("expected 0 tables after clean rollback, got %+v", cleanTablesRaw)
	}

	// 7. Create & drop a custom database
	if _, err := svc.Inspect(ctx, "database.create", map[string]any{"name": "analytics"}); err != nil {
		t.Fatalf("database.create failed: %v", err)
	}
	dbsRaw, err := svc.Inspect(ctx, "databases", nil)
	if err != nil {
		t.Fatalf("databases failed: %v", err)
	}
	foundAnalytics := false
	for _, d := range dbsRaw.(map[string]any)["databases"].([]databaseInfo) {
		if d.Name == "analytics" {
			foundAnalytics = true
		}
	}
	if !foundAnalytics {
		t.Fatalf("expected analytics database in list: %+v", dbsRaw)
	}
	if _, err := svc.Inspect(ctx, "database.drop", map[string]any{"name": "analytics"}); err != nil {
		t.Fatalf("database.drop failed: %v", err)
	}

	// 8. Verify runtime.status & Metrics
	rtRaw, err := svc.Inspect(ctx, "runtime.status", nil)
	if err != nil {
		t.Fatalf("runtime.status failed: %v", err)
	}
	if rtRaw.(map[string]any)["engine"] != "postgres" {
		t.Fatalf("unexpected runtime.status: %+v", rtRaw)
	}

	m := svc.Metrics()
	if m.StorageBytes <= 0 || m.TotalOps <= 0 || m.Extra["database"] != "midbox" {
		t.Fatalf("unexpected metrics: %+v", m)
	}

	// 9. Verify stopped-state Inspect for runtime.status and snapshots.list
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopCancel()
	if err := svc.Stop(stopCtx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if stoppedRT, err := svc.Inspect(ctx, "runtime.status", nil); err != nil || stoppedRT.(map[string]any)["engine"] != "postgres" {
		t.Fatalf("stopped runtime.status failed: %+v err=%v", stoppedRT, err)
	}
	if stoppedSnaps, err := svc.Inspect(ctx, "snapshots.list", nil); err != nil || len(stoppedSnaps.(map[string]any)["snapshots"].([]snapshot.SnapshotMeta)) < 1 {
		t.Fatalf("stopped snapshots.list failed: %+v err=%v", stoppedSnaps, err)
	}
}
