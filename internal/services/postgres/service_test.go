package postgres

import (
	"context"
	"net"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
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
	if len(meta.Options) != 7 {
		t.Fatalf("expected 7 options, got %d", len(meta.Options))
	}
}

func TestManagedPostgresLifecycleAndSnapshotRollback(t *testing.T) {
	binDir := findLocalPGBinDir()
	if binDir == "" {
		t.Skip("local postgres/initdb binaries not found in PATH; skipping live lifecycle test")
	}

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
}
