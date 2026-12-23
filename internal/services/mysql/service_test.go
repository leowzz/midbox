package mysql

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
	rt "github.com/leo/midbox/internal/runtime"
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

func resolveTestMySQLBinDir(t *testing.T, version string) string {
	t.Helper()
	requireNative := os.Getenv("MIDBOX_REQUIRE_NATIVE_MYSQL") == "1"
	rtMgr := rt.NewManager(rt.DefaultCacheDir())
	timeout := 15 * time.Second
	if requireNative {
		timeout = 8 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	resolved, err := rtMgr.Resolve(ctx, rt.Spec{
		Engine:       rt.EngineMySQL,
		Version:      version,
		AutoDownload: requireNative,
		CacheDir:     rtMgr.CacheDir(),
	})
	if err != nil {
		if requireNative {
			t.Fatalf("MIDBOX_REQUIRE_NATIVE_MYSQL=1 is set, but resolving mysql %s runtime failed: %v", version, err)
		}
		t.Skipf("mysql %s runtime not found in PATH or cache (%v); skipping live lifecycle test", version, err)
	}
	return resolved.BinDir
}

func TestMetaAndRegistration(t *testing.T) {
	reg := core.NewRegistry()
	reg.MustRegister(New)

	meta, ok := reg.Meta("mysql")
	if !ok {
		t.Fatal("mysql not registered")
	}
	if meta.DefaultPort != 3306 || meta.Workbench != "sql" || meta.Category != "database" || !meta.ManagedRuntime {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if !meta.AutoIncrementPortOnConflict {
		t.Fatalf("expected AutoIncrementPortOnConflict=true on mysql meta")
	}
	var foundVersion, foundBufPool, foundDurability, foundCustomConf bool
	for _, opt := range meta.Options {
		switch opt.Key {
		case "version":
			foundVersion = true
			if !opt.AffectsDataDir || !opt.AutoSnapshotOnChange {
				t.Fatalf("expected version option to set AffectsDataDir & AutoSnapshotOnChange, got %+v", opt)
			}
		case "buffer_pool_size":
			foundBufPool = true
		case "durability":
			foundDurability = true
		case "custom_conf":
			foundCustomConf = true
		}
	}
	if !foundVersion || !foundBufPool || !foundDurability || !foundCustomConf {
		t.Fatalf("missing expected options: version=%v buffer_pool=%v durability=%v custom_conf=%v",
			foundVersion, foundBufPool, foundDurability, foundCustomConf)
	}
}

func TestStoppedServiceOfflineInspectAndAutoSnapshot(t *testing.T) {
	ctx := context.Background()
	svc := New().(*Service)

	rtRaw, err := svc.Inspect(ctx, "runtime.status", nil)
	if err != nil {
		t.Fatalf("unstarted runtime.status failed: %v", err)
	}
	rtMap := rtRaw.(map[string]any)
	if rtMap["engine"] != "mysql" {
		t.Fatalf("unexpected runtime.status engine: %+v", rtMap)
	}

	// Simulate initialized v8.4 datadir and verify PrepareConfigUpdate auto-snapshots before 8.4 -> 5.7 switch.
	dataDir := t.TempDir()
	v84Active := filepath.Join(resolveVersionDataDir(dataDir, "8.4"), "active")
	if err := os.MkdirAll(filepath.Join(v84Active, "mysql"), 0o700); err != nil {
		t.Fatalf("mkdir fake mysql dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(v84Active, "ibdata1"), []byte("fake-innodb"), 0o600); err != nil {
		t.Fatalf("write fake ibdata1: %v", err)
	}

	if err := svc.PrepareConfigUpdate(ctx, dataDir, map[string]any{"version": "8.4"}, map[string]any{"version": "5.7"}); err != nil {
		t.Fatalf("PrepareConfigUpdate failed: %v", err)
	}

	snapMgr := snapshot.NewManager(resolveVersionDataDir(dataDir, "8.4"))
	snaps, _, err := snapMgr.List()
	if err != nil || len(snaps) != 1 {
		t.Fatalf("expected 1 auto snapshot in v8.4, got %+v err=%v", snaps, err)
	}

	listRes, err := svc.InspectOffline(ctx, dataDir, map[string]any{"version": "8.4"}, "snapshots.list", nil)
	if err != nil {
		t.Fatalf("InspectOffline snapshots.list failed: %v", err)
	}
	if got := listRes.(map[string]any)["snapshots"].([]snapshot.SnapshotMeta); len(got) != 1 {
		t.Fatalf("unexpected offline snapshots: %+v", got)
	}
}

func TestManagedMySQLLifecycle(t *testing.T) {
	binDir := resolveTestMySQLBinDir(t, defaultMySQLVersion)

	svc := New().(*Service)
	port := findFreePort(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	err := svc.Start(ctx, core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: t.TempDir(),
		Options: map[string]any{
			"version":          defaultMySQLVersion,
			"database":         "midbox",
			"username":         "root",
			"binary_dir":       binDir,
			"auto_download":    false,
			"buffer_pool_size": "32M",
			"durability":       "fast",
		},
	})
	if err != nil {
		t.Fatalf("Start managed mysql: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})

	res, err := Query(ctx, WireConfig{
		Host:     "127.0.0.1",
		Port:     port,
		User:     "root",
		Database: "midbox",
		TLSMode:  "disable",
	}, "SELECT 1 AS ok")
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != int64(1) {
		t.Fatalf("SELECT 1 failed: res=%+v err=%v", res, err)
	}

	if _, err := svc.Inspect(ctx, "seed", nil); err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	digest, err := svc.CaptureStateDigest(ctx)
	if err != nil {
		t.Fatalf("CaptureStateDigest failed: %v", err)
	}
	tablesMap := digest["tables"].(map[string]any)
	if _, ok := tablesMap["midbox.users"]; !ok {
		t.Fatalf("expected midbox.users in state digest, got %+v", tablesMap)
	}

	hits, err := svc.ScanCanaries(ctx, []string{"alice@midbox.dev"}, 10)
	if err != nil || len(hits) == 0 {
		t.Fatalf("expected canary hit for alice@midbox.dev, got hits=%+v err=%v", hits, err)
	}
}
