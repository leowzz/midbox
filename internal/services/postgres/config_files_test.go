package postgres

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/snapshot"
)

func TestRenderPostgresConfAndPGHBA(t *testing.T) {
	conf := renderPostgresConf(pgConfParams{
		Host:           "0.0.0.0",
		Port:           5439,
		SharedBuffers:  "64MB",
		MaxConnections: 80,
		SSLEnabled:     true,
	})

	expectedSnippets := []string{
		"listen_addresses = '*'",
		"port = 5439",
		"unix_socket_directories = ''",
		"shared_buffers = '64MB'",
		"max_connections = 80",
		"fsync = on",
		"synchronous_commit = on",
		"full_page_writes = on",
		"logging_collector = off",
		"ssl = on",
		"ssl_cert_file = 'server.crt'",
		"ssl_key_file = 'server.key'",
	}
	for _, want := range expectedSnippets {
		if !strings.Contains(conf, want) {
			t.Errorf("postgresql.conf (safe default) missing %q:\n%s", want, conf)
		}
	}

	fastConf := renderPostgresConf(pgConfParams{
		Host:       "127.0.0.1",
		Port:       5432,
		Durability: "fast",
	})
	for _, want := range []string{"fsync = off", "synchronous_commit = off", "full_page_writes = off"} {
		if !strings.Contains(fastConf, want) {
			t.Errorf("postgresql.conf (fast) missing %q:\n%s", want, fastConf)
		}
	}

	hba := renderPGHBA()
	for _, want := range []string{"local", "127.0.0.1/32", "::1/128", "0.0.0.0/0", "::/0", "trust"} {
		if !strings.Contains(hba, want) {
			t.Errorf("pg_hba.conf missing %q:\n%s", want, hba)
		}
	}
}

func TestWriteConfigFilesExportsTLS(t *testing.T) {
	dir := t.TempDir()
	tlsMgr, err := core.NewTLSManager(t.TempDir(), "", "")
	if err != nil {
		t.Fatalf("NewTLSManager: %v", err)
	}

	sslEnabled, err := writeConfigFiles(dir, pgConfParams{
		Host:           "127.0.0.1",
		Port:           5432,
		SharedBuffers:  "32MB",
		MaxConnections: 50,
	}, tlsMgr.ServerTLSConfig())
	if err != nil {
		t.Fatalf("writeConfigFiles: %v", err)
	}
	if !sslEnabled {
		t.Fatal("expected sslEnabled = true")
	}

	certBytes, err := os.ReadFile(filepath.Join(dir, "server.crt"))
	if err != nil || !strings.Contains(string(certBytes), "BEGIN CERTIFICATE") {
		t.Fatalf("expected PEM server.crt, err=%v", err)
	}
	keyPath := filepath.Join(dir, "server.key")
	keyInfo, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat server.key: %v", err)
	}
	if runtime.GOOS != "windows" && keyInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected server.key perm 0600, got %o", keyInfo.Mode().Perm())
	}

	confBytes, err := os.ReadFile(filepath.Join(dir, "postgresql.conf"))
	if err != nil || !strings.Contains(string(confBytes), "ssl = on") {
		t.Fatalf("expected ssl = on in postgresql.conf, err=%v", err)
	}
}

func TestSQLQuotingAndValidation(t *testing.T) {
	if got := quoteIdent(`my"table`); got != `"my""table"` {
		t.Fatalf("quoteIdent unexpected: %s", got)
	}
	if got := quoteLiteral(`O'Reilly`); got != `'O''Reilly'` {
		t.Fatalf("quoteLiteral unexpected: %s", got)
	}
	if got := escapeLikePattern(`100%_done\ok`); got != `100\%\_done\\ok` {
		t.Fatalf("escapeLikePattern unexpected: %s", got)
	}

	validNames := []string{"midbox", "app_db_1", "staging-v2", "_internal"}
	for _, name := range validNames {
		if err := validatePGIdentName(name); err != nil {
			t.Errorf("expected %q to be valid, got %v", name, err)
		}
	}
	invalidNames := []string{"", "1starts_with_digit", "has space", "drop;table", "../escape", "a\"b"}
	for _, name := range invalidNames {
		if err := validatePGIdentName(name); err == nil {
			t.Errorf("expected %q to be invalid", name)
		}
	}

	if normalizeOrderDir("desc") != "DESC" || normalizeOrderDir("DESC") != "DESC" {
		t.Fatal("expected DESC")
	}
	if normalizeOrderDir("asc; DROP TABLE users") != "ASC" {
		t.Fatal("expected ASC fallback for injection attempt")
	}

	// Plain keyword filter -> safe multi-column ILIKE
	whereKeyword, err := buildFilterWhereClause("alice", []string{"email", "full_name"})
	if err != nil || !strings.Contains(whereKeyword, `CAST("email" AS text) ILIKE '%alice%'`) {
		t.Fatalf("unexpected keyword filter: %q err=%v", whereKeyword, err)
	}
	// SQL predicate filter -> direct WHERE (...)
	wherePred, err := buildFilterWhereClause("status = 'paid' AND amount > 100", []string{"status", "amount"})
	if err != nil || wherePred != " WHERE (status = 'paid' AND amount > 100)" {
		t.Fatalf("unexpected predicate filter: %q err=%v", wherePred, err)
	}
	// Semicolon inside string literal is allowed; unquoted semicolon/comment is rejected
	if _, err := buildFilterWhereClause("note = 'a;b'", []string{"note"}); err != nil {
		t.Fatalf("expected quoted semicolon to be allowed, got %v", err)
	}
	if _, err := buildFilterWhereClause("status = 'paid'; DROP TABLE users", []string{"status"}); err == nil {
		t.Fatal("expected unquoted semicolon to be rejected")
	}
	if _, err := buildFilterWhereClause("status = 'paid' -- comment", []string{"status"}); err == nil {
		t.Fatal("expected SQL line comment to be rejected")
	}
}

func TestCleanPGEnvDeduplicatesLibPath(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("library path env deduplication applies to darwin/linux")
	}
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	libDir := filepath.Join(root, "lib")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(libDir, 0o755); err != nil {
		t.Fatal(err)
	}

	envKey := "LD_LIBRARY_PATH"
	if runtime.GOOS == "darwin" {
		envKey = "DYLD_LIBRARY_PATH"
	}
	t.Setenv(envKey, "/existing/lib")

	env := cleanPGEnv(binDir)
	count := 0
	var gotVal string
	prefix := envKey + "="
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			count++
			gotVal = strings.TrimPrefix(kv, prefix)
		}
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 %s entry, got %d", envKey, count)
	}
	if gotVal != libDir+":/existing/lib" {
		t.Fatalf("unexpected %s value: %q", envKey, gotVal)
	}
}

func TestWaitForUnquiesced(t *testing.T) {
	svc := &Service{}
	svc.beginQuiesce()

	// Context cancellation should unblock immediately.
	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := svc.waitForUnquiesced(shortCtx); err == nil {
		t.Fatal("expected timeout waiting while quiesced")
	}

	// Normal waiter should unblock once endQuiesce() is called.
	done := make(chan error, 1)
	go func() {
		done <- svc.waitForUnquiesced(context.Background())
	}()
	time.Sleep(20 * time.Millisecond)
	svc.endQuiesce()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("waitForUnquiesced returned error: %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("waitForUnquiesced did not unblock after endQuiesce")
	}
}

func TestCleanStalePostmasterPIDReusedPID(t *testing.T) {
	activeDir := t.TempDir()
	pidPath := filepath.Join(activeDir, "postmaster.pid")
	// Write current test process PID (alive, but definitely not postgres for activeDir).
	content := strconv.Itoa(os.Getpid()) + "\n" + activeDir + "\n"
	if err := os.WriteFile(pidPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := cleanStalePostmasterPID(activeDir, nil); err != nil {
		t.Fatalf("expected reused non-postgres PID to be cleaned, got: %v", err)
	}
	if _, err := os.Stat(pidPath); !os.IsNotExist(err) {
		t.Fatalf("expected postmaster.pid to be removed, stat err=%v", err)
	}
}

func TestResolveVersionDataDir(t *testing.T) {
	base := t.TempDir()

	// Fresh base dir -> always uses explicit v<major> subdirectory.
	want18 := filepath.Join(base, "v18")
	if got := resolveVersionDataDir(base, "18"); got != want18 {
		t.Fatalf("expected %q for fresh v18 dir, got %q", want18, got)
	}
	want16 := filepath.Join(base, "v16")
	if got := resolveVersionDataDir(base, "16.16.0"); got != want16 {
		t.Fatalf("expected %q for v16 dir, got %q", want16, got)
	}

	// Simulate legacy root layout (base/active + base/snapshots initialized with PG 18).
	legacyActive := filepath.Join(base, "active")
	legacySnaps := filepath.Join(base, "snapshots")
	if err := os.MkdirAll(legacyActive, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(legacySnaps, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyActive, "PG_VERSION"), []byte("18\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacySnaps, "meta.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Resolving should migrate legacy root dirs cleanly into base/v18/.
	if got := resolveVersionDataDir(base, "18.7.0"); got != want18 {
		t.Fatalf("expected %q after legacy migration, got %q", want18, got)
	}
	if _, err := os.Stat(filepath.Join(want18, "active", "PG_VERSION")); err != nil {
		t.Fatalf("expected migrated PG_VERSION in v18/active: %v", err)
	}
	if _, err := os.Stat(filepath.Join(want18, "snapshots", "meta.json")); err != nil {
		t.Fatalf("expected migrated meta.json in v18/snapshots: %v", err)
	}
	if _, err := os.Stat(legacyActive); !os.IsNotExist(err) {
		t.Fatalf("expected legacy base/active to be moved, stat err=%v", err)
	}
}

func TestPrepareConfigUpdateAutoSnapshotOnVersionSwitch(t *testing.T) {
	base := t.TempDir()
	v18Dir := filepath.Join(base, "v18")
	activeDir := filepath.Join(v18Dir, "active")
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(activeDir, "PG_VERSION"), []byte("18\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(activeDir, "marker.txt"), []byte("pg18-data"), 0o600); err != nil {
		t.Fatal(err)
	}

	svc := New().(*Service)

	// Same major version -> should not create any snapshot.
	if err := svc.PrepareConfigUpdate(context.Background(), base, map[string]any{"version": "18"}, map[string]any{"version": "18"}); err != nil {
		t.Fatalf("same version PrepareConfigUpdate failed: %v", err)
	}
	snapMgr := snapshot.NewManager(v18Dir)
	list, _, err := snapMgr.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 0 {
		t.Fatalf("expected 0 snapshots when version unchanged, got %d", len(list))
	}

	// Switching 18 -> 17 -> should automatically create a pre-v17-* safety snapshot.
	if err := svc.PrepareConfigUpdate(context.Background(), base, map[string]any{"version": "18"}, map[string]any{"version": "17"}); err != nil {
		t.Fatalf("version switch PrepareConfigUpdate failed: %v", err)
	}
	list, _, err = snapMgr.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("expected 1 auto snapshot after version switch, got %d", len(list))
	}
	if !strings.HasPrefix(list[0].Name, "pre-v17-") {
		t.Fatalf("expected snapshot name prefix pre-v17-, got %q", list[0].Name)
	}
	if !strings.Contains(list[0].Description, "PG 18 -> PG 17") {
		t.Fatalf("unexpected snapshot description: %q", list[0].Description)
	}
}
