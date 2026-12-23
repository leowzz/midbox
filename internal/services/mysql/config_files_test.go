package mysql

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestRenderMySQLConfAndInitSQL(t *testing.T) {
	dir := t.TempDir()
	custom, err := parseCustomMySQLConf("max_allowed_packet = 64M; wait_timeout = 300\n# comment\n")
	if err != nil {
		t.Fatalf("parseCustomMySQLConf: %v", err)
	}
	if len(custom) != 2 {
		t.Fatalf("expected 2 custom entries, got %+v", custom)
	}

	conf := renderMySQLConf(mysqlConfParams{
		BaseDir:        "/opt/mysql",
		DataDir:        dir,
		SocketPath:     shortSocketPath(dir),
		PIDPath:        filepath.Join(dir, "mysqld.pid"),
		Host:           "127.0.0.1",
		Port:           3307,
		BufferPoolSize: "32M",
		MaxConnections: 40,
		Durability:     mysqlDurabilityFast,
		SQLMode:        "STRICT_TRANS_TABLES",
		SSLEnabled:     true,
		CustomConf:     custom,
	})

	for _, needle := range []string{
		"[mysqld]",
		"port = 3307",
		"innodb_buffer_pool_size = 32M",
		"max_connections = 40",
		"innodb_flush_log_at_trx_commit = 0",
		"innodb_doublewrite = 0",
		"loose_mysql_native_password = ON",
		"loose_mysqlx = OFF",
		"performance_schema = OFF",
		"sql_mode = STRICT_TRANS_TABLES",
		"ssl-cert = ",
		"ssl-key = ",
		"max_allowed_packet = 64M",
		"wait_timeout = 300",
	} {
		if !strings.Contains(conf, needle) {
			t.Fatalf("expected my.cnf to contain %q:\n%s", needle, conf)
		}
	}

	initSQL := renderInitSQL("devuser", "app_db")
	for _, needle := range []string{
		"CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY '';",
		"CREATE USER IF NOT EXISTS 'devuser'@'%' IDENTIFIED BY '';",
		"CREATE DATABASE IF NOT EXISTS `app_db`",
	} {
		if !strings.Contains(initSQL, needle) {
			t.Fatalf("expected midbox-init.sql to contain %q:\n%s", needle, initSQL)
		}
	}
}

func TestShortSocketPathUnderMacOSLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix socket path not used on Windows")
	}
	deep := filepath.Join("/very/long/nested/workspace/path/with/many/segments", strings.Repeat("subdir/", 15), "active")
	sock := shortSocketPath(deep)
	if len(sock) >= 100 {
		t.Fatalf("socket path too long (%d bytes): %s", len(sock), sock)
	}
}

func TestSeriesTokenAndVersionDataDir(t *testing.T) {
	cases := map[string]string{
		"":       "8.4",
		"8":      "8.4",
		"8.4":    "8.4",
		"8.4.8":  "8.4",
		"8.0":    "8.0",
		"8.0.44": "8.0",
		"5":      "5.7",
		"5.7":    "5.7",
		"5.7.31": "5.7",
	}
	for in, want := range cases {
		if got := seriesToken(in); got != want {
			t.Fatalf("seriesToken(%q) = %q, want %q", in, got, want)
		}
	}

	base := filepath.Join(t.TempDir(), "mysql")
	if got := resolveVersionDataDir(base, "5.7"); got != filepath.Join(base, "v5.7") {
		t.Fatalf("unexpected version data dir: %s", got)
	}
}

func TestBuildFilterWhereClauseAndQuoting(t *testing.T) {
	if got := quoteIdent("a`b"); got != "`a``b`" {
		t.Fatalf("quoteIdent unexpected: %q", got)
	}
	if got := quoteLiteral(`o'b\c`); got != `'o''b\\c'` {
		t.Fatalf("quoteLiteral unexpected: %q", got)
	}

	where, err := buildFilterWhereClause("alice", []string{"email", "full_name"})
	if err != nil {
		t.Fatalf("buildFilterWhereClause plain: %v", err)
	}
	if !strings.Contains(where, "LOCATE('alice'") || !strings.Contains(where, "`email`") {
		t.Fatalf("unexpected plain filter clause: %s", where)
	}

	pred, err := buildFilterWhereClause("status = 'paid' AND amount > 10", []string{"status"})
	if err != nil || pred != " WHERE (status = 'paid' AND amount > 10)" {
		t.Fatalf("unexpected predicate clause: %q err=%v", pred, err)
	}

	if _, err := buildFilterWhereClause("id = 1; DROP TABLE users", []string{"id"}); err == nil {
		t.Fatalf("expected injection with semicolon to fail")
	}
}

func TestCleanStalePIDFile(t *testing.T) {
	dir := t.TempDir()
	pidPath := filepath.Join(dir, "mysqld.pid")
	if err := os.WriteFile(pidPath, []byte("999999\n"), 0o600); err != nil {
		t.Fatalf("write stale pid: %v", err)
	}
	if err := cleanStalePIDFile(dir, nil); err != nil {
		t.Fatalf("cleanStalePIDFile failed: %v", err)
	}
	if _, err := os.Stat(pidPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale mysqld.pid to be removed")
	}
}
