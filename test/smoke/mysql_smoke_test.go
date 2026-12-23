package smoke

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/mysql"
)

func mysqlWireCfg(t *testing.T, addr, database, tlsMode string) mysql.WireConfig {
	t.Helper()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split mysql addr %q: %v", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse mysql port %q: %v", portStr, err)
	}
	return mysql.WireConfig{
		Host:     host,
		Port:     port,
		User:     "root",
		Database: database,
		Timeout:  10 * time.Second,
		TLSMode:  tlsMode,
	}
}

func TestSmokeMySQL(t *testing.T) {
	env := startEnv(t)
	env.httpClient.Timeout = 10 * time.Minute

	addr := env.startService(t, "mysql", map[string]any{
		"version":          "8.4",
		"database":         "midbox",
		"username":         "root",
		"auto_download":    true,
		"buffer_pool_size": "32M",
		"max_connections":  25,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	t.Run("protocol/tls_and_plaintext", func(t *testing.T) {
		tlsClient, err := mysql.Dial(ctx, mysqlWireCfg(t, addr, "midbox", "require"))
		if err != nil {
			t.Fatalf("MySQL Wire TLS dial failed: %v", err)
		}
		defer tlsClient.Close()
		if !tlsClient.TLSActive() {
			t.Fatalf("expected TLSActive=true for TLSMode=require")
		}
		if sv := tlsClient.ServerVersion(); sv == "" {
			t.Fatalf("expected non-empty ServerVersion")
		}
		res, err := tlsClient.Query(ctx, "SELECT 1 AS ok")
		if err != nil {
			t.Fatalf("TLS SELECT 1 failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0] != int64(1) {
			t.Fatalf("unexpected TLS SELECT 1 result: %+v", res)
		}

		plainClient, err := mysql.Dial(ctx, mysqlWireCfg(t, addr, "midbox", "disable"))
		if err != nil {
			t.Fatalf("MySQL Wire plaintext dial failed: %v", err)
		}
		defer plainClient.Close()
		if plainClient.TLSActive() {
			t.Fatalf("expected TLSActive=false for TLSMode=disable")
		}
		res2, err := plainClient.Query(ctx, "SELECT 'plain' AS mode")
		if err != nil || len(res2.Rows) != 1 || res2.Rows[0][0] != "plain" {
			t.Fatalf("plaintext query unexpected: res=%+v err=%v", res2, err)
		}
	})

	t.Run("protocol/ddl_dml_json_transaction_and_errors", func(t *testing.T) {
		c, err := mysql.Dial(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"))
		if err != nil {
			t.Fatalf("MySQL Wire dial failed: %v", err)
		}
		defer c.Close()

		if _, err := c.Query(ctx, `
			CREATE TABLE smoke_items (
				id BIGINT AUTO_INCREMENT PRIMARY KEY,
				sku VARCHAR(64) NOT NULL UNIQUE,
				attrs JSON NOT NULL,
				price DECIMAL(10,2) NOT NULL
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
		`); err != nil {
			t.Fatalf("CREATE TABLE failed: %v", err)
		}

		if _, err := c.Query(ctx, `
			INSERT INTO smoke_items (sku, attrs, price) VALUES
				('SKU-1', '{"tags":["mysql","cow"],"tier":1}', 49.90),
				('SKU-2', '{"tags":["sql"],"tier":2}', 120.00)
		`); err != nil {
			t.Fatalf("INSERT failed: %v", err)
		}

		res, err := c.Query(ctx, `
			SELECT sku, JSON_EXTRACT(attrs, '$.tier') AS tier, price
			FROM smoke_items
			WHERE JSON_CONTAINS(attrs, '"cow"', '$.tags')
		`)
		if err != nil {
			t.Fatalf("JSON SELECT failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0] != "SKU-1" || res.Rows[0][1] != "1" {
			t.Fatalf("unexpected JSON query rows: %+v", res.Rows)
		}

		// Transaction ROLLBACK discards uncommitted row
		if _, err := c.Query(ctx, `START TRANSACTION`); err != nil {
			t.Fatalf("START TRANSACTION failed: %v", err)
		}
		if _, err := c.Query(ctx, `INSERT INTO smoke_items (sku, attrs, price) VALUES ('SKU-ROLLED-BACK', '{}', 1.00)`); err != nil {
			t.Fatalf("INSERT in tx failed: %v", err)
		}
		if _, err := c.Query(ctx, `ROLLBACK`); err != nil {
			t.Fatalf("ROLLBACK failed: %v", err)
		}

		// Transaction COMMIT persists row
		if _, err := c.Query(ctx, `START TRANSACTION`); err != nil {
			t.Fatalf("START TRANSACTION commit failed: %v", err)
		}
		if _, err := c.Query(ctx, `INSERT INTO smoke_items (sku, attrs, price) VALUES ('SKU-COMMITTED', '{"committed":true}', 9.99)`); err != nil {
			t.Fatalf("INSERT commit tx failed: %v", err)
		}
		if _, err := c.Query(ctx, `COMMIT`); err != nil {
			t.Fatalf("COMMIT failed: %v", err)
		}

		cntRes, err := c.Query(ctx, `SELECT COUNT(*) FROM smoke_items`)
		if err != nil || len(cntRes.Rows) != 1 || cntRes.Rows[0][0] != int64(3) {
			t.Fatalf("expected 3 committed rows in smoke_items, got res=%+v err=%v", cntRes, err)
		}

		// Duplicate key error returns structured MySQL error 1062 / SQLSTATE 23000
		_, dupErr := c.Query(ctx, `INSERT INTO smoke_items (sku, attrs, price) VALUES ('SKU-1', '{}', 1.00)`)
		if dupErr == nil || !strings.Contains(dupErr.Error(), "1062") {
			t.Fatalf("expected error 1062 on duplicate key, got %v", dupErr)
		}
	})

	t.Run("inspector/overview_databases_tables_schema_rows_query_seed", func(t *testing.T) {
		ov := env.inspect(t, "mysql", "overview", nil)
		if ov["database"] != "midbox" || ov["tls_enabled"] != true {
			t.Fatalf("unexpected overview: %+v", ov)
		}
		if connStr, _ := ov["connection_string"].(string); !strings.HasPrefix(connStr, "mysql://root@127.0.0.1:") {
			t.Fatalf("unexpected connection_string: %q", connStr)
		}
		if int(ov["snapshot_count"].(float64)) < 1 {
			t.Fatalf("expected initial clean snapshot in overview: %+v", ov)
		}

		seed := env.inspect(t, "mysql", "seed", nil)
		if seed["seeded"] != true {
			t.Fatalf("seed failed: %+v", seed)
		}

		dbs := env.inspect(t, "mysql", "databases", nil)
		dbList, _ := dbs["databases"].([]any)
		foundMidbox := false
		for _, item := range dbList {
			m := item.(map[string]any)
			if m["name"] == "midbox" && m["current"] == true {
				foundMidbox = true
			}
		}
		if !foundMidbox {
			t.Fatalf("midbox database not found in databases inspector: %+v", dbs)
		}

		tbls := env.inspect(t, "mysql", "tables", map[string]any{"database": "midbox"})
		tblList, _ := tbls["tables"].([]any)
		tblSeen := map[string]bool{}
		for _, item := range tblList {
			m := item.(map[string]any)
			tblSeen[m["name"].(string)] = true
		}
		for _, want := range []string{"users", "orders", "smoke_items"} {
			if !tblSeen[want] {
				t.Fatalf("expected table %q in tables inspector, got %+v", want, tblSeen)
			}
		}

		schema := env.inspect(t, "mysql", "table.schema", map[string]any{
			"database": "midbox",
			"schema":   "midbox",
			"table":    "orders",
		})
		cols, _ := schema["columns"].([]any)
		fks, _ := schema["foreign_keys"].([]any)
		if len(cols) < 6 || len(fks) < 1 {
			t.Fatalf("unexpected orders table.schema: %+v", schema)
		}

		rows := env.inspect(t, "mysql", "table.rows", map[string]any{
			"database":  "midbox",
			"schema":    "midbox",
			"table":     "users",
			"order_by":  "email",
			"order_dir": "asc",
			"filter":    "alice",
		})
		if int(rows["total"].(float64)) != 1 {
			t.Fatalf("expected 1 row matching alice in table.rows, got %+v", rows)
		}

		q := env.inspect(t, "mysql", "query", map[string]any{
			"database": "midbox",
			"sql":      "SELECT COUNT(*) AS paid_cnt FROM orders WHERE status = 'paid'",
		})
		qRows, _ := q["rows"].([]any)
		if len(qRows) != 1 || int(qRows[0].([]any)[0].(float64)) != 3 {
			t.Fatalf("unexpected query inspector output: %+v", q)
		}
	})

	t.Run("snapshots/cow_create_destructive_rollback_and_last_backup", func(t *testing.T) {
		snaps0 := env.inspect(t, "mysql", "snapshots.list", nil)
		foundClean := false
		for _, item := range snaps0["snapshots"].([]any) {
			m := item.(map[string]any)
			if m["name"] == "clean" {
				foundClean = true
			}
		}
		if !foundClean {
			t.Fatalf("expected automatic 'clean' baseline snapshot, got %+v", snaps0)
		}

		if _, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"),
			`INSERT INTO users (email, full_name, role, metadata) VALUES ('checkpoint@midbox.dev', 'Checkpoint User', 'admin', '{}')`); err != nil {
			t.Fatalf("insert checkpoint user failed: %v", err)
		}

		created := env.inspect(t, "mysql", "snapshots.create", map[string]any{
			"name":        "seeded-checkpoint",
			"description": "Seeded tables + checkpoint marker",
		})
		snapMeta, _ := created["snapshot"].(map[string]any)
		if snapMeta["name"] != "seeded-checkpoint" {
			t.Fatalf("unexpected snapshots.create response: %+v", created)
		}
		if mode, _ := snapMeta["clone_mode"].(string); mode != "cow" && mode != "copy" {
			t.Fatalf("unexpected clone_mode: %q", mode)
		}

		if _, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"),
			`DROP TABLE orders; DELETE FROM users WHERE email = 'checkpoint@midbox.dev';`); err != nil {
			t.Fatalf("destructive SQL failed: %v", err)
		}
		if _, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"), `SELECT COUNT(*) FROM orders`); err == nil {
			t.Fatalf("expected orders table to be missing after DROP TABLE")
		}

		applied := env.inspect(t, "mysql", "snapshots.apply", map[string]any{
			"name": "seeded-checkpoint",
		})
		if applied["active_snapshot"] != "seeded-checkpoint" || applied["backup_name"] != "_last" {
			t.Fatalf("unexpected snapshots.apply response: %+v", applied)
		}

		verifyRes, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"), `
			SELECT
				(SELECT COUNT(*) FROM orders) AS orders_cnt,
				(SELECT COUNT(*) FROM users WHERE email = 'checkpoint@midbox.dev') AS marker_cnt,
				(SELECT COUNT(*) FROM smoke_items) AS items_cnt
		`)
		if err != nil {
			t.Fatalf("post-rollback verification query failed: %v", err)
		}
		row := verifyRes.Rows[0]
		if row[0] != int64(6) || row[1] != int64(1) || row[2] != int64(3) {
			t.Fatalf("rollback did not restore exact state: orders=%v marker=%v items=%v", row[0], row[1], row[2])
		}

		snapsAfter := env.inspect(t, "mysql", "snapshots.list", nil)
		foundLast := false
		for _, item := range snapsAfter["snapshots"].([]any) {
			if item.(map[string]any)["name"] == "_last" {
				foundLast = true
			}
		}
		if !foundLast {
			t.Fatalf("expected '_last' auto-backup in snapshots.list: %+v", snapsAfter)
		}

		delRes := env.inspect(t, "mysql", "snapshots.delete", map[string]any{"name": "_last"})
		if delRes["deleted"] != "_last" {
			t.Fatalf("unexpected snapshots.delete response: %+v", delRes)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		if _, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"),
			`INSERT INTO users (email, full_name, role, metadata) VALUES ('persist@midbox.dev', 'Persist User', 'member', '{}')`); err != nil {
			t.Fatalf("insert persist marker failed: %v", err)
		}

		addr = env.restartService(t, "mysql")

		res, err := mysql.Query(ctx, mysqlWireCfg(t, addr, "midbox", "prefer"), `
			SELECT
				(SELECT COUNT(*) FROM users WHERE email = 'persist@midbox.dev') AS persist_cnt,
				(SELECT COUNT(*) FROM orders) AS orders_cnt
		`)
		if err != nil {
			t.Fatalf("post-restart query failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0] != int64(1) || res.Rows[0][1] != int64(6) {
			t.Fatalf("data not preserved across restart: %+v", res.Rows)
		}

		snaps := env.inspect(t, "mysql", "snapshots.list", nil)
		if len(snaps["snapshots"].([]any)) < 2 {
			t.Fatalf("expected clean + seeded-checkpoint snapshots preserved across restart, got %+v", snaps)
		}
	})

	t.Run("inspector/offline_when_stopped", func(t *testing.T) {
		env.stopService(t, "mysql")

		rt := env.inspect(t, "mysql", "runtime.status", nil)
		if rt["engine"] != "mysql" {
			t.Fatalf("unexpected stopped runtime.status: %+v", rt)
		}

		snaps := env.inspect(t, "mysql", "snapshots.list", nil)
		snapList, _ := snaps["snapshots"].([]any)
		if len(snapList) < 2 {
			t.Fatalf("expected >= 2 snapshots visible while stopped, got %+v", snaps)
		}

		delRes := env.inspect(t, "mysql", "snapshots.delete", map[string]any{"name": "seeded-checkpoint"})
		if delRes["deleted"] != "seeded-checkpoint" {
			t.Fatalf("unexpected stopped snapshots.delete response: %+v", delRes)
		}

		snapsAfter := env.inspect(t, "mysql", "snapshots.list", nil)
		if len(snapsAfter["snapshots"].([]any)) != len(snapList)-1 {
			t.Fatalf("expected snapshot count to decrease after offline delete: before=%d after=%+v", len(snapList), snapsAfter)
		}

		status, _, _ := env.apiRequest(t, http.MethodPost, "/api/services/mysql/inspect", map[string]any{
			"action": "overview",
		})
		if status == http.StatusOK {
			t.Fatalf("expected live-only action 'overview' to fail while mysql is stopped")
		}
	})
}
