package mysql

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/leo/midbox/internal/core"
	rt "github.com/leo/midbox/internal/runtime"
)

func freeTCPPortBench(b *testing.B) int {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startBenchMySQL(b *testing.B) (*Service, WireConfig) {
	b.Helper()
	rtMgr := rt.NewManager(rt.DefaultCacheDir())
	resolved, err := rtMgr.Status(rt.EngineMySQL, defaultMySQLVersion)
	if err != nil || resolved == nil {
		b.Skipf("no local or cached MySQL %s runtime available: %v", defaultMySQLVersion, err)
	}

	svc := New().(*Service)
	port := freeTCPPortBench(b)
	ctx := context.Background()
	err = svc.Start(ctx, core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    port,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"version":          defaultMySQLVersion,
			"database":         "midbox",
			"username":         "root",
			"auto_download":    false,
			"buffer_pool_size": "32M",
			"durability":       "fast",
		},
	})
	if err != nil {
		b.Fatalf("start bench mysql: %v", err)
	}
	b.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc, WireConfig{
		Host:     "127.0.0.1",
		Port:     port,
		User:     "root",
		Database: "midbox",
		TLSMode:  "disable",
	}
}

func BenchmarkWireSelect1(b *testing.B) {
	_, cfg := startBenchMySQL(b)
	ctx := context.Background()
	conn, err := Dial(ctx, cfg)
	if err != nil {
		b.Fatalf("dial mysql: %v", err)
	}
	defer conn.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := conn.Query(ctx, "SELECT 1"); err != nil {
			b.Fatalf("SELECT 1: %v", err)
		}
	}
}

func BenchmarkWireInsertAndSelect(b *testing.B) {
	_, cfg := startBenchMySQL(b)
	ctx := context.Background()
	conn, err := Dial(ctx, cfg)
	if err != nil {
		b.Fatalf("dial mysql: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Query(ctx, "CREATE TABLE bench_items (id INT PRIMARY KEY, payload TEXT NOT NULL) ENGINE=InnoDB"); err != nil {
		b.Fatalf("create table: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := fmt.Sprintf("INSERT INTO bench_items (id, payload) VALUES (%d, 'midbox-bench')", i+1)
		if _, err := conn.Query(ctx, q); err != nil {
			b.Fatalf("insert: %v", err)
		}
		if _, err := conn.Query(ctx, fmt.Sprintf("SELECT payload FROM bench_items WHERE id = %d", i+1)); err != nil {
			b.Fatalf("select: %v", err)
		}
	}
}
