package postgres

import (
	"context"
	"fmt"
	"net"
	"testing"

	"github.com/leo/midbox/internal/core"
	pgRuntime "github.com/leo/midbox/internal/runtime"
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

func startBenchPostgres(b *testing.B) (*Service, WireConfig) {
	b.Helper()
	rtMgr := pgRuntime.NewManager(pgRuntime.DefaultCacheDir())
	resolved, err := rtMgr.Status("postgres", "18")
	if err != nil || resolved == nil {
		b.Skipf("no local or cached PostgreSQL 18 runtime available: %v", err)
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
			"version":       "18",
			"database":      "midbox",
			"username":      "postgres",
			"auto_download": false,
		},
	})
	if err != nil {
		b.Fatalf("start bench postgres: %v", err)
	}
	b.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc, WireConfig{
		Host:     "127.0.0.1",
		Port:     port,
		User:     "postgres",
		Database: "midbox",
		TLSMode:  "disable",
	}
}

func BenchmarkWireSelect1(b *testing.B) {
	_, cfg := startBenchPostgres(b)
	ctx := context.Background()
	conn, err := Dial(ctx, cfg)
	if err != nil {
		b.Fatalf("dial postgres: %v", err)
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
	_, cfg := startBenchPostgres(b)
	ctx := context.Background()
	conn, err := Dial(ctx, cfg)
	if err != nil {
		b.Fatalf("dial postgres: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Query(ctx, "CREATE TABLE bench_items (id INT PRIMARY KEY, payload TEXT NOT NULL)"); err != nil {
		b.Fatalf("create table: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := fmt.Sprintf("INSERT INTO bench_items (id, payload) VALUES (%d, 'midbox-bench') RETURNING id", i+1)
		if _, err := conn.Query(ctx, q); err != nil {
			b.Fatalf("insert: %v", err)
		}
		if _, err := conn.Query(ctx, fmt.Sprintf("SELECT payload FROM bench_items WHERE id = %d", i+1)); err != nil {
			b.Fatalf("select: %v", err)
		}
	}
}
