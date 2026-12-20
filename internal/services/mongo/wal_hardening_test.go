package mongo

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMongoRecoverSkipsWALAlreadyInSnapshot(t *testing.T) {
	dir := t.TempDir()
	wal, err := openWAL(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	st := newStore(wal)

	// Insert v1, replace with v2, then save a copy of WAL before Compact truncates it.
	if _, errs := st.InsertBatch("app", "users", []Doc{
		{{Key: "_id", Value: "u1"}, {Key: "name", Value: "v1"}},
	}, true); len(errs) > 0 {
		t.Fatalf("insert: %v", errs)
	}
	if err := st.replaceOneLocked("app", "users", Doc{{Key: "_id", Value: "u1"}, {Key: "name", Value: "v2"}}, true); err != nil {
		t.Fatalf("replace: %v", err)
	}
	oldWAL, err := os.ReadFile(filepath.Join(dir, "mongo.wal"))
	if err != nil {
		t.Fatal(err)
	}

	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	_ = wal.Close()

	// Simulate crash between snapshot rename and WAL truncation by restoring old WAL.
	if err := os.WriteFile(filepath.Join(dir, "mongo.wal"), oldWAL, 0o644); err != nil {
		t.Fatal(err)
	}

	wal2, err := openWAL(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	defer wal2.Close()
	st2 := newStore(wal2)
	if err := st2.Recover(); err != nil {
		t.Fatalf("Recover: %v", err)
	}
	docs, _, err := st2.Find("app", "users", FindOptions{Filter: Doc{{Key: "_id", Value: "u1"}}})
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if len(docs) != 1 || docs[0].String("name", "") != "v2" {
		t.Fatalf("expected u1=v2 after crash-window recovery, got %+v", docs)
	}
}

func TestMongoRollbackOnWALFailure(t *testing.T) {
	dir := t.TempDir()
	wal, err := openWAL(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	st := newStore(wal)
	// Insert initial record before closing WAL.
	if _, errs := st.InsertBatch("app", "items", []Doc{
		{{Key: "_id", Value: "i1"}, {Key: "val", Value: "orig"}},
	}, true); len(errs) > 0 {
		t.Fatalf("insert: %v", errs)
	}
	// Close WAL so subsequent appends fail.
	_ = wal.Close()

	// Failed insert must roll back memory.
	if _, errs := st.InsertBatch("app", "items", []Doc{
		{{Key: "_id", Value: "i2"}, {Key: "val", Value: "bad"}},
	}, true); len(errs) == 0 {
		t.Fatal("expected insert to fail on closed WAL")
	}
	if docs, _, _ := st.Find("app", "items", FindOptions{Filter: Doc{{Key: "_id", Value: "i2"}}}); len(docs) != 0 {
		t.Fatalf("expected rolled-back insert not in memory, got %+v", docs)
	}

	// Failed update must keep original document in memory.
	st.mu.Lock()
	err = st.replaceOneLocked("app", "items", Doc{{Key: "_id", Value: "i1"}, {Key: "val", Value: "corrupted"}}, true)
	st.mu.Unlock()
	if err == nil {
		t.Fatal("expected replace to fail on closed WAL")
	}
	docs, _, _ := st.Find("app", "items", FindOptions{Filter: Doc{{Key: "_id", Value: "i1"}}})
	if len(docs) != 1 || docs[0].String("val", "") != "orig" {
		t.Fatalf("expected orig preserved on WAL failure, got %+v", docs)
	}
}
