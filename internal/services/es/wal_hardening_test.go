package es

import (
	"os"
	"path/filepath"
	"testing"
)

func TestESWALTruncatesCorruptTailAndSkipsCompactedRecords(t *testing.T) {
	dir := t.TempDir()
	e1, err := OpenEngine(dir, "test", true, 10, "always")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, _, err := e1.IndexDoc("docs", "d1", []byte(`{"title":"v1"}`), false); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, _, err := e1.IndexDoc("docs", "d1", []byte(`{"title":"v2"}`), false); err != nil {
		t.Fatal(err)
	}
	oldWAL, err := os.ReadFile(filepath.Join(dir, "wal.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if err := e1.Compact(); err != nil {
		t.Fatal(err)
	}
	_ = e1.Close()

	// Restore pre-compact WAL with a torn tail line appended.
	corrupted := append(append([]byte{}, oldWAL...), []byte(`{"op":"index_doc","index":"docs","doc_id":"d2"`)...)
	if err := os.WriteFile(filepath.Join(dir, "wal.jsonl"), corrupted, 0o644); err != nil {
		t.Fatal(err)
	}

	e2, err := OpenEngine(dir, "test", true, 10, "always")
	if err != nil {
		t.Fatalf("NewEngine 2: %v", err)
	}
	// New write after tail truncation must survive restart cleanly.
	if _, _, _, _, _, err := e2.IndexDoc("docs", "d3", []byte(`{"title":"fresh"}`), false); err != nil {
		t.Fatal(err)
	}
	_ = e2.Close()

	e3, err := OpenEngine(dir, "test", true, 10, "always")
	if err != nil {
		t.Fatalf("NewEngine 3: %v", err)
	}
	defer e3.Close()

	_, doc1, found1, _ := e3.GetDoc("docs", "d1")
	if !found1 || string(doc1.SourceBytes) != `{"title":"v2"}` {
		t.Fatalf("expected d1=v2, got found=%v doc=%+v", found1, doc1)
	}
	_, doc3, found3, _ := e3.GetDoc("docs", "d3")
	if !found3 || string(doc3.SourceBytes) != `{"title":"fresh"}` {
		t.Fatalf("expected d3=fresh, got found=%v doc=%+v", found3, doc3)
	}
}
