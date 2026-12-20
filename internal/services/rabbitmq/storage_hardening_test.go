package rabbitmq

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRabbitMQCompactCrashWindowDeduplicatesWAL(t *testing.T) {
	dir := t.TempDir()
	st, err := newStore(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.LoadMessages(); err != nil {
		t.Fatal(err)
	}

	msg1 := PersistedMessage{ID: 1, Exchange: "", RoutingKey: "jobs", Body: []byte("one")}
	msg2 := PersistedMessage{ID: 2, Exchange: "", RoutingKey: "jobs", Body: []byte("two")}
	if _, err := st.AppendEnqueue("jobs", msg1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendEnqueue("jobs", msg2); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendAck("jobs", 1); err != nil {
		t.Fatal(err)
	}

	// Capture WAL before Compact truncates it.
	oldWAL, err := os.ReadFile(filepath.Join(dir, "messages.wal"))
	if err != nil {
		t.Fatal(err)
	}

	if err := st.Compact(2, map[string][]PersistedMessage{"jobs": {msg2}}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Restore pre-compact WAL + torn tail line to simulate crash between snap rename & WAL truncate.
	corrupted := append(append([]byte{}, oldWAL...), []byte(`{"op":"enq","q":"jobs"`)...)
	if err := os.WriteFile(filepath.Join(dir, "messages.wal"), corrupted, 0o644); err != nil {
		t.Fatal(err)
	}

	st2, err := newStore(dir, "always")
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	qs, maxID, err := st2.LoadMessages()
	if err != nil {
		t.Fatalf("LoadMessages: %v", err)
	}
	if maxID != 2 {
		t.Fatalf("expected maxID=2, got %d", maxID)
	}
	if len(qs["jobs"]) != 1 || qs["jobs"][0].ID != 2 {
		t.Fatalf("expected exactly [msg2] without duplicate replay, got %+v", qs["jobs"])
	}
}
