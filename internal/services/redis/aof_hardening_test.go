package redis

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func replayIntoStore(t *testing.T, w *aofWriter, st *Store) {
	t.Helper()
	curDB := 0
	if err := w.Replay(func(args []string) {
		if len(args) == 2 && strings.EqualFold(args[0], "SELECT") {
			if idx, err := strconv.Atoi(args[1]); err == nil && idx >= 0 {
				curDB = idx
			}
			return
		}
		st.Execute(curDB, args, false)
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
}

func TestAOFTruncatesCorruptedTailAndIncompleteTx(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")

	// Write one valid command, one incomplete MULTI tx, and a truncated trailing frame.
	raw := append([]byte{}, EncodeCommand([]string{"SELECT", "0"})...)
	raw = append(raw, EncodeCommand([]string{"SET", "good", "1"})...)
	raw = append(raw, EncodeCommand([]string{"MULTI"})...)
	raw = append(raw, EncodeCommand([]string{"SET", "half_tx", "2"})...)
	raw = append(raw, []byte("*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$5\r\nab")...) // truncated
	if err := os.WriteFile(aofPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	w1, err := openAOF(aofPath, "always")
	if err != nil {
		t.Fatalf("openAOF 1: %v", err)
	}
	st1 := newStore(16, w1)
	replayIntoStore(t, w1, st1)
	if rep := st1.Execute(0, []string{"GET", "good"}, false); rep.Str != "1" {
		t.Fatalf("expected good=1, got %+v", rep)
	}
	if rep := st1.Execute(0, []string{"GET", "half_tx"}, false); !rep.Null {
		t.Fatalf("expected half_tx discarded, got %+v", rep)
	}

	// Append a new command after recovery; previously this concatenated onto the broken tail.
	if rep := st1.Execute(0, []string{"SET", "after", "ok"}, true); rep.Type == ReplyError {
		t.Fatalf("SET after failed: %+v", rep)
	}
	st1.Close()
	_ = w1.Close()

	// Second restart must cleanly replay both good and after without protocol errors.
	w2, err := openAOF(aofPath, "always")
	if err != nil {
		t.Fatalf("openAOF 2: %v", err)
	}
	st2 := newStore(16, w2)
	replayIntoStore(t, w2, st2)
	defer func() {
		st2.Close()
		_ = w2.Close()
	}()
	if rep := st2.Execute(0, []string{"GET", "good"}, false); rep.Str != "1" {
		t.Fatalf("second replay good=%+v", rep)
	}
	if rep := st2.Execute(0, []string{"GET", "after"}, false); rep.Str != "ok" {
		t.Fatalf("second replay after=%+v", rep)
	}
}

func TestAOFRewritePreservesStreamPEL(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")
	w1, err := openAOF(aofPath, "always")
	if err != nil {
		t.Fatal(err)
	}
	st1 := newStore(16, w1)
	st1.Execute(0, []string{"XADD", "jobs", "1000-0", "k", "v1"}, true)
	st1.Execute(0, []string{"XADD", "jobs", "1001-0", "k", "v2"}, true)
	st1.Execute(0, []string{"XADD", "jobs", "1002-0", "k", "v3"}, true)
	st1.Execute(0, []string{"XGROUP", "CREATE", "jobs", "workers", "0-0"}, true)
	// Deliver first two to c1, ack first one, leave 1001-0 pending.
	st1.Execute(0, []string{"XREADGROUP", "GROUP", "workers", "c1", "COUNT", "2", "STREAMS", "jobs", ">"}, true)
	st1.Execute(0, []string{"XACK", "jobs", "workers", "1000-0"}, true)

	if err := st1.RewriteAOFSync(context.Background()); err != nil {
		t.Fatalf("RewriteAOFSync: %v", err)
	}
	st1.Close()
	_ = w1.Close()

	// Reload from rewritten AOF and verify PEL still contains 1001-0 for c1 and lastDeliveredID is 1001-0.
	w2, err := openAOF(aofPath, "always")
	if err != nil {
		t.Fatal(err)
	}
	st2 := newStore(16, w2)
	replayIntoStore(t, w2, st2)
	defer func() {
		st2.Close()
		_ = w2.Close()
	}()

	st2.mu.RLock()
	e := st2.dbs[0].data["jobs"]
	grp := e.streamVal.groups["workers"]
	pelCount := len(grp.pel)
	_, hasPending := grp.pel[streamID{ms: 1001, seq: 0}]
	lastID := grp.lastDeliveredID.String()
	st2.mu.RUnlock()

	if pelCount != 1 || !hasPending {
		t.Fatalf("expected 1 PEL entry (1001-0) after AOF rewrite, got count=%d has1001=%v", pelCount, hasPending)
	}
	if lastID != "1001-0" {
		t.Fatalf("expected lastDeliveredID=1001-0, got %s", lastID)
	}
}
