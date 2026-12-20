package home

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSnapshotIncludesConcurrentWriteTime(t *testing.T) {
	before := time.Unix(1799, 999999999)
	db := testStore(t, storeConfig(t), before)
	// The request started before the minute boundary, but a concurrent
	// writer acquired the lock first and flushed a point in the next minute.
	after := before.Add(time.Nanosecond)
	mustRecord(t, db, after, Point{"load", 0})
	mustFlush(t, db, after)
	st := readStatus(db, before)
	if st.SampledAt != after.Unix() || st.LastAcceptedAt > st.SampledAt || st.CheckpointAt > st.SampledAt {
		t.Fatal(st)
	}
}

func TestStagingCleanupRespectsDirectoryIdentity(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(2400, 0)
	unrelated := filepath.Join(c.StateDir, "checkpoint.tmp")
	tmp := filepath.Join(c.StateDir, stagingFile)
	write := func(path string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("partial"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(unrelated)
	write(tmp)
	db := testStore(t, c, now)
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("stale initial write not removed", err)
	}
	mustFlush(t, db, now)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}

	write(tmp)
	c.Target = "another"
	if bad, err := openStore(c, now); err == nil {
		_ = bad.close()
		t.Fatal("accepted mismatched target")
	}
	for _, path := range []string{unrelated, tmp} {
		if b, err := os.ReadFile(path); err != nil || string(b) != "partial" {
			t.Fatal("unexpected change to", path, err)
		}
	}
}
