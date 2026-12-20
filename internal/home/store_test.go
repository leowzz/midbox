package home

import (
	"bytes"
	"encoding/json/v2"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func storeConfig(t *testing.T) Config {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return Config{
		Version: 1, Target: "sample", Owner: "operator", Source: "machine",
		StateDir: dir, RetentionMinutes: 2, MaxBatchPoints: 8,
		Metrics: []Metric{{Name: "load", Unit: "1"}, {Name: "free", Unit: "By"}},
	}
}

func testStore(t *testing.T, c Config, at time.Time) *store {
	t.Helper()
	s, err := openStore(c, at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func mustRecord(t *testing.T, s *store, at time.Time, pts ...Point) {
	t.Helper()
	if err := s.add(at, pts); err != nil {
		t.Fatal(err)
	}
}

func mustFlush(t *testing.T, s *store, at time.Time) {
	t.Helper()
	if err := s.flush(at); err != nil {
		t.Fatal(err)
	}
}

func readStatus(s *store, at time.Time) Status {
	var st Status
	s.fill(at, &st)
	return st
}

func checkpointData(t *testing.T, c Config) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.StateDir, checkpointFile))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestGaugeStoreAtomicBatch(t *testing.T) {
	c := storeConfig(t)
	start := time.Unix(1200, 0)
	db := testStore(t, c, start)
	for _, pt := range []Point{{"other", 0}, {"free", 1e15 + 1}, {"free", math.NaN()}, {"free", math.Inf(-1)}} {
		if db.add(start, []Point{{"load", 999}, pt}) == nil {
			t.Error("accepted invalid batch")
		}
	}
	if db.add(start, nil) == nil || db.add(start, make([]Point, c.MaxBatchPoints+1)) == nil {
		t.Fatal("accepted invalid batch size")
	}
	mustRecord(t, db, start, Point{"load", 1}, Point{"free", 1e15}, Point{"free", -1e15})
	last := start.Add(35 * time.Second)
	mustRecord(t, db, last, Point{"load", 7}, Point{"load", 4})
	st := readStatus(db, last)
	if st.AcceptedPoints != 5 || st.AcceptedRequests != 2 || st.LastAcceptedAt != last.Unix() {
		t.Fatal(st)
	}
	load, free := st.Series[0], st.Series[1]
	if load.LastAcceptedAt != last.Unix() || free.LastAcceptedAt != start.Unix() ||
		len(load.Buckets) != 1 || load.Buckets[0] != (Bucket{Minute: start.Unix(), Count: 3, Min: 1, Max: 7, Mean: 4, Last: 4}) ||
		len(free.Buckets) != 1 || free.Buckets[0].Mean != 0 {
		t.Fatal(st)
	}
	load.Buckets[0].Last = -200
	if readStatus(db, last).Series[0].Buckets[0].Last != 4 {
		t.Fatal("observation mutated store")
	}
}

func TestStoreCheckpointRecoveryAndIdleExpiration(t *testing.T) {
	c := storeConfig(t)
	t0 := time.Unix(1800, 0)
	db := testStore(t, c, t0)
	mustRecord(t, db, t0, Point{"load", 4}, Point{"free", 12006})
	t1 := t0.Add(70 * time.Second)
	mustRecord(t, db, t1, Point{"load", 5})
	mustFlush(t, db, t1)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(c.StateDir, stagingFile)
	if err := os.WriteFile(tmp, []byte("interrupted checkpoint"), 0600); err != nil {
		t.Fatal(err)
	}
	t2 := t0.Add(90 * time.Second)
	db = testStore(t, c, t2)
	st := readStatus(db, t2)
	if !st.Restored || st.AcceptedPoints != 0 || st.AcceptedRequests != 0 || st.LastAcceptedAt != t1.Unix() ||
		st.Series[1].LastAcceptedAt != t0.Unix() || st.CheckpointAt != t1.Unix() || st.CheckpointBytes <= 0 ||
		!st.StorageHealthy || len(st.Series[0].Buckets) != 2 {
		t.Fatal(st)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("temporary file not reclaimed", err)
	}
	mustFlush(t, db, t2)
	if readStatus(db, t2).CheckpointAt != t1.Unix() {
		t.Fatal("rewrote unchanged checkpoint")
	}
	// No observations or writes advance the clock before this timer fires.
	t3 := t0.Add(120 * time.Second)
	mustFlush(t, db, t3)
	st = readStatus(db, t3)
	if len(st.Series[0].Buckets) != 1 || st.Series[1].LastAcceptedAt != 0 ||
		st.ExpiredPoints != 2 || bytes.Contains(checkpointData(t, c), []byte("12006")) {
		t.Fatal(st)
	}
	t4 := t0.Add(180 * time.Second)
	mustFlush(t, db, t4)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	st = readStatus(testStore(t, c, t4), t4)
	if st.CheckpointAt != t4.Unix() || st.LastAcceptedAt != 0 || st.ExpiredPoints != 0 ||
		len(st.Series[0].Buckets) != 0 || st.Series[0].Buckets == nil || st.Series[1].Buckets == nil {
		t.Fatal(st)
	}
}

func TestShorterRetentionOnRecovery(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(2400, 0)
	db := testStore(t, c, now)
	mustRecord(t, db, now, Point{"load", 42})
	mustFlush(t, db, now)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	c.RetentionMinutes = 1
	later := now.Add(time.Minute)
	db = testStore(t, c, later)
	if st := readStatus(db, later); st.LastAcceptedAt != 0 || st.ExpiredPoints != 1 {
		t.Fatal(st)
	}
	mustFlush(t, db, later)
	if bytes.Contains(checkpointData(t, c), []byte(`"max":42`)) {
		t.Fatal("expired record still on disk")
	}
}

func TestStoreExclusiveAndCheckpointFailure(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(3000, 0)
	db := testStore(t, c, now)
	other := c
	other.IngestAddr = "127.0.0.1:33201"
	if second, err := openStore(other, now); err == nil {
		_ = second.close()
		t.Fatal("second writer admitted")
	}
	mustRecord(t, db, now, Point{"load", 1})
	mustFlush(t, db, now)
	before := checkpointData(t, c)
	tmp := filepath.Join(c.StateDir, stagingFile)
	if err := os.Mkdir(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	mustRecord(t, db, now, Point{"load", 2})
	if err := db.flush(now); err == nil {
		t.Fatal("reported a failed write as healthy")
	}
	if !bytes.Equal(checkpointData(t, c), before) {
		t.Fatal("lost last good checkpoint")
	}
	if st := readStatus(db, now); st.StorageHealthy || st.CheckpointFailures != 1 || st.AcceptedPoints != 2 ||
		st.CheckpointAt != now.Unix()-1 {
		t.Fatal(st)
	}
	mustRecord(t, db, now, Point{"load", 3})
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	mustFlush(t, db, now)
	if st := readStatus(db, now); !st.StorageHealthy || st.CheckpointFailures != 1 {
		t.Fatal(st)
	}
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	st := readStatus(testStore(t, c, now), now)
	if st.Series[0].Buckets[0].Count != 3 || st.Series[0].Buckets[0].Mean != 2 {
		t.Fatal(st)
	}
}

func TestStoreRejectsInvalidCheckpoints(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(3600, 0)
	db := testStore(t, c, now)
	mustRecord(t, db, now, Point{"load", 13})
	mustFlush(t, db, now)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	data := checkpointData(t, c)
	attempt := func(name string, bad []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(c.StateDir, checkpointFile), bad, 0600); err != nil {
			t.Fatal(err)
		}
		if s, err := openStore(c, now); err == nil {
			_ = s.close()
			t.Fatalf("accepted %s", name)
		}
		if !bytes.Equal(bad, checkpointData(t, c)) {
			t.Fatal("silently rewrote invalid checkpoint", name)
		}
	}
	attempt("truncated", data[:len(data)/2])
	attempt("changed values", bytes.ReplaceAll(data, []byte("13"), []byte("12")))
	attempt("oversized", bytes.Repeat([]byte(" "), maxCheckpointBytes+1))
	for name, mutate := range map[string]func(*checkpoint){
		"target":          func(cp *checkpoint) { cp.Target = "another" },
		"source":          func(cp *checkpoint) { cp.Source = "another" },
		"owner":           func(cp *checkpoint) { cp.Owner = "another" },
		"unknown metric":  func(cp *checkpoint) { cp.Series[0].Name = "another" },
		"wrong unit":      func(cp *checkpoint) { cp.Series[0].Unit = "other" },
		"duplicate":       func(cp *checkpoint) { cp.Series[1] = cp.Series[0] },
		"stale timestamp": func(cp *checkpoint) { cp.Series[0].LastAcceptedAt -= 60 },
		"future":          func(cp *checkpoint) { cp.At++ },
		"oversized count": func(cp *checkpoint) { cp.Series[0].Buckets[0].Count = math.MaxUint64 },
		"bad mean":        func(cp *checkpoint) { cp.Series[0].Buckets[0].Mean = 14 },
	} {
		var cp checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			t.Fatal(err)
		}
		mutate(&cp)
		cp.Checksum, _ = cp.checksum()
		bad, err := json.Marshal(cp)
		if err != nil {
			t.Fatal(err)
		}
		attempt(name, bad)
	}
}

func TestStoreRejectsLinkedFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks may need elevated privileges")
	}
	now := time.Unix(4800, 0)
	c := storeConfig(t)
	dst := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(dst, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{checkpointFile, stagingFile} {
		link := filepath.Join(c.StateDir, name)
		if err := os.Symlink(dst, link); err != nil {
			t.Fatal(err)
		}
		if s, err := openStore(c, now); err == nil {
			_ = s.close()
			t.Fatal("followed link", name)
		}
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
	}
	if b, err := os.ReadFile(dst); err != nil || string(b) != "keep" {
		t.Fatal("outside file changed")
	}
}

func TestStoreConcurrentSnapshots(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(4200, 0)
	db := testStore(t, c, now)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				if err := db.add(now, []Point{{"free", 1}}); err != nil {
					t.Error(err)
					return
				}
				st := readStatus(db, now)
				if st.AcceptedPoints != st.Series[1].Buckets[0].Count {
					t.Error("torn snapshot")
				}
			}
		})
	}
	wg.Go(func() {
		for range 8 {
			if err := db.flush(now); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Wait()
	mustFlush(t, db, now)
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	st := readStatus(testStore(t, c, now), now)
	if st.Series[1].Buckets[0].Count != 200 {
		t.Fatal(st)
	}
}

func TestStorePrunesAtConfiguredCapacity(t *testing.T) {
	c := storeConfig(t)
	c.RetentionMinutes, c.MaxBatchPoints = 240, 32
	c.Metrics = nil
	var pts []Point
	for i := range 12 {
		name := "gauge." + string(rune('a'+i))
		c.Metrics = append(c.Metrics, Metric{Name: name, Unit: "1"})
		pts = append(pts, Point{name, -999999999999999.8}, Point{name, 2.34567893654123e-215})
	}
	now := time.Unix(1800000000, 0)
	db := testStore(t, c, now)
	for range c.RetentionMinutes + 20 {
		now = now.Add(time.Minute)
		mustRecord(t, db, now, pts...)
	}
	mustFlush(t, db, now)
	st := readStatus(db, now)
	if st.ExpiredPoints != 20*uint64(len(pts)) || st.CheckpointBytes > maxCheckpointBytes {
		t.Fatal(st.ExpiredPoints, st.CheckpointBytes)
	}
	if err := db.close(); err != nil {
		t.Fatal(err)
	}
	st = readStatus(testStore(t, c, now), now)
	for _, row := range st.Series {
		if len(row.Buckets) != c.RetentionMinutes || row.LastAcceptedAt != now.Unix() {
			t.Fatal(row.Name, len(row.Buckets), row.LastAcceptedAt)
		}
	}
}

func TestStoreExpiryRetriesWithoutTraffic(t *testing.T) {
	c := storeConfig(t)
	now := time.Unix(1800000000, 0)
	db := testStore(t, c, now)
	mustRecord(t, db, now, Point{"load", 42})
	mustFlush(t, db, now)
	path := filepath.Join(c.StateDir, stagingFile)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if db.flush(now) == nil {
		t.Fatal("failed expiry was not reported")
	}
	if st := readStatus(db, now); st.LastAcceptedAt != 0 || st.StorageHealthy || st.ExpiredPoints != 1 {
		t.Fatal(st)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	mustFlush(t, db, now)
	if st := readStatus(db, now); !st.StorageHealthy || st.CheckpointFailures != 1 || st.CheckpointAt != now.Unix() {
		t.Fatal(st)
	}
	if bytes.Contains(checkpointData(t, c), []byte(`"max":42`)) {
		t.Fatal("failed expiry not retried")
	}
}
