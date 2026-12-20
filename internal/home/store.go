package home

import (
	"errors"
	"math"
	"os"
	"slices"
	"sync"
	"time"
)

// The receiver accepts a batch into memory. Only the periodic checkpoint
// promises recovery. Slow storage must not stall ingestion or observation.
type store struct {
	ioMu sync.Mutex // serializes checkpoints and close
	root *os.Root
	lock *os.File
	cfg  Config
	pos  map[string]int

	mu                                  sync.Mutex
	series                              []Series
	latest                              int64
	dirty, closed                       bool
	restored, healthy                   bool
	checkpointAt, checkpointBytes       int64
	failures, requests, points, expired uint64
}

func openStore(c Config, now time.Time) (*store, error) {
	root, lock, err := lockStateDir(c.StateDir)
	if err != nil {
		return nil, err
	}
	s := &store{
		root: root, lock: lock, cfg: c, pos: make(map[string]int),
		latest: now.Unix(), healthy: true, dirty: true,
	}
	for i, m := range c.Metrics {
		s.pos[m.Name] = i
		s.series = append(s.series, Series{Name: m.Name, Unit: m.Unit,
			Buckets: make([]Bucket, 0, c.RetentionMinutes)})
	}
	if err := s.restore(); err != nil {
		_ = s.close()
		return nil, err
	}
	return s, nil
}

func (s *store) close() error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(s.root.Close(), s.lock.Close())
}

// Keep the current UTC minute and the previous N-1 minutes. A timer that
// was queued before an ingest must not move the store's clock backwards.
func (s *store) expire(sec int64, minutes int) {
	s.latest = max(s.latest, sec)
	first := minuteStart(s.latest) - int64(minutes-1)*60
	for i := range s.series {
		series := &s.series[i]
		n := 0
		for n < len(series.Buckets) && series.Buckets[n].Minute < first {
			s.expired += series.Buckets[n].Count
			n++
		}
		if n == 0 {
			continue
		}
		series.Buckets = slices.Delete(series.Buckets, 0, n)
		if len(series.Buckets) == 0 {
			series.LastAcceptedAt = 0
		}
		s.dirty = true
	}
}

func minuteStart(sec int64) int64 { return sec - sec%60 }

func boundedGauge(v float64) bool { return math.Abs(v) <= 1e15 }

func (s *store) add(now time.Time, pts []Point) error {
	if len(pts) == 0 || len(pts) > s.cfg.MaxBatchPoints {
		return errors.New("invalid gauge batch size")
	}
	// The name index is immutable. Check the entire batch before mutation.
	for _, pt := range pts {
		if _, ok := s.pos[pt.Name]; !ok || !boundedGauge(pt.Value) {
			return errors.New("invalid gauge point")
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("telemetry store is closed")
	}
	s.expire(now.Unix(), s.cfg.RetentionMinutes)
	minute := minuteStart(s.latest)
	for _, pt := range pts {
		row := &s.series[s.pos[pt.Name]]
		row.LastAcceptedAt = s.latest
		n := len(row.Buckets)
		v := pt.Value
		if n == 0 || row.Buckets[n-1].Minute != minute {
			row.Buckets = append(row.Buckets, Bucket{Minute: minute, Count: 1,
				Min: v, Max: v, Mean: v, Last: v})
			continue
		}
		b := &row.Buckets[n-1]
		b.Count++
		b.Min, b.Max, b.Last = min(b.Min, v), max(b.Max, v), v
		b.Mean += (v - b.Mean) / float64(b.Count)
	}
	s.requests++
	s.points += uint64(len(pts))
	s.dirty = true
	return nil
}

func (s *store) snapshot() []Series {
	rows := slices.Clone(s.series)
	for i := range rows {
		rows[i].Buckets = slices.Clone(rows[i].Buckets)
	}
	return rows
}

func (s *store) fill(now time.Time, out *Status) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(now.Unix(), s.cfg.RetentionMinutes)
	// A writer or checkpoint can advance the store while the reader waits.
	// Report the same logical clock as the records in this snapshot.
	out.SampledAt = s.latest
	out.Series = s.snapshot()
	out.LastAcceptedAt = 0
	for _, row := range out.Series {
		out.LastAcceptedAt = max(out.LastAcceptedAt, row.LastAcceptedAt)
	}
	out.AcceptedRequests, out.AcceptedPoints, out.ExpiredPoints = s.requests, s.points, s.expired
	out.CheckpointAt, out.CheckpointBytes = s.checkpointAt, s.checkpointBytes
	out.CheckpointFailures, out.StorageHealthy, out.Restored = s.failures, s.healthy, s.restored
}

func (s *store) flush(now time.Time) error {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("telemetry store is closed")
	}
	// Expiration itself dirties a checkpoint, even during prolonged silence.
	s.expire(now.Unix(), s.cfg.RetentionMinutes)
	if !s.dirty {
		s.mu.Unlock()
		return nil
	}
	cp := checkpoint{
		Version: 1, Target: s.cfg.Target, Owner: s.cfg.Owner, Source: s.cfg.Source,
		RetentionMinutes: s.cfg.RetentionMinutes, At: s.latest, Series: s.snapshot(),
	}
	s.dirty = false // new writes during I/O will re-arm the next checkpoint
	s.mu.Unlock()

	n, err := s.persist(cp)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.healthy = err == nil
	if err != nil {
		s.failures++
		s.dirty = true
		return errors.New("telemetry checkpoint failed")
	}
	s.checkpointAt, s.checkpointBytes = cp.At, n
	return nil
}
