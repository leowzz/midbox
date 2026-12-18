package otlp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	tracesFileName        = "traces.jsonl"
	metricsFileName       = "metrics.jsonl"
	logsFileName          = "logs.jsonl"
	DefaultRetentionHours = 168 // 7 days
	DefaultRetention      = DefaultRetentionHours * time.Hour

	expireCheckInterval = 30 * time.Second
)

type walStream[T any] struct {
	signal      string
	fileName    string
	file        *os.File
	lines       int
	bytes       int64
	compacting  bool
	delta       []T
	compactGen  uint64
	compactDone chan struct{}
}

// Store holds bounded O(1) in-memory telemetry rings backed by optional JSONL WAL files
// with lock-minimized asynchronous compaction and rolling time-based retention.
type Store struct {
	mu                  sync.RWMutex
	compactWG           sync.WaitGroup
	logger              *core.ServiceLogger
	emittingLog         atomic.Bool
	dataDir             string
	persist             bool
	maxSpans            int
	maxMetrics          int
	maxLogs             int
	retention           time.Duration
	lastExpireCheckNano int64
	closed              bool

	spans           ringBuf[*SpanRecord]
	spansByTrace    map[string]*ptrQueue[*SpanRecord]
	errorSpans      int
	spansLastTs     int64
	spansOutOfOrder bool

	metrics           ringBuf[*MetricRecord]
	metricsByName     map[string]*ptrQueue[*MetricRecord]
	metricsLastTs     int64
	metricsOutOfOrder bool

	logs           ringBuf[*LogRecord]
	logsLastTs     int64
	logsOutOfOrder bool

	tracesWAL  walStream[*SpanRecord]
	metricsWAL walStream[*MetricRecord]
	logsWAL    walStream[*LogRecord]
}

// OpenStore initializes the telemetry store with the default 7-day rolling retention
// and restores any persisted JSONL records from dataDir.
func OpenStore(dataDir string, persist bool, maxSpans, maxMetrics, maxLogs int) (*Store, error) {
	return OpenStoreWithRetention(dataDir, persist, maxSpans, maxMetrics, maxLogs, DefaultRetention)
}

// OpenStoreWithRetention initializes the telemetry store with an explicit retention duration
// (0 disables time-based expiry) and restores persisted JSONL records from dataDir.
func OpenStoreWithRetention(dataDir string, persist bool, maxSpans, maxMetrics, maxLogs int, retention time.Duration) (*Store, error) {
	if maxSpans < 100 {
		maxSpans = 100
	}
	if maxMetrics < 100 {
		maxMetrics = 100
	}
	if maxLogs < 100 {
		maxLogs = 100
	}
	if retention < 0 {
		retention = 0
	}
	st := &Store{
		dataDir:             dataDir,
		persist:             persist,
		maxSpans:            maxSpans,
		maxMetrics:          maxMetrics,
		maxLogs:             maxLogs,
		retention:           retention,
		lastExpireCheckNano: time.Now().UnixNano(),
		spans:               newRingBuf[*SpanRecord](maxSpans),
		spansByTrace:        make(map[string]*ptrQueue[*SpanRecord]),
		metrics:             newRingBuf[*MetricRecord](maxMetrics),
		metricsByName:       make(map[string]*ptrQueue[*MetricRecord]),
		logs:                newRingBuf[*LogRecord](maxLogs),
		tracesWAL:           walStream[*SpanRecord]{signal: "traces", fileName: tracesFileName},
		metricsWAL:          walStream[*MetricRecord]{signal: "metrics", fileName: metricsFileName},
		logsWAL:             walStream[*LogRecord]{signal: "logs", fileName: logsFileName},
	}
	if persist && dataDir != "" {
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			return nil, fmt.Errorf("create otlp data dir: %w", err)
		}
		if err := st.loadAll(); err != nil {
			return nil, err
		}
		if err := st.openFiles(); err != nil {
			_ = st.Close()
			return nil, err
		}
	}
	return st, nil
}

// SetLogger wires a ServiceLogger for rare OTLP maintenance events (retention, compaction).
func (s *Store) SetLogger(logger *core.ServiceLogger) {
	s.mu.Lock()
	s.logger = logger
	s.mu.Unlock()
}

func (s *Store) getLogger() *core.ServiceLogger {
	s.mu.RLock()
	l := s.logger
	s.mu.RUnlock()
	return l
}

// emitMaintenanceLog guards against re-entry when OTLP emits maintenance logs into a hub
// backed by itself, and must ONLY be called with s.mu unlocked.
func (s *Store) emitMaintenanceLog(fn func(l *core.ServiceLogger)) {
	l := s.getLogger()
	if !l.Active() {
		return
	}
	if !s.emittingLog.CompareAndSwap(false, true) {
		return
	}
	defer s.emittingLog.Store(false)
	fn(l)
}

func (s *Store) notifyRetentionExpired(expiredSpans, expiredMetrics, expiredLogs, retentionHours int) {
	total := expiredSpans + expiredMetrics + expiredLogs
	if total <= 0 {
		return
	}
	s.emitMaintenanceLog(func(l *core.ServiceLogger) {
		l.Info("retention.expired", fmt.Sprintf("expired %d telemetry records (spans=%d, metrics=%d, logs=%d)", total, expiredSpans, expiredMetrics, expiredLogs), map[string]any{
			"expired_spans":   expiredSpans,
			"expired_metrics": expiredMetrics,
			"expired_logs":    expiredLogs,
			"retention_hours": retentionHours,
		})
	})
}

func (s *Store) notifyWALCompacted(signal string, lines int, bytes int64) {
	// Skip the logs WAL itself so compacting logs.jsonl can never recursively append to logs.jsonl.
	if signal == "logs" {
		return
	}
	s.emitMaintenanceLog(func(l *core.ServiceLogger) {
		l.Info("wal.compacted", fmt.Sprintf("compacted OTLP %s WAL (%d lines, %d bytes)", signal, lines, bytes), map[string]any{
			"signal": signal,
			"lines":  lines,
			"bytes":  bytes,
		})
	})
}

// RetentionHours returns the configured rolling retention in hours (0 if disabled).
func (s *Store) RetentionHours() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.retention <= 0 {
		return 0
	}
	return int(s.retention / time.Hour)
}

// Close waits for any in-flight background WAL compactions to terminate cleanly
// and closes all open JSONL WAL files. Idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	// Wait for any in-flight async compactions to abort & remove temp files.
	s.compactWG.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for _, fp := range []**os.File{&s.tracesWAL.file, &s.metricsWAL.file, &s.logsWAL.file} {
		if *fp != nil {
			if err := (*fp).Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			*fp = nil
		}
	}
	return firstErr
}

// WaitCompaction blocks until any currently running background compactions finish.
func (s *Store) WaitCompaction() {
	s.compactWG.Wait()
}

// CompactSync waits for any in-flight async compactions and synchronously compacts
// all persisted JSONL WAL files to match the active in-memory rings.
func (s *Store) CompactSync() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	type compactedInfo struct {
		signal string
		lines  int
		bytes  int64
	}
	var events []compactedInfo

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if !waitCompactionLocked(s, &s.tracesWAL, false) {
		s.mu.Unlock()
		return nil
	}
	if err := compactStreamSyncLocked(s, &s.tracesWAL, s.spans.Snapshot()); err != nil {
		s.mu.Unlock()
		return err
	}
	events = append(events, compactedInfo{signal: s.tracesWAL.signal, lines: s.tracesWAL.lines, bytes: s.tracesWAL.bytes})

	if !waitCompactionLocked(s, &s.metricsWAL, false) {
		s.mu.Unlock()
		return nil
	}
	if err := compactStreamSyncLocked(s, &s.metricsWAL, s.metrics.Snapshot()); err != nil {
		s.mu.Unlock()
		return err
	}
	events = append(events, compactedInfo{signal: s.metricsWAL.signal, lines: s.metricsWAL.lines, bytes: s.metricsWAL.bytes})

	if !waitCompactionLocked(s, &s.logsWAL, false) {
		s.mu.Unlock()
		return nil
	}
	err := compactStreamSyncLocked(s, &s.logsWAL, s.logs.Snapshot())
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, ev := range events {
		s.notifyWALCompacted(ev.signal, ev.lines, ev.bytes)
	}
	return nil
}

func (s *Store) openFiles() error {
	var err error
	if s.tracesWAL.file == nil {
		if s.tracesWAL.file, s.tracesWAL.bytes, err = openAppendFile(filepath.Join(s.dataDir, tracesFileName)); err != nil {
			return err
		}
	}
	if s.metricsWAL.file == nil {
		if s.metricsWAL.file, s.metricsWAL.bytes, err = openAppendFile(filepath.Join(s.dataDir, metricsFileName)); err != nil {
			return err
		}
	}
	if s.logsWAL.file == nil {
		if s.logsWAL.file, s.logsWAL.bytes, err = openAppendFile(filepath.Join(s.dataDir, logsFileName)); err != nil {
			return err
		}
	}
	return nil
}

func openAppendFile(path string) (*os.File, int64, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, info.Size(), nil
}

func (s *Store) loadAll() error {
	now := time.Now()
	nowNs := now.UnixNano()
	var cutoff int64
	if s.retention > 0 {
		cutoff = now.Add(-s.retention).UnixNano()
	}

	expiredTraces := 0
	if err := s.loadJSONL(filepath.Join(s.dataDir, tracesFileName), func(line []byte) {
		var sp SpanRecord
		if err := json.Unmarshal(line, &sp); err == nil && sp.TraceID != "" {
			s.tracesWAL.lines++
			normalizeSpanTimestamp(&sp, nowNs)
			if cutoff > 0 && spanTimeNs(&sp) < cutoff {
				expiredTraces++
				return
			}
			s.addSpanMem(sp)
		}
	}); err != nil {
		return err
	}

	expiredMetrics := 0
	if err := s.loadJSONL(filepath.Join(s.dataDir, metricsFileName), func(line []byte) {
		var m MetricRecord
		if err := json.Unmarshal(line, &m); err == nil && m.Name != "" {
			s.metricsWAL.lines++
			normalizeMetricTimestamp(&m, nowNs)
			if cutoff > 0 && m.TimeUnixNano < cutoff {
				expiredMetrics++
				return
			}
			s.addMetricMem(m)
		}
	}); err != nil {
		return err
	}

	expiredLogs := 0
	if err := s.loadJSONL(filepath.Join(s.dataDir, logsFileName), func(line []byte) {
		var l LogRecord
		if err := json.Unmarshal(line, &l); err == nil {
			s.logsWAL.lines++
			normalizeLogTimestamp(&l, nowNs)
			if cutoff > 0 && logTimeNs(&l) < cutoff {
				expiredLogs++
				return
			}
			s.addLogMem(l)
		}
	}); err != nil {
		return err
	}

	if expiredTraces > 0 || s.tracesWAL.lines > s.maxSpans*2 {
		_ = compactStreamSyncLocked(s, &s.tracesWAL, s.spans.Snapshot())
	}
	if expiredMetrics > 0 || s.metricsWAL.lines > s.maxMetrics*2 {
		_ = compactStreamSyncLocked(s, &s.metricsWAL, s.metrics.Snapshot())
	}
	if expiredLogs > 0 || s.logsWAL.lines > s.maxLogs*2 {
		_ = compactStreamSyncLocked(s, &s.logsWAL, s.logs.Snapshot())
	}
	return nil
}

func (s *Store) loadJSONL(path string, fn func(line []byte)) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fn([]byte(line))
	}
	return sc.Err()
}

func normalizeSpanTimestamp(sp *SpanRecord, nowNs int64) {
	if sp.StartTimeUnixNano <= 0 {
		if sp.EndTimeUnixNano > 0 {
			sp.StartTimeUnixNano = sp.EndTimeUnixNano
		} else {
			sp.StartTimeUnixNano = nowNs
			sp.EndTimeUnixNano = nowNs
		}
	}
	if sp.EndTimeUnixNano <= 0 {
		sp.EndTimeUnixNano = sp.StartTimeUnixNano
	}
}

func normalizeMetricTimestamp(m *MetricRecord, nowNs int64) {
	if m.TimeUnixNano <= 0 {
		m.TimeUnixNano = nowNs
	}
}

func normalizeLogTimestamp(l *LogRecord, nowNs int64) {
	if l.TimeUnixNano <= 0 {
		if l.ObservedTimeUnixNano > 0 {
			l.TimeUnixNano = l.ObservedTimeUnixNano
		} else {
			l.TimeUnixNano = nowNs
		}
	}
}

func spanTimeNs(sp *SpanRecord) int64 {
	if sp.EndTimeUnixNano > sp.StartTimeUnixNano {
		return sp.EndTimeUnixNano
	}
	return sp.StartTimeUnixNano
}

func logTimeNs(l *LogRecord) int64 {
	if l.TimeUnixNano > 0 {
		return l.TimeUnixNano
	}
	return l.ObservedTimeUnixNano
}

// AppendSpans stores spans in the O(1) bounded ring and appends them to traces.jsonl when enabled.
func (s *Store) AppendSpans(spans []SpanRecord) {
	if len(spans) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	var nowNs int64
	for _, sp := range spans {
		if sp.TraceID == "" {
			continue
		}
		if sp.StartTimeUnixNano <= 0 || sp.EndTimeUnixNano <= 0 {
			if nowNs == 0 {
				nowNs = time.Now().UnixNano()
			}
			normalizeSpanTimestamp(&sp, nowNs)
		}
		ptr := s.addSpanMem(sp)
		if s.persist && s.tracesWAL.file != nil {
			if b, err := json.Marshal(ptr); err == nil {
				b = append(b, '\n')
				if n, err := s.tracesWAL.file.Write(b); err == nil {
					s.tracesWAL.bytes += int64(n)
					s.tracesWAL.lines++
				}
			}
			if s.tracesWAL.compacting {
				s.tracesWAL.delta = append(s.tracesWAL.delta, ptr)
			}
		}
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.tracesWAL.compacting && s.tracesWAL.lines > s.maxSpans*2 {
		startAsyncCompactionLocked(s, &s.tracesWAL, s.spans.Snapshot())
	}
}

func (s *Store) addSpanMem(sp SpanRecord) *SpanRecord {
	rec := sp
	ptr := &rec
	ts := spanTimeNs(ptr)
	if s.spans.Len() > 0 && ts < s.spansLastTs {
		s.spansOutOfOrder = true
	} else {
		s.spansLastTs = ts
	}

	if old, evicted := s.spans.Push(ptr); evicted {
		s.removeSpanIndexesLocked(old)
	}
	q := s.spansByTrace[rec.TraceID]
	if q == nil {
		q = &ptrQueue[*SpanRecord]{}
		s.spansByTrace[rec.TraceID] = q
	}
	q.Push(ptr)
	if rec.StatusCode == "ERROR" {
		s.errorSpans++
	}
	return ptr
}

func (s *Store) removeSpanIndexesLocked(old *SpanRecord) {
	if old == nil {
		return
	}
	if old.StatusCode == "ERROR" && s.errorSpans > 0 {
		s.errorSpans--
	}
	if q := s.spansByTrace[old.TraceID]; q != nil {
		q.Remove(old)
		if q.Len() == 0 {
			delete(s.spansByTrace, old.TraceID)
		}
	}
}

// AppendMetrics stores metric points in the O(1) bounded ring and appends them to metrics.jsonl when enabled.
func (s *Store) AppendMetrics(metrics []MetricRecord) {
	if len(metrics) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	var nowNs int64
	for _, m := range metrics {
		if m.Name == "" {
			continue
		}
		if m.TimeUnixNano <= 0 {
			if nowNs == 0 {
				nowNs = time.Now().UnixNano()
			}
			normalizeMetricTimestamp(&m, nowNs)
		}
		ptr := s.addMetricMem(m)
		if s.persist && s.metricsWAL.file != nil {
			if b, err := json.Marshal(ptr); err == nil {
				b = append(b, '\n')
				if n, err := s.metricsWAL.file.Write(b); err == nil {
					s.metricsWAL.bytes += int64(n)
					s.metricsWAL.lines++
				}
			}
			if s.metricsWAL.compacting {
				s.metricsWAL.delta = append(s.metricsWAL.delta, ptr)
			}
		}
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.metricsWAL.compacting && s.metricsWAL.lines > s.maxMetrics*2 {
		startAsyncCompactionLocked(s, &s.metricsWAL, s.metrics.Snapshot())
	}
}

func (s *Store) addMetricMem(m MetricRecord) *MetricRecord {
	rec := m
	ptr := &rec
	if s.metrics.Len() > 0 && rec.TimeUnixNano < s.metricsLastTs {
		s.metricsOutOfOrder = true
	} else {
		s.metricsLastTs = rec.TimeUnixNano
	}

	if old, evicted := s.metrics.Push(ptr); evicted {
		s.removeMetricIndexesLocked(old)
	}
	q := s.metricsByName[rec.Name]
	if q == nil {
		q = &ptrQueue[*MetricRecord]{}
		s.metricsByName[rec.Name] = q
	}
	q.Push(ptr)
	return ptr
}

func (s *Store) removeMetricIndexesLocked(old *MetricRecord) {
	if old == nil {
		return
	}
	if q := s.metricsByName[old.Name]; q != nil {
		q.Remove(old)
		if q.Len() == 0 {
			delete(s.metricsByName, old.Name)
		}
	}
}

// AppendLogs stores log records in the O(1) bounded ring and appends them to logs.jsonl when enabled.
func (s *Store) AppendLogs(logs []LogRecord) {
	if len(logs) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	var nowNs int64
	for _, l := range logs {
		if l.TimeUnixNano <= 0 {
			if nowNs == 0 {
				nowNs = time.Now().UnixNano()
			}
			normalizeLogTimestamp(&l, nowNs)
		}
		ptr := s.addLogMem(l)
		if s.persist && s.logsWAL.file != nil {
			if b, err := json.Marshal(ptr); err == nil {
				b = append(b, '\n')
				if n, err := s.logsWAL.file.Write(b); err == nil {
					s.logsWAL.bytes += int64(n)
					s.logsWAL.lines++
				}
			}
			if s.logsWAL.compacting {
				s.logsWAL.delta = append(s.logsWAL.delta, ptr)
			}
		}
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.logsWAL.compacting && s.logsWAL.lines > s.maxLogs*2 {
		startAsyncCompactionLocked(s, &s.logsWAL, s.logs.Snapshot())
	}
}

func (s *Store) addLogMem(l LogRecord) *LogRecord {
	rec := l
	ptr := &rec
	ts := logTimeNs(ptr)
	if s.logs.Len() > 0 && ts < s.logsLastTs {
		s.logsOutOfOrder = true
	} else {
		s.logsLastTs = ts
	}
	s.logs.Push(ptr)
	return ptr
}

// ExpireBefore evicts all spans, metrics, and logs older than cutoffUnixNano and triggers
// background WAL compaction when expired lines exceed active counts meaningfully.
func (s *Store) ExpireBefore(cutoffUnixNano int64) (expiredSpans, expiredMetrics, expiredLogs int) {
	if cutoffUnixNano <= 0 {
		return 0, 0, 0
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, 0, 0
	}
	expiredSpans, expiredMetrics, expiredLogs = s.expireBeforeLocked(cutoffUnixNano, true)
	retHours := 0
	if s.retention > 0 {
		retHours = int(s.retention / time.Hour)
	}
	s.mu.Unlock()

	if expiredSpans+expiredMetrics+expiredLogs > 0 {
		s.notifyRetentionExpired(expiredSpans, expiredMetrics, expiredLogs, retHours)
	}
	return expiredSpans, expiredMetrics, expiredLogs
}

// ExpireNow evicts records older than now - retention (no-op when retention is disabled).
func (s *Store) ExpireNow() (expiredSpans, expiredMetrics, expiredLogs int) {
	s.mu.Lock()
	if s.closed || s.retention <= 0 {
		s.mu.Unlock()
		return 0, 0, 0
	}
	nowNs := time.Now().UnixNano()
	s.lastExpireCheckNano = nowNs
	cutoff := nowNs - int64(s.retention)
	if cutoff <= 0 {
		s.mu.Unlock()
		return 0, 0, 0
	}
	expiredSpans, expiredMetrics, expiredLogs = s.expireBeforeLocked(cutoff, true)
	retHours := int(s.retention / time.Hour)
	s.mu.Unlock()

	if expiredSpans+expiredMetrics+expiredLogs > 0 {
		s.notifyRetentionExpired(expiredSpans, expiredMetrics, expiredLogs, retHours)
	}
	return expiredSpans, expiredMetrics, expiredLogs
}

func (s *Store) maybeExpireLocked(nowNs int64) {
	if s.retention <= 0 {
		return
	}
	if nowNs == 0 {
		nowNs = time.Now().UnixNano()
	}
	if nowNs-s.lastExpireCheckNano < int64(expireCheckInterval) {
		return
	}
	s.lastExpireCheckNano = nowNs
	cutoff := nowNs - int64(s.retention)
	if cutoff <= 0 {
		return
	}
	s.expireBeforeLocked(cutoff, true)
}

func (s *Store) expireBeforeLocked(cutoffUnixNano int64, triggerCompact bool) (expiredSpans, expiredMetrics, expiredLogs int) {
	// Spans: O(expired) front pop fast-path, plus safe out-of-order compact when needed.
	for s.spans.Len() > 0 && spanTimeNs(s.spans.At(0)) < cutoffUnixNano {
		old, _ := s.spans.PopFront()
		s.removeSpanIndexesLocked(old)
		expiredSpans++
	}
	if s.spansOutOfOrder && s.spans.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.spans.Compact(func(sp *SpanRecord) bool {
			ts := spanTimeNs(sp)
			if ts < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && ts < prevTs {
				stillOOO = true
			}
			prevTs = ts
			return true
		}, func(old *SpanRecord) {
			s.removeSpanIndexesLocked(old)
		})
		expiredSpans += removed
		s.spansOutOfOrder = stillOOO
		if s.spans.Len() > 0 {
			s.spansLastTs = spanTimeNs(s.spans.At(s.spans.Len() - 1))
		}
	}
	if s.spans.Len() == 0 {
		s.spansOutOfOrder = false
		s.spansLastTs = 0
	}

	// Metrics
	for s.metrics.Len() > 0 && s.metrics.At(0).TimeUnixNano < cutoffUnixNano {
		old, _ := s.metrics.PopFront()
		s.removeMetricIndexesLocked(old)
		expiredMetrics++
	}
	if s.metricsOutOfOrder && s.metrics.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.metrics.Compact(func(m *MetricRecord) bool {
			if m.TimeUnixNano < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && m.TimeUnixNano < prevTs {
				stillOOO = true
			}
			prevTs = m.TimeUnixNano
			return true
		}, func(old *MetricRecord) {
			s.removeMetricIndexesLocked(old)
		})
		expiredMetrics += removed
		s.metricsOutOfOrder = stillOOO
		if s.metrics.Len() > 0 {
			s.metricsLastTs = s.metrics.At(s.metrics.Len() - 1).TimeUnixNano
		}
	}
	if s.metrics.Len() == 0 {
		s.metricsOutOfOrder = false
		s.metricsLastTs = 0
	}

	// Logs
	for s.logs.Len() > 0 && logTimeNs(s.logs.At(0)) < cutoffUnixNano {
		_, _ = s.logs.PopFront()
		expiredLogs++
	}
	if s.logsOutOfOrder && s.logs.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.logs.Compact(func(l *LogRecord) bool {
			ts := logTimeNs(l)
			if ts < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && ts < prevTs {
				stillOOO = true
			}
			prevTs = ts
			return true
		}, nil)
		expiredLogs += removed
		s.logsOutOfOrder = stillOOO
		if s.logs.Len() > 0 {
			s.logsLastTs = logTimeNs(s.logs.At(s.logs.Len() - 1))
		}
	}
	if s.logs.Len() == 0 {
		s.logsOutOfOrder = false
		s.logsLastTs = 0
	}

	if triggerCompact && s.persist && !s.closed {
		if expiredSpans > 0 && !s.tracesWAL.compacting && shouldCompactAfterExpiry(s.tracesWAL.lines, s.spans.Len()) {
			startAsyncCompactionLocked(s, &s.tracesWAL, s.spans.Snapshot())
		}
		if expiredMetrics > 0 && !s.metricsWAL.compacting && shouldCompactAfterExpiry(s.metricsWAL.lines, s.metrics.Len()) {
			startAsyncCompactionLocked(s, &s.metricsWAL, s.metrics.Snapshot())
		}
		if expiredLogs > 0 && !s.logsWAL.compacting && shouldCompactAfterExpiry(s.logsWAL.lines, s.logs.Len()) {
			startAsyncCompactionLocked(s, &s.logsWAL, s.logs.Snapshot())
		}
	}
	return expiredSpans, expiredMetrics, expiredLogs
}

func shouldCompactAfterExpiry(lines, active int) bool {
	if lines <= active {
		return false
	}
	return active == 0 || lines > active+active/2 || lines > active+500
}

// --- Lock-Minimized Snapshot + Delta WAL Compaction ---

func startAsyncCompactionLocked[T any](s *Store, w *walStream[T], snapshot []T) bool {
	if !s.persist || s.dataDir == "" || s.closed || w.compacting {
		return false
	}
	w.compacting = true
	w.delta = nil
	done := make(chan struct{})
	w.compactDone = done
	gen := w.compactGen
	s.compactWG.Add(1)
	go runAsyncCompaction(s, w, snapshot, gen, done)
	return true
}

func runAsyncCompaction[T any](s *Store, w *walStream[T], snapshot []T, gen uint64, done chan struct{}) {
	defer s.compactWG.Done()
	defer close(done)

	path := filepath.Join(s.dataDir, w.fileName)
	tmp := path + ".tmp"

	clearCompacting := func() {
		s.mu.Lock()
		w.compacting = false
		w.delta = nil
		s.mu.Unlock()
	}

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		clearCompacting()
		return
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	totalLines := 0
	var totalBytes int64

	writeBatch := func(recs []T) error {
		for _, rec := range recs {
			b, err := json.Marshal(rec)
			if err != nil {
				continue
			}
			b = append(b, '\n')
			n, err := bw.Write(b)
			if err != nil {
				return err
			}
			totalBytes += int64(n)
			totalLines++
		}
		return nil
	}

	// Phase 1 (unlocked): serialize full ring snapshot to temp file.
	if err := writeBatch(snapshot); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		clearCompacting()
		return
	}

	// Phase 2: converge on concurrent delta writes with unlocked passes when large.
	const maxUnlockedRounds = 4
	const smallDeltaThreshold = 64
	for round := 0; round < maxUnlockedRounds; round++ {
		s.mu.Lock()
		if s.closed || w.compactGen != gen {
			s.mu.Unlock()
			_ = f.Close()
			_ = os.Remove(tmp)
			clearCompacting()
			return
		}
		if len(w.delta) <= smallDeltaThreshold {
			ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, writeBatch)
			lines, nbytes := w.lines, w.bytes
			s.mu.Unlock()
			if ok {
				s.notifyWALCompacted(w.signal, lines, nbytes)
			}
			return
		}
		batch := w.delta
		w.delta = nil
		s.mu.Unlock()

		if err := writeBatch(batch); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			clearCompacting()
			return
		}
	}

	// Final convergence pass under lock to guarantee termination and zero lost writes.
	s.mu.Lock()
	if s.closed || w.compactGen != gen {
		s.mu.Unlock()
		_ = f.Close()
		_ = os.Remove(tmp)
		clearCompacting()
		return
	}
	ok := finalizeCompactionLocked(w, path, tmp, f, bw, &totalLines, &totalBytes, writeBatch)
	lines, nbytes := w.lines, w.bytes
	s.mu.Unlock()
	if ok {
		s.notifyWALCompacted(w.signal, lines, nbytes)
	}
}

func finalizeCompactionLocked[T any](
	w *walStream[T],
	path, tmp string,
	f *os.File,
	bw *bufio.Writer,
	totalLines *int,
	totalBytes *int64,
	writeBatch func([]T) error,
) bool {
	delta := w.delta
	w.delta = nil
	if len(delta) > 0 {
		if err := writeBatch(delta); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			w.compacting = false
			return false
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		w.compacting = false
		return false
	}
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		if nf, sz, rerr := openAppendFile(path); rerr == nil {
			w.file = nf
			w.bytes = sz
		}
		w.compacting = false
		return false
	}
	if nf, sz, err := openAppendFile(path); err == nil {
		w.file = nf
		w.bytes = sz
		w.lines = *totalLines
	} else {
		w.bytes = *totalBytes
		w.lines = *totalLines
	}
	w.compacting = false
	return true
}

// waitCompactionLocked releases s.mu while waiting for an in-flight compaction on w
// to complete, then re-acquires s.mu. When abort is true, it bumps compactGen on every
// iteration so any newly launched compaction aborts immediately. Returns false if the
// store was closed while waiting.
func waitCompactionLocked[T any](s *Store, w *walStream[T], abort bool) bool {
	for w.compacting {
		if abort {
			w.compactGen++
		}
		done := w.compactDone
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		s.mu.Lock()
		if s.closed {
			return false
		}
	}
	return true
}

func compactStreamSyncLocked[T any](s *Store, w *walStream[T], snapshot []T) error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, w.fileName)
	hadOpenFile := w.file != nil
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	lines, bytesWritten, err := writeAtomicJSONL(path, len(snapshot), func(i int) any { return snapshot[i] })
	if err != nil {
		if hadOpenFile {
			if nf, sz, rerr := openAppendFile(path); rerr == nil {
				w.file = nf
				w.bytes = sz
			}
		}
		return err
	}
	w.lines = lines
	w.bytes = bytesWritten
	f, sz, err := openAppendFile(path)
	if err == nil {
		w.file = f
		w.bytes = sz
	}
	return err
}

func writeAtomicJSONL(path string, count int, at func(int) any) (int, int64, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, 0, err
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	lines := 0
	var totalBytes int64
	for i := 0; i < count; i++ {
		b, err := json.Marshal(at(i))
		if err != nil {
			continue
		}
		b = append(b, '\n')
		n, err := bw.Write(b)
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return 0, 0, err
		}
		totalBytes += int64(n)
		lines++
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return 0, 0, err
	}
	return lines, totalBytes, nil
}

// Clear removes stored records for the requested signal ("all", "traces", "metrics", or "logs")
// and atomically compacts the backing JSONL files.
func (s *Store) Clear(signal string) error {
	sig := strings.ToLower(strings.TrimSpace(signal))
	if sig == "" {
		sig = "all"
	}
	switch sig {
	case "all", "traces", "metrics", "logs":
	default:
		return fmt.Errorf("unknown signal %q (expected all, traces, metrics, or logs)", signal)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}

	if sig == "all" || sig == "traces" {
		s.tracesWAL.compactGen++
		if !waitCompactionLocked(s, &s.tracesWAL, true) {
			return nil
		}
		s.spans.Clear()
		s.spansByTrace = make(map[string]*ptrQueue[*SpanRecord])
		s.errorSpans = 0
		s.spansLastTs = 0
		s.spansOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.tracesWAL, nil); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "metrics" {
		s.metricsWAL.compactGen++
		if !waitCompactionLocked(s, &s.metricsWAL, true) {
			return nil
		}
		s.metrics.Clear()
		s.metricsByName = make(map[string]*ptrQueue[*MetricRecord])
		s.metricsLastTs = 0
		s.metricsOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.metricsWAL, nil); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "logs" {
		s.logsWAL.compactGen++
		if !waitCompactionLocked(s, &s.logsWAL, true) {
			return nil
		}
		s.logs.Clear()
		s.logsLastTs = 0
		s.logsOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.logsWAL, nil); err != nil {
			return err
		}
	}
	return nil
}

// Counts returns current counts of spans, traces, metrics, and logs.
func (s *Store) Counts() (spans, traces, metrics, logs int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.spans.Len(), len(s.spansByTrace), s.metrics.Len(), s.logs.Len()
}

// StorageBytes returns total bytes persisted in JSONL files.
func (s *Store) StorageBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tracesWAL.bytes + s.metricsWAL.bytes + s.logsWAL.bytes
}

// Summary returns high-level telemetry statistics.
func (s *Store) Summary(selfMonitor bool, scrapeIntervalSec int) SummaryResult {
	s.mu.RLock()
	defer s.mu.RUnlock()

	services := s.discoveredServicesLocked()
	seriesSet := make(map[string]struct{}, len(s.metricsByName))
	for i := 0; i < s.metrics.Len(); i++ {
		m := s.metrics.At(i)
		seriesSet[m.Service+"\x00"+m.Name] = struct{}{}
	}
	retHours := 0
	if s.retention > 0 {
		retHours = int(s.retention / time.Hour)
	}
	return SummaryResult{
		Spans:             s.spans.Len(),
		Traces:            len(s.spansByTrace),
		Metrics:           s.metrics.Len(),
		MetricSeries:      len(seriesSet),
		Logs:              s.logs.Len(),
		ErrorSpans:        s.errorSpans,
		Services:          services,
		SelfMonitor:       selfMonitor,
		ScrapeIntervalSec: scrapeIntervalSec,
		RetentionHours:    retHours,
		Persist:           s.persist,
		StorageBytes:      s.tracesWAL.bytes + s.metricsWAL.bytes + s.logsWAL.bytes,
	}
}

func (s *Store) discoveredServicesLocked() []string {
	set := make(map[string]struct{})
	for i := 0; i < s.spans.Len(); i++ {
		if svc := s.spans.At(i).Service; svc != "" {
			set[svc] = struct{}{}
		}
	}
	for i := 0; i < s.metrics.Len(); i++ {
		if svc := s.metrics.At(i).Service; svc != "" {
			set[svc] = struct{}{}
		}
	}
	for i := 0; i < s.logs.Len(); i++ {
		if svc := s.logs.At(i).Service; svc != "" {
			set[svc] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for svc := range set {
		out = append(out, svc)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i] == "midbox" {
			return true
		}
		if out[j] == "midbox" {
			return false
		}
		return out[i] < out[j]
	})
	return out
}

// parseTimeWindow parses shorthand duration windows ("15m", "1h", "6h", "24h", "7d",
// "30m", "48h", "3d", "all", ""). Returns 0 for "all" / "".
func parseTimeWindow(raw string) (time.Duration, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || s == "all" {
		return 0, nil
	}
	if strings.HasSuffix(s, "d") {
		numStr := strings.TrimSpace(s[:len(s)-1])
		if numStr == "" {
			return 0, fmt.Errorf("invalid time window %q (expected e.g. 15m, 1h, 6h, 24h, 7d, all)", raw)
		}
		const maxWindowDays = 36500 // 100 years, safely below time.Duration int64 max (~106,751d)
		days, err := strconv.ParseFloat(numStr, 64)
		if err != nil || math.IsNaN(days) || math.IsInf(days, 0) || days < 0 || days > maxWindowDays {
			return 0, fmt.Errorf("invalid time window %q (expected e.g. 15m, 1h, 6h, 24h, 7d, all)", raw)
		}
		return time.Duration(days * float64(24*time.Hour)), nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("invalid time window %q (expected e.g. 15m, 1h, 6h, 24h, 7d, all)", raw)
	}
	return d, nil
}

// QueryTraces groups spans into traces and applies service, status, search, time-window, and limit filters.
func (s *Store) QueryTraces(service, status, q string, limit int, sinceNs int64) TracesResult {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	service = strings.TrimSpace(service)
	status = strings.ToLower(strings.TrimSpace(status))
	qLower := strings.ToLower(strings.TrimSpace(q))

	s.mu.RLock()
	defer s.mu.RUnlock()

	all := make([]TraceSummary, 0, len(s.spansByTrace))
	for traceID, qSpans := range s.spansByTrace {
		spans := qSpans.Items()
		if len(spans) == 0 {
			continue
		}
		summary, matches := buildTraceSummary(traceID, spans, service, status, qLower)
		if !matches {
			continue
		}
		if sinceNs > 0 && summary.EndTimeUnixNano < sinceNs && summary.StartTimeUnixNano < sinceNs {
			continue
		}
		all = append(all, summary)
	}

	sort.Slice(all, func(i, j int) bool {
		if all[i].StartTimeUnixNano != all[j].StartTimeUnixNano {
			return all[i].StartTimeUnixNano > all[j].StartTimeUnixNano
		}
		return all[i].TraceID > all[j].TraceID
	})

	total := len(all)
	if len(all) > limit {
		all = all[:limit]
	}
	return TracesResult{
		Total:    total,
		Services: s.discoveredServicesLocked(),
		Traces:   all,
	}
}

func buildTraceSummary(traceID string, spans []*SpanRecord, filterService, filterStatus, qLower string) (TraceSummary, bool) {
	var minStart, maxEnd int64
	var root *SpanRecord
	errCount := 0
	svcSet := make(map[string]struct{})
	hasFilterSvc := filterService == ""
	matchesQ := qLower == "" || strings.Contains(strings.ToLower(traceID), qLower)

	for i, sp := range spans {
		if i == 0 || sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if i == 0 || sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
		if sp.StatusCode == "ERROR" {
			errCount++
		}
		if sp.Service != "" {
			svcSet[sp.Service] = struct{}{}
			if sp.Service == filterService {
				hasFilterSvc = true
			}
		}
		if sp.ParentSpanID == "" {
			if root == nil || sp.StartTimeUnixNano < root.StartTimeUnixNano {
				root = sp
			}
		}
		if !matchesQ {
			if strings.Contains(strings.ToLower(sp.Name), qLower) ||
				strings.Contains(strings.ToLower(sp.Service), qLower) ||
				strings.Contains(strings.ToLower(sp.StatusMessage), qLower) ||
				attrsMatchQuery(sp.Attributes, qLower) {
				matchesQ = true
			}
		}
	}
	if root == nil {
		// Fall back to earliest span when root span was evicted or absent.
		root = spans[0]
		for _, sp := range spans[1:] {
			if sp.StartTimeUnixNano < root.StartTimeUnixNano {
				root = sp
			}
		}
	}

	if !hasFilterSvc || !matchesQ {
		return TraceSummary{}, false
	}
	hasErr := errCount > 0
	if filterStatus == "error" && !hasErr {
		return TraceSummary{}, false
	}
	if filterStatus == "ok" && hasErr {
		return TraceSummary{}, false
	}

	svcs := make([]string, 0, len(svcSet))
	for svc := range svcSet {
		svcs = append(svcs, svc)
	}
	sort.Strings(svcs)

	durMs := 0.0
	if maxEnd >= minStart {
		durMs = float64(maxEnd-minStart) / 1e6
	}
	st := "OK"
	if hasErr {
		st = "ERROR"
	}
	return TraceSummary{
		TraceID:           traceID,
		Service:           root.Service,
		Services:          svcs,
		RootSpan:          root.Name,
		StartTimeUnixNano: minStart,
		EndTimeUnixNano:   maxEnd,
		DurationMs:        durMs,
		SpanCount:         len(spans),
		ErrorCount:        errCount,
		HasError:          hasErr,
		Status:            st,
	}, true
}

// GetTrace returns the complete ordered waterfall spans for a single trace ID.
func (s *Store) GetTrace(traceID string) (*TraceDetail, bool) {
	traceID = strings.ToLower(strings.TrimSpace(traceID))
	if traceID == "" {
		return nil, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	raw := s.spansByTrace[traceID].Items()
	if len(raw) == 0 {
		return nil, false
	}

	copied := make([]SpanRecord, len(raw))
	byID := make(map[string]int, len(raw))
	svcSet := make(map[string]struct{})
	var minStart, maxEnd int64
	hasErr := false

	for i, sp := range raw {
		copied[i] = *sp
		byID[sp.SpanID] = i
		if i == 0 || sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if i == 0 || sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
		if sp.StatusCode == "ERROR" {
			hasErr = true
		}
		if sp.Service != "" {
			svcSet[sp.Service] = struct{}{}
		}
	}

	// Build parent -> children adjacency list ordered by StartTimeUnixNano.
	children := make(map[string][]int)
	var roots []int
	for i, sp := range copied {
		if sp.ParentSpanID == "" {
			roots = append(roots, i)
		} else if _, exists := byID[sp.ParentSpanID]; exists && sp.ParentSpanID != sp.SpanID {
			children[sp.ParentSpanID] = append(children[sp.ParentSpanID], i)
		} else {
			roots = append(roots, i)
		}
	}
	sortIndices := func(idxs []int) {
		sort.Slice(idxs, func(a, b int) bool {
			if copied[idxs[a]].StartTimeUnixNano != copied[idxs[b]].StartTimeUnixNano {
				return copied[idxs[a]].StartTimeUnixNano < copied[idxs[b]].StartTimeUnixNano
			}
			return copied[idxs[a]].SpanID < copied[idxs[b]].SpanID
		})
	}
	sortIndices(roots)
	for k := range children {
		sortIndices(children[k])
	}

	ordered := make([]WaterfallSpan, 0, len(copied))
	visited := make([]bool, len(copied))
	var dfs func(idx, depth int)
	dfs = func(idx, depth int) {
		if visited[idx] {
			return
		}
		visited[idx] = true
		ordered = append(ordered, WaterfallSpan{
			SpanRecord: copied[idx],
			Depth:      depth,
		})
		for _, childIdx := range children[copied[idx].SpanID] {
			dfs(childIdx, depth+1)
		}
	}
	for _, rIdx := range roots {
		dfs(rIdx, 0)
	}
	for i := range copied {
		if !visited[i] {
			dfs(i, 0)
		}
	}

	svcs := make([]string, 0, len(svcSet))
	for svc := range svcSet {
		svcs = append(svcs, svc)
	}
	sort.Strings(svcs)

	rootName := ordered[0].Name
	rootSvc := ordered[0].Service
	durMs := 0.0
	if maxEnd >= minStart {
		durMs = float64(maxEnd-minStart) / 1e6
	}

	return &TraceDetail{
		TraceID:           traceID,
		Service:           rootSvc,
		Services:          svcs,
		RootSpan:          rootName,
		StartTimeUnixNano: minStart,
		EndTimeUnixNano:   maxEnd,
		DurationMs:        durMs,
		SpanCount:         len(ordered),
		HasError:          hasErr,
		Spans:             ordered,
	}, true
}

// QueryMetrics either lists the metric series catalog (when name is empty)
// or returns chronological time-series points for a specific metric name,
// optionally filtered by sinceNs.
func (s *Store) QueryMetrics(name, service, q string, limit int, sinceNs int64) MetricsResult {
	name = strings.TrimSpace(name)
	service = strings.TrimSpace(service)
	qLower := strings.ToLower(strings.TrimSpace(q))

	s.mu.RLock()
	defer s.mu.RUnlock()

	services := s.discoveredServicesLocked()

	if name != "" {
		if limit <= 0 {
			limit = 500
		}
		if limit > 5000 {
			limit = 5000
		}
		list := s.metricsByName[name].Items()
		pts := make([]MetricRecord, 0, len(list))
		for _, m := range list {
			if sinceNs > 0 && m.TimeUnixNano < sinceNs {
				continue
			}
			if service != "" && m.Service != service {
				continue
			}
			pts = append(pts, *m)
		}
		sort.Slice(pts, func(i, j int) bool {
			if pts[i].TimeUnixNano != pts[j].TimeUnixNano {
				return pts[i].TimeUnixNano < pts[j].TimeUnixNano
			}
			return metricAttrSignature(pts[i].Attributes) < metricAttrSignature(pts[j].Attributes)
		})
		total := len(pts)
		if len(pts) > limit {
			pts = pts[len(pts)-limit:]
		}
		var meta *MetricSeriesSummary
		if len(pts) > 0 {
			sm := summarizeMetricPoints(pts)
			meta = &sm
		}
		return MetricsResult{
			Total:    total,
			Services: services,
			Metric:   meta,
			Points:   pts,
		}
	}

	// Catalog mode: group by (service, name).
	type seriesKey struct {
		service string
		name    string
	}
	grouped := make(map[seriesKey][]MetricRecord)
	for i := 0; i < s.metrics.Len(); i++ {
		m := s.metrics.At(i)
		if sinceNs > 0 && m.TimeUnixNano < sinceNs {
			continue
		}
		if service != "" && m.Service != service {
			continue
		}
		if qLower != "" &&
			!strings.Contains(strings.ToLower(m.Name), qLower) &&
			!strings.Contains(strings.ToLower(m.Service), qLower) &&
			!strings.Contains(strings.ToLower(m.Description), qLower) {
			continue
		}
		k := seriesKey{service: m.Service, name: m.Name}
		grouped[k] = append(grouped[k], *m)
	}

	series := make([]MetricSeriesSummary, 0, len(grouped))
	for _, pts := range grouped {
		series = append(series, summarizeMetricPoints(pts))
	}
	sort.Slice(series, func(i, j int) bool {
		if series[i].SelfMonitor != series[j].SelfMonitor {
			return series[i].SelfMonitor
		}
		if series[i].Service != series[j].Service {
			return series[i].Service < series[j].Service
		}
		return series[i].Name < series[j].Name
	})

	total := len(series)
	if limit > 0 && len(series) > limit {
		series = series[:limit]
	}
	return MetricsResult{
		Total:    total,
		Services: services,
		Series:   series,
	}
}

func metricAttrSignature(attrs map[string]any) string {
	if len(attrs) == 0 {
		return ""
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\x1f')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(fmt.Sprint(attrs[k]))
	}
	return b.String()
}

func summarizeMetricPoints(pts []MetricRecord) MetricSeriesSummary {
	latest := pts[0]
	minVal := pts[0].Value
	maxVal := pts[0].Value
	sum := 0.0
	seriesSet := make(map[string]struct{})
	for _, p := range pts {
		seriesSet[metricAttrSignature(p.Attributes)] = struct{}{}
		if p.TimeUnixNano > latest.TimeUnixNano ||
			(p.TimeUnixNano == latest.TimeUnixNano && metricAttrSignature(p.Attributes) < metricAttrSignature(latest.Attributes)) {
			latest = p
		}
		if p.Value < minVal {
			minVal = p.Value
		}
		if p.Value > maxVal {
			maxVal = p.Value
		}
		sum += p.Value
	}
	return MetricSeriesSummary{
		Name:               latest.Name,
		Service:            latest.Service,
		Type:               latest.Type,
		Unit:               latest.Unit,
		Description:        latest.Description,
		LatestValue:        latest.Value,
		LatestTimeUnixNano: latest.TimeUnixNano,
		MinValue:           minVal,
		MaxValue:           maxVal,
		AvgValue:           sum / float64(len(pts)),
		PointCount:         len(pts),
		SeriesCount:        len(seriesSet),
		SelfMonitor:        strings.HasPrefix(latest.Name, "midbox."),
	}
}

// QueryLogs filters stored logs by service, component, severity, trace_id, text search, and sinceNs, returning newest first.
func (s *Store) QueryLogs(service, component, severity, traceID, q string, limit int, sinceNs int64) LogsResult {
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	service = strings.TrimSpace(service)
	component = strings.TrimSpace(component)
	severity = strings.ToUpper(strings.TrimSpace(severity))
	traceID = strings.ToLower(strings.TrimSpace(traceID))
	qLower := strings.ToLower(strings.TrimSpace(q))

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]LogRecord, 0, min(s.logs.Len(), limit))
	total := 0
	for i := s.logs.Len() - 1; i >= 0; i-- {
		l := s.logs.At(i)
		if sinceNs > 0 && logTimeNs(l) < sinceNs {
			if !s.logsOutOfOrder {
				break
			}
			continue
		}
		if service != "" && l.Service != service {
			continue
		}
		if component != "" && !logMatchesComponent(l, component) {
			continue
		}
		if severity != "" && severity != "ALL" && strings.ToUpper(l.SeverityText) != severity {
			continue
		}
		if traceID != "" && l.TraceID != traceID {
			continue
		}
		if qLower != "" {
			if !strings.Contains(strings.ToLower(l.Body), qLower) &&
				!strings.Contains(strings.ToLower(l.Service), qLower) &&
				!strings.Contains(strings.ToLower(l.ScopeName), qLower) &&
				!strings.Contains(strings.ToLower(l.TraceID), qLower) &&
				!attrsMatchQuery(l.Attributes, qLower) {
				continue
			}
		}
		total++
		if len(out) < limit {
			out = append(out, *l)
		}
	}

	return LogsResult{
		Total:      total,
		Services:   s.discoveredServicesLocked(),
		Components: s.discoveredLogComponentsLocked(),
		Logs:       out,
	}
}

func logComponent(l *LogRecord) string {
	if l == nil {
		return ""
	}
	for _, key := range []string{"midbox.service", "component", "subsystem"} {
		if v := attrString(l.Attributes, key); v != "" {
			return v
		}
	}
	return strings.TrimSpace(l.ScopeName)
}

func logMatchesComponent(l *LogRecord, component string) bool {
	if component == "" {
		return true
	}
	if l == nil {
		return false
	}
	for _, key := range []string{"midbox.service", "component", "subsystem"} {
		if v := attrString(l.Attributes, key); v != "" && strings.EqualFold(v, component) {
			return true
		}
	}
	return strings.EqualFold(strings.TrimSpace(l.ScopeName), component)
}

func (s *Store) discoveredLogComponentsLocked() []string {
	seen := make(map[string]string)
	for i := 0; i < s.logs.Len(); i++ {
		c := logComponent(s.logs.At(i))
		if c == "" {
			continue
		}
		key := strings.ToLower(c)
		if _, exists := seen[key]; !exists {
			seen[key] = c
		}
	}
	out := make([]string, 0, len(seen))
	for _, v := range seen {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		li, lj := strings.ToLower(out[i]), strings.ToLower(out[j])
		if li != lj {
			return li < lj
		}
		return out[i] < out[j]
	})
	return out
}

func attrsMatchQuery(attrs map[string]any, qLower string) bool {
	for k, v := range attrs {
		if strings.Contains(strings.ToLower(k), qLower) ||
			strings.Contains(strings.ToLower(fmt.Sprint(v)), qLower) {
			return true
		}
	}
	return false
}

// QuerySelfDashboard aggregates all MidBox self-monitoring signals (process metrics,
// per-service metric series, recent midbox traces, recent midbox logs, and totals) in one pass,
// consistently filtered by sinceNs when > 0.
func (s *Store) QuerySelfDashboard(selfMonitor bool, scrapeIntervalSec int, otlpAddr, projectFilter, window string, limit, recentLimit int, sinceNs int64) SelfDashboardResult {
	if limit <= 0 {
		limit = 120
	}
	if limit > 2000 {
		limit = 2000
	}
	if recentLimit <= 0 {
		recentLimit = 15
	}
	if recentLimit > 200 {
		recentLimit = 200
	}
	projectFilter = strings.TrimSpace(projectFilter)
	if window == "" {
		window = "all"
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	retHours := 0
	if s.retention > 0 {
		retHours = int(s.retention / time.Hour)
	}

	processDefs := []struct {
		name string
		unit string
	}{
		{name: "midbox.process.memory_mb", unit: "MB"},
		{name: "midbox.process.goroutines", unit: "1"},
		{name: "midbox.services.running", unit: "1"},
	}

	process := make(map[string]SelfDashboardSeries, len(processDefs))
	for _, def := range processDefs {
		raw := s.metricsByName[def.name].Items()
		pts := make([]SelfDashboardPoint, 0, len(raw))
		unit := def.unit
		for _, m := range raw {
			if m.Service != "midbox" {
				continue
			}
			if m.Unit != "" {
				unit = m.Unit
			}
			if sinceNs > 0 && m.TimeUnixNano < sinceNs {
				continue
			}
			pts = append(pts, SelfDashboardPoint{
				TimestampNs: m.TimeUnixNano,
				Value:       m.Value,
			})
		}
		sort.Slice(pts, func(i, j int) bool {
			return pts[i].TimestampNs < pts[j].TimestampNs
		})
		if len(pts) > limit {
			pts = pts[len(pts)-limit:]
		}
		series := SelfDashboardSeries{
			Name:   def.name,
			Unit:   unit,
			Points: pts,
		}
		if len(pts) > 0 {
			minV, maxV := pts[0].Value, pts[0].Value
			for _, p := range pts[1:] {
				if p.Value < minV {
					minV = p.Value
				}
				if p.Value > maxV {
					maxV = p.Value
				}
			}
			series.Latest = pts[len(pts)-1].Value
			series.Min = minV
			series.Max = maxV
		}
		process[def.name] = series
	}

	serviceMetricMap := []struct {
		metricName string
		fieldKey   string
	}{
		{metricName: "midbox.service.ops_per_sec", fieldKey: "ops_per_sec"},
		{metricName: "midbox.service.ops_total", fieldKey: "ops_total"},
		{metricName: "midbox.service.connections", fieldKey: "connections"},
		{metricName: "midbox.service.errors_total", fieldKey: "errors_total"},
		{metricName: "midbox.service.storage_bytes", fieldKey: "storage_bytes"},
		{metricName: "midbox.service.items", fieldKey: "items"},
	}

	type svcKey struct {
		project string
		service string
	}
	svcBuckets := make(map[svcKey]map[string][]SelfDashboardPoint)

	for _, sm := range serviceMetricMap {
		raw := s.metricsByName[sm.metricName].Items()
		for _, m := range raw {
			if m.Service != "midbox" {
				continue
			}
			svcName := attrString(m.Attributes, "midbox.service")
			if svcName == "" {
				continue
			}
			projName := attrString(m.Attributes, "midbox.project")
			if projectFilter != "" && projName != projectFilter {
				continue
			}
			k := svcKey{project: projName, service: svcName}
			seriesByField, exists := svcBuckets[k]
			if !exists {
				seriesByField = make(map[string][]SelfDashboardPoint, len(serviceMetricMap))
				svcBuckets[k] = seriesByField
			}
			if sinceNs > 0 && m.TimeUnixNano < sinceNs {
				continue
			}
			seriesByField[sm.fieldKey] = append(seriesByField[sm.fieldKey], SelfDashboardPoint{
				TimestampNs: m.TimeUnixNano,
				Value:       m.Value,
			})
		}
	}

	services := make([]SelfDashboardService, 0, len(svcBuckets))
	var totals SelfDashboardTotals
	for k, seriesByField := range svcBuckets {
		entry := SelfDashboardService{
			Service: k.service,
			Project: k.project,
			Series:  make(map[string][]SelfDashboardPoint, len(serviceMetricMap)),
		}
		for _, sm := range serviceMetricMap {
			pts := seriesByField[sm.fieldKey]
			if len(pts) == 0 {
				entry.Series[sm.fieldKey] = []SelfDashboardPoint{}
				continue
			}
			sort.Slice(pts, func(i, j int) bool {
				return pts[i].TimestampNs < pts[j].TimestampNs
			})
			if len(pts) > limit {
				pts = pts[len(pts)-limit:]
			}
			entry.Series[sm.fieldKey] = pts
			last := pts[len(pts)-1]
			if last.TimestampNs > entry.LastSeenNs {
				entry.LastSeenNs = last.TimestampNs
			}
			switch sm.fieldKey {
			case "ops_per_sec":
				entry.OpsPerSec = last.Value
			case "ops_total":
				entry.OpsTotal = last.Value
			case "connections":
				entry.Connections = last.Value
			case "errors_total":
				entry.ErrorsTotal = last.Value
			case "storage_bytes":
				entry.StorageBytes = last.Value
			case "items":
				entry.Items = last.Value
			}
		}
		services = append(services, entry)
		totals.TotalOps += entry.OpsTotal
		totals.TotalOpsPerSec += entry.OpsPerSec
		totals.TotalConnections += entry.Connections
		totals.TotalErrors += entry.ErrorsTotal
		totals.TotalStorageBytes += entry.StorageBytes
		totals.TotalItems += entry.Items
	}

	sort.Slice(services, func(i, j int) bool {
		if services[i].Service != services[j].Service {
			return services[i].Service < services[j].Service
		}
		return services[i].Project < services[j].Project
	})

	if rs, ok := process["midbox.services.running"]; ok && len(rs.Points) > 0 && projectFilter == "" {
		totals.RunningServices = int(math.Round(rs.Latest))
	} else {
		activeWithPoints := 0
		for _, svc := range services {
			if svc.LastSeenNs > 0 {
				activeWithPoints++
			}
		}
		totals.RunningServices = activeWithPoints
	}

	// Recent midbox traces (newest first).
	allTraces := make([]TraceSummary, 0)
	for traceID, qSpans := range s.spansByTrace {
		spans := qSpans.Items()
		if len(spans) == 0 {
			continue
		}
		summary, matches := buildTraceSummary(traceID, spans, "midbox", "", "")
		if !matches {
			continue
		}
		if sinceNs > 0 && summary.EndTimeUnixNano < sinceNs && summary.StartTimeUnixNano < sinceNs {
			continue
		}
		allTraces = append(allTraces, summary)
	}
	sort.Slice(allTraces, func(i, j int) bool {
		if allTraces[i].StartTimeUnixNano != allTraces[j].StartTimeUnixNano {
			return allTraces[i].StartTimeUnixNano > allTraces[j].StartTimeUnixNano
		}
		return allTraces[i].TraceID > allTraces[j].TraceID
	})
	totals.MidboxTraces = len(allTraces)
	recentTraces := allTraces
	if len(recentTraces) > recentLimit {
		recentTraces = recentTraces[:recentLimit]
	}

	// Recent midbox logs (newest first).
	recentLogs := make([]LogRecord, 0, min(s.logs.Len(), recentLimit))
	for i := s.logs.Len() - 1; i >= 0; i-- {
		l := s.logs.At(i)
		if sinceNs > 0 && logTimeNs(l) < sinceNs {
			if !s.logsOutOfOrder {
				break
			}
			continue
		}
		if l.Service != "midbox" {
			continue
		}
		totals.MidboxLogs++
		if len(recentLogs) < recentLimit {
			recentLogs = append(recentLogs, *l)
		}
	}

	return SelfDashboardResult{
		SelfMonitor:       selfMonitor,
		ScrapeIntervalSec: scrapeIntervalSec,
		RetentionHours:    retHours,
		Window:            window,
		OtlpAddr:          otlpAddr,
		Process:           process,
		Services:          services,
		RecentTraces:      recentTraces,
		RecentLogs:        recentLogs,
		Totals:            totals,
	}
}

func attrString(attrs map[string]any, key string) string {
	if attrs == nil {
		return ""
	}
	v, ok := attrs[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	s := strings.TrimSpace(fmt.Sprint(v))
	if s == "<nil>" {
		return ""
	}
	return s
}
