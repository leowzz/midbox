package otlp

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	"github.com/leo/midbox/internal/fsutil"
)

const (
	tracesFileName        = "traces.jsonl"
	metricsFileName       = "metrics.jsonl"
	logsFileName          = "logs.jsonl"
	DefaultRetentionHours = 6 // 6 hours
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

	spans           ringBuf[compactSpan]
	spansBaseSeq    uint64
	spansByTrace    map[traceKey]traceLink
	customTraces    map[string]traceLink
	errorSpans      int
	spansLastTs     int64
	spansOutOfOrder bool

	metrics              ringBuf[uint32] // 4-byte seriesID FIFO ring (pointer-free)
	seriesByName         map[string][]*metricSeriesMeta
	seriesByKey          map[string]*metricSeriesMeta
	seriesByID           map[uint32]*metricSeriesMeta
	nextSeriesID         uint32
	metricsWrittenSeries map[uint32]struct{}
	metricsLastTs        int64
	metricsOutOfOrder    bool

	resources     resourceInterner
	scopes        scopePool
	spanNames     strPool
	logComponents strPool
	keyBuf        []byte
	walBuf        []byte
	coldBuf       []byte

	logs           ringBuf[compactLog]
	logsLastTs     int64
	logsOutOfOrder bool

	tracesWAL  walStream[SpanRecord]
	metricsWAL walStream[metricPoint]
	logsWAL    walStream[LogRecord]

	dataVersion uint64
	dashCacheMu sync.Mutex
	dashCache   *selfDashboardCacheEntry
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
		dataDir:              dataDir,
		persist:              persist,
		maxSpans:             maxSpans,
		maxMetrics:           maxMetrics,
		maxLogs:              maxLogs,
		retention:            retention,
		lastExpireCheckNano:  time.Now().UnixNano(),
		spans:                newRingBuf[compactSpan](maxSpans),
		spansByTrace:         make(map[traceKey]traceLink),
		metrics:              newRingBuf[uint32](maxMetrics),
		seriesByName:         make(map[string][]*metricSeriesMeta),
		seriesByKey:          make(map[string]*metricSeriesMeta),
		seriesByID:           make(map[uint32]*metricSeriesMeta),
		metricsWrittenSeries: make(map[uint32]struct{}),
		logs:                 newRingBuf[compactLog](maxLogs),
		tracesWAL:            walStream[SpanRecord]{signal: "traces", fileName: tracesFileName},
		metricsWAL:           walStream[metricPoint]{signal: "metrics", fileName: metricsFileName},
		logsWAL:              walStream[LogRecord]{signal: "logs", fileName: logsFileName},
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
			if err := (*fp).Sync(); err != nil && firstErr == nil {
				firstErr = err
			}
			if err := (*fp).Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			*fp = nil
		}
	}
	return firstErr
}

// SyncWAL flushes dirty OS page cache for all open OTLP WAL files to disk.
func (s *Store) SyncWAL() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.persist {
		return
	}
	for _, fp := range []*os.File{s.tracesWAL.file, s.metricsWAL.file, s.logsWAL.file} {
		if fp != nil {
			_ = fp.Sync()
		}
	}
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
	if err := compactStreamSyncLocked(s, &s.tracesWAL, s.snapshotSpansLocked(), jsonWALCompactor[SpanRecord]()); err != nil {
		s.mu.Unlock()
		return err
	}
	events = append(events, compactedInfo{signal: s.tracesWAL.signal, lines: s.tracesWAL.lines, bytes: s.tracesWAL.bytes})

	if !waitCompactionLocked(s, &s.metricsWAL, false) {
		s.mu.Unlock()
		return nil
	}
	if err := compactStreamSyncLocked(s, &s.metricsWAL, s.snapshotMetricsLocked(), s.newMetricsWALCompactor()); err != nil {
		s.mu.Unlock()
		return err
	}
	events = append(events, compactedInfo{signal: s.metricsWAL.signal, lines: s.metricsWAL.lines, bytes: s.metricsWAL.bytes})

	if !waitCompactionLocked(s, &s.logsWAL, false) {
		s.mu.Unlock()
		return nil
	}
	err := compactStreamSyncLocked(s, &s.logsWAL, s.snapshotLogsLocked(), jsonWALCompactor[LogRecord]())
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

	expiredMetrics, legacyMetrics, err := s.loadMetricsWALLocked(filepath.Join(s.dataDir, metricsFileName), cutoff, nowNs)
	if err != nil {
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
		_ = compactStreamSyncLocked(s, &s.tracesWAL, s.snapshotSpansLocked(), jsonWALCompactor[SpanRecord]())
	}
	if legacyMetrics || expiredMetrics > 0 || s.metricsWAL.lines > s.maxMetrics*2 {
		_ = compactStreamSyncLocked(s, &s.metricsWAL, s.snapshotMetricsLocked(), s.newMetricsWALCompactor())
	}
	if expiredLogs > 0 || s.logsWAL.lines > s.maxLogs*2 {
		_ = compactStreamSyncLocked(s, &s.logsWAL, s.snapshotLogsLocked(), jsonWALCompactor[LogRecord]())
	}
	return nil
}

func (s *Store) loadJSONL(path string, fn func(line []byte)) error {
	fsutil.RemoveStaleTempFiles(filepath.Dir(path), nil, []string{".tmp"})
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	// Use bufio.Reader.ReadBytes('\n') instead of bufio.Scanner so valid payloads
	// up to the 32 MiB ingest limit replay cleanly without ErrTooLong.
	r := bufio.NewReaderSize(f, 64*1024)
	for {
		line, rerr := r.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			fn([]byte(trimmed))
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
	}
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
		s.dataVersion++
		s.tracesWAL.compactGen++
		if !waitCompactionLocked(s, &s.tracesWAL, true) {
			return nil
		}
		for i := 0; i < s.spans.Len(); i++ {
			s.releaseSpanRefsLocked(s.spans.At(i))
		}
		s.spans.Clear()
		s.spansBaseSeq = 0
		s.spansByTrace = make(map[traceKey]traceLink)
		s.customTraces = nil
		s.errorSpans = 0
		s.spansLastTs = 0
		s.spansOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.tracesWAL, nil, jsonWALCompactor[SpanRecord]()); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "metrics" {
		s.dataVersion++
		s.metricsWAL.compactGen++
		if !waitCompactionLocked(s, &s.metricsWAL, true) {
			return nil
		}
		for _, meta := range s.seriesByID {
			meta.points = ringQueue[seriesPoint]{}
			meta.hists = ringQueue[*metricHistogram]{}
			meta.hasHist = false
			s.resources.release(meta.resEntry)
		}
		s.metrics.Clear()
		s.seriesByName = make(map[string][]*metricSeriesMeta)
		s.seriesByKey = make(map[string]*metricSeriesMeta)
		s.seriesByID = make(map[uint32]*metricSeriesMeta)
		s.metricsWrittenSeries = make(map[uint32]struct{})
		s.metricsLastTs = 0
		s.metricsOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.metricsWAL, nil, s.newMetricsWALCompactor()); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "logs" {
		s.dataVersion++
		s.logsWAL.compactGen++
		if !waitCompactionLocked(s, &s.logsWAL, true) {
			return nil
		}
		for i := 0; i < s.logs.Len(); i++ {
			s.releaseLogRefsLocked(s.logs.At(i))
		}
		s.logs.Clear()
		s.logsLastTs = 0
		s.logsOutOfOrder = false
		if err := compactStreamSyncLocked(s, &s.logsWAL, nil, jsonWALCompactor[LogRecord]()); err != nil {
			return err
		}
	}
	s.dashCacheMu.Lock()
	s.dashCache = nil
	s.dashCacheMu.Unlock()
	return nil
}

// Counts returns current counts of spans, traces, metrics, and logs.
func (s *Store) Counts() (spans, traces, metrics, logs int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.spans.Len(), len(s.spansByTrace) + len(s.customTraces), s.metrics.Len(), s.logs.Len()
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
	seriesSet := make(map[string]struct{}, len(s.seriesByName))
	for _, meta := range s.seriesByID {
		seriesSet[meta.Service+"\x00"+meta.Name] = struct{}{}
	}
	retHours := 0
	if s.retention > 0 {
		retHours = int(s.retention / time.Hour)
	}
	return SummaryResult{
		Spans:             s.spans.Len(),
		Traces:            len(s.spansByTrace) + len(s.customTraces),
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
	for i := 1; i < len(s.scopes.entries); i++ {
		e := &s.scopes.entries[i]
		if e.refCount > 0 && e.service != "" {
			set[e.service] = struct{}{}
		}
	}
	for _, meta := range s.seriesByID {
		if meta.Service != "" {
			set[meta.Service] = struct{}{}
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

func (s *Store) snapshotSpansLocked() []SpanRecord {
	n := s.spans.Len()
	if n == 0 {
		return nil
	}
	out := make([]SpanRecord, n)
	for i := 0; i < n; i++ {
		out[i] = s.materializeSpanLocked(s.spans.PtrAt(i))
	}
	return out
}

func (s *Store) snapshotMetricsLocked() []metricPoint {
	n := s.metrics.Len()
	if n == 0 {
		return nil
	}
	out := make([]metricPoint, 0, n)
	cursors := make(map[uint32]int, len(s.seriesByID))
	for i := 0; i < n; i++ {
		sid := s.metrics.At(i)
		meta := s.seriesByID[sid]
		if meta == nil {
			continue
		}
		idx := cursors[sid]
		cursors[sid] = idx + 1
		if idx >= meta.points.Len() {
			continue
		}
		sp := meta.points.At(idx)
		out = append(out, metricPoint{
			meta:         meta,
			hist:         meta.histAt(idx),
			timeUnixNano: sp.timeUnixNano,
			value:        sp.value,
		})
	}
	return out
}

func (s *Store) snapshotLogsLocked() []LogRecord {
	n := s.logs.Len()
	if n == 0 {
		return nil
	}
	out := make([]LogRecord, n)
	for i := 0; i < n; i++ {
		out[i] = s.materializeLogLocked(s.logs.PtrAt(i))
	}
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
