package otlp

import (
	"encoding/json"
	"math"
	"time"
)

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
		startAsyncCompactionLocked(s, &s.tracesWAL, s.spans.Snapshot(), jsonWALCompactor[*SpanRecord]())
	}
}

func (s *Store) addSpanMem(sp SpanRecord) *SpanRecord {
	rec := sp
	s.internSpanMetadataLocked(&rec)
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
	s.releaseSpanResourcesLocked(old)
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
	persistNow := s.persist && s.metricsWAL.file != nil
	if persistNow {
		s.walBuf = s.walBuf[:0]
	}
	batchLines := 0
	var batchNewSeries map[uint32]struct{}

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
		pt := s.addMetricMem(m)
		if persistNow {
			if _, written := s.metricsWrittenSeries[pt.meta.ID]; !written {
				if batchNewSeries == nil {
					batchNewSeries = make(map[uint32]struct{}, 4)
				}
				if _, queued := batchNewSeries[pt.meta.ID]; !queued {
					if buf, err := appendMetricSeriesWALLine(s.walBuf, pt.meta); err == nil {
						s.walBuf = buf
						batchLines++
						batchNewSeries[pt.meta.ID] = struct{}{}
					}
				}
			}
			if buf, err := appendMetricPointWALLine(s.walBuf, pt); err == nil {
				s.walBuf = buf
				batchLines++
			}
			if s.metricsWAL.compacting {
				s.metricsWAL.delta = append(s.metricsWAL.delta, pt)
			}
		}
	}
	if persistNow && len(s.walBuf) > 0 {
		if n, err := s.metricsWAL.file.Write(s.walBuf); err == nil {
			s.metricsWAL.bytes += int64(n)
			s.metricsWAL.lines += batchLines
			for id := range batchNewSeries {
				if _, live := s.seriesByID[id]; live {
					s.metricsWrittenSeries[id] = struct{}{}
				}
			}
		}
		if cap(s.walBuf) > 1<<20 {
			s.walBuf = nil
		}
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.metricsWAL.compacting && s.metricsWAL.lines > s.maxMetrics*2 {
		startAsyncCompactionLocked(s, &s.metricsWAL, s.metrics.Snapshot(), s.newMetricsWALCompactor())
	}
}

func (s *Store) addMetricMem(m MetricRecord) metricPoint {
	meta := s.internSeriesLocked(m)
	pt := metricPoint{
		meta:         meta,
		hist:         newMetricHistogram(m),
		timeUnixNano: m.TimeUnixNano,
		value:        m.Value,
	}
	s.pushMetricPointLocked(pt)
	return pt
}

func (s *Store) pushMetricPointLocked(pt metricPoint) {
	if s.metrics.Len() > 0 && pt.timeUnixNano < s.metricsLastTs {
		s.metricsOutOfOrder = true
	} else {
		s.metricsLastTs = pt.timeUnixNano
	}

	if old, evicted := s.metrics.Push(pt); evicted {
		s.removeMetricIndexesLocked(old)
	}
	sp := seriesPoint{
		hist:         pt.hist,
		timeUnixNano: pt.timeUnixNano,
		value:        pt.value,
	}
	if pt.meta.points.Len() > 0 && sp.timeUnixNano < pt.meta.lastTs {
		pt.meta.outOfOrder = true
	} else {
		pt.meta.lastTs = sp.timeUnixNano
	}
	pt.meta.points.Push(sp)
}

func (s *Store) removeMetricIndexesLocked(old metricPoint) {
	if old.meta == nil {
		return
	}
	old.meta.points.RemoveMatch(func(p seriesPoint) bool {
		return p.timeUnixNano == old.timeUnixNano &&
			p.hist == old.hist &&
			math.Float64bits(p.value) == math.Float64bits(old.value)
	})
	if old.meta.points.Len() == 0 {
		old.meta.lastTs = 0
		old.meta.outOfOrder = false
	}
	s.releaseSeriesLocked(old.meta)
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
		startAsyncCompactionLocked(s, &s.logsWAL, s.logs.Snapshot(), jsonWALCompactor[*LogRecord]())
	}
}

func (s *Store) addLogMem(l LogRecord) *LogRecord {
	rec := l
	s.internLogMetadataLocked(&rec)
	ptr := &rec
	ts := logTimeNs(ptr)
	if s.logs.Len() > 0 && ts < s.logsLastTs {
		s.logsOutOfOrder = true
	} else {
		s.logsLastTs = ts
	}
	if old, evicted := s.logs.Push(ptr); evicted {
		s.releaseLogResourcesLocked(old)
	}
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
	for s.metrics.Len() > 0 && s.metrics.At(0).timeUnixNano < cutoffUnixNano {
		old, _ := s.metrics.PopFront()
		s.removeMetricIndexesLocked(old)
		expiredMetrics++
	}
	if s.metricsOutOfOrder && s.metrics.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.metrics.Compact(func(pt metricPoint) bool {
			if pt.timeUnixNano < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && pt.timeUnixNano < prevTs {
				stillOOO = true
			}
			prevTs = pt.timeUnixNano
			return true
		}, func(old metricPoint) {
			s.removeMetricIndexesLocked(old)
		})
		expiredMetrics += removed
		s.metricsOutOfOrder = stillOOO
		if s.metrics.Len() > 0 {
			s.metricsLastTs = s.metrics.At(s.metrics.Len() - 1).timeUnixNano
		}
	}
	if s.metrics.Len() == 0 {
		s.metricsOutOfOrder = false
		s.metricsLastTs = 0
	}

	// Logs
	for s.logs.Len() > 0 && logTimeNs(s.logs.At(0)) < cutoffUnixNano {
		old, _ := s.logs.PopFront()
		s.releaseLogResourcesLocked(old)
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
		}, func(old *LogRecord) {
			s.releaseLogResourcesLocked(old)
		})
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
			startAsyncCompactionLocked(s, &s.tracesWAL, s.spans.Snapshot(), jsonWALCompactor[*SpanRecord]())
		}
		if expiredMetrics > 0 && !s.metricsWAL.compacting && shouldCompactAfterExpiry(s.metricsWAL.lines, s.metrics.Len()) {
			startAsyncCompactionLocked(s, &s.metricsWAL, s.metrics.Snapshot(), s.newMetricsWALCompactor())
		}
		if expiredLogs > 0 && !s.logsWAL.compacting && shouldCompactAfterExpiry(s.logsWAL.lines, s.logs.Len()) {
			startAsyncCompactionLocked(s, &s.logsWAL, s.logs.Snapshot(), jsonWALCompactor[*LogRecord]())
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
