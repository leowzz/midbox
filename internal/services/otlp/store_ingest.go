package otlp

import (
	"encoding/json"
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
