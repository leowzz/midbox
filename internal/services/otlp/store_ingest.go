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
	persistNow := s.persist && s.tracesWAL.file != nil
	if persistNow {
		s.walBuf = s.walBuf[:0]
	}
	batchLines := 0
	mutated := false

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
		cs := s.addSpanMem(sp)
		mutated = true
		if persistNow {
			mat := s.materializeSpanLocked(&cs)
			if b, err := json.Marshal(mat); err == nil {
				s.walBuf = append(s.walBuf, b...)
				s.walBuf = append(s.walBuf, '\n')
				batchLines++
			}
			if s.tracesWAL.compacting {
				s.tracesWAL.delta = append(s.tracesWAL.delta, mat)
			}
		}
	}
	if persistNow && len(s.walBuf) > 0 {
		if n, err := s.tracesWAL.file.Write(s.walBuf); err == nil {
			s.tracesWAL.bytes += int64(n)
			s.tracesWAL.lines += batchLines
		}
		if cap(s.walBuf) > 1<<20 {
			s.walBuf = nil
		}
	}
	if mutated {
		s.dataVersion++
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.tracesWAL.compacting && s.tracesWAL.lines > s.maxSpans*2 {
		startAsyncCompactionLocked(s, &s.tracesWAL, s.snapshotSpansLocked(), jsonWALCompactor[SpanRecord]())
	}
}

func (s *Store) addSpanMem(sp SpanRecord) compactSpan {
	cs := s.packSpanLocked(sp)
	ts := compactSpanTimeNs(&cs)
	if s.spans.Len() > 0 && ts < s.spansLastTs {
		s.spansOutOfOrder = true
	} else {
		s.spansLastTs = ts
	}

	if s.spans.Len() == s.spans.Cap() {
		old, _ := s.spans.PopFront()
		s.removeHeadSpanIndexesLocked(old, s.spansBaseSeq)
		s.spansBaseSeq++
	}
	s.spans.Push(cs)
	newSeq := s.spansBaseSeq + uint64(s.spans.Len()-1)
	s.linkSpanTraceLocked(&cs, newSeq)
	if cs.statusCode == statusCodeError {
		s.errorSpans++
	}
	return cs
}

func (s *Store) linkSpanTraceLocked(sp *compactSpan, newSeq uint64) {
	if sp.flags&spanFlagCustomTraceID != 0 {
		tid := coldReadField(sp.cold, coldTagTraceID)
		if s.customTraces == nil {
			s.customTraces = make(map[string]traceLink)
		}
		if link, ok := s.customTraces[tid]; ok {
			tail := s.spans.PtrAt(int(link.tailSeq - s.spansBaseSeq))
			tail.nextDelta = uint32(newSeq - link.tailSeq)
			link.tailSeq = newSeq
			link.count++
			s.customTraces[tid] = link
		} else {
			s.customTraces[tid] = traceLink{headSeq: newSeq, tailSeq: newSeq, count: 1}
		}
		return
	}
	key := makeTraceKey(sp.traceIDHi, sp.traceIDLo)
	if link, ok := s.spansByTrace[key]; ok {
		tail := s.spans.PtrAt(int(link.tailSeq - s.spansBaseSeq))
		tail.nextDelta = uint32(newSeq - link.tailSeq)
		link.tailSeq = newSeq
		link.count++
		s.spansByTrace[key] = link
	} else {
		s.spansByTrace[key] = traceLink{headSeq: newSeq, tailSeq: newSeq, count: 1}
	}
}

func (s *Store) removeHeadSpanIndexesLocked(old compactSpan, oldSeq uint64) {
	if old.statusCode == statusCodeError && s.errorSpans > 0 {
		s.errorSpans--
	}
	if old.flags&spanFlagCustomTraceID != 0 {
		tid := coldReadField(old.cold, coldTagTraceID)
		if link, ok := s.customTraces[tid]; ok {
			if link.count <= 1 || old.nextDelta == 0 {
				delete(s.customTraces, tid)
			} else {
				link.headSeq = oldSeq + uint64(old.nextDelta)
				link.count--
				s.customTraces[tid] = link
			}
		}
	} else {
		key := makeTraceKey(old.traceIDHi, old.traceIDLo)
		if link, ok := s.spansByTrace[key]; ok {
			if link.count <= 1 || old.nextDelta == 0 {
				delete(s.spansByTrace, key)
			} else {
				link.headSeq = oldSeq + uint64(old.nextDelta)
				link.count--
				s.spansByTrace[key] = link
			}
		}
	}
	s.releaseSpanRefsLocked(old)
}

func (s *Store) rebuildTraceIndexLocked() {
	s.spansBaseSeq = 0
	s.spansByTrace = make(map[traceKey]traceLink, min(s.spans.Len(), len(s.spansByTrace)))
	if len(s.customTraces) > 0 {
		s.customTraces = make(map[string]traceLink)
	}
	for i := 0; i < s.spans.Len(); i++ {
		sp := s.spans.PtrAt(i)
		sp.nextDelta = 0
		s.linkSpanTraceLocked(sp, uint64(i))
	}
	if len(s.customTraces) == 0 {
		s.customTraces = nil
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
	persistNow := s.persist && s.metricsWAL.file != nil
	if persistNow {
		s.walBuf = s.walBuf[:0]
	}
	batchLines := 0
	mutated := false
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
		mutated = true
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
	if mutated {
		s.dataVersion++
	}
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.metricsWAL.compacting && s.metricsWAL.lines > s.maxMetrics*2 {
		startAsyncCompactionLocked(s, &s.metricsWAL, s.snapshotMetricsLocked(), s.newMetricsWALCompactor())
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

	if s.metrics.Len() == s.metrics.Cap() {
		oldID, _ := s.metrics.PopFront()
		s.removeFrontMetricLocked(oldID)
	}
	s.metrics.Push(pt.meta.ID)
	pt.meta.pushPoint(pt.timeUnixNano, pt.value, pt.hist)
}

func (s *Store) removeFrontMetricLocked(seriesID uint32) {
	meta := s.seriesByID[seriesID]
	if meta == nil {
		return
	}
	meta.popFrontPoint()
	s.releaseSeriesLocked(meta)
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
	persistNow := s.persist && s.logsWAL.file != nil
	if persistNow {
		s.walBuf = s.walBuf[:0]
	}
	batchLines := 0

	for _, l := range logs {
		if l.TimeUnixNano <= 0 {
			if nowNs == 0 {
				nowNs = time.Now().UnixNano()
			}
			normalizeLogTimestamp(&l, nowNs)
		}
		cl := s.addLogMem(l)
		if persistNow {
			mat := s.materializeLogLocked(&cl)
			if b, err := json.Marshal(mat); err == nil {
				s.walBuf = append(s.walBuf, b...)
				s.walBuf = append(s.walBuf, '\n')
				batchLines++
			}
			if s.logsWAL.compacting {
				s.logsWAL.delta = append(s.logsWAL.delta, mat)
			}
		}
	}
	if persistNow && len(s.walBuf) > 0 {
		if n, err := s.logsWAL.file.Write(s.walBuf); err == nil {
			s.logsWAL.bytes += int64(n)
			s.logsWAL.lines += batchLines
		}
		if cap(s.walBuf) > 1<<20 {
			s.walBuf = nil
		}
	}
	s.dataVersion++
	s.maybeExpireLocked(nowNs)
	if s.persist && !s.logsWAL.compacting && s.logsWAL.lines > s.maxLogs*2 {
		startAsyncCompactionLocked(s, &s.logsWAL, s.snapshotLogsLocked(), jsonWALCompactor[LogRecord]())
	}
}

func (s *Store) addLogMem(l LogRecord) compactLog {
	cl := s.packLogLocked(l)
	ts := compactLogTimeNs(&cl)
	if s.logs.Len() > 0 && ts < s.logsLastTs {
		s.logsOutOfOrder = true
	} else {
		s.logsLastTs = ts
	}
	if old, evicted := s.logs.Push(cl); evicted {
		s.releaseLogRefsLocked(old)
	}
	return cl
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
	for s.spans.Len() > 0 && compactSpanTimeNs(s.spans.PtrAt(0)) < cutoffUnixNano {
		old, _ := s.spans.PopFront()
		s.removeHeadSpanIndexesLocked(old, s.spansBaseSeq)
		s.spansBaseSeq++
		expiredSpans++
	}
	if s.spansOutOfOrder && s.spans.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.spans.Compact(func(sp compactSpan) bool {
			ts := compactSpanTimeNs(&sp)
			if ts < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && ts < prevTs {
				stillOOO = true
			}
			prevTs = ts
			return true
		}, func(old compactSpan) {
			if old.statusCode == statusCodeError && s.errorSpans > 0 {
				s.errorSpans--
			}
			s.releaseSpanRefsLocked(old)
		})
		expiredSpans += removed
		s.spansOutOfOrder = stillOOO
		if removed > 0 {
			s.rebuildTraceIndexLocked()
		}
		if s.spans.Len() > 0 {
			s.spansLastTs = compactSpanTimeNs(s.spans.PtrAt(s.spans.Len() - 1))
		}
	}
	if s.spans.Len() == 0 {
		s.spansBaseSeq = 0
		s.spansOutOfOrder = false
		s.spansLastTs = 0
	}

	// Metrics: O(expired) front pop fast-path, plus exact synchronized out-of-order compact.
	for s.metrics.Len() > 0 {
		sid := s.metrics.At(0)
		meta := s.seriesByID[sid]
		if meta == nil {
			s.metrics.PopFront()
			expiredMetrics++
			continue
		}
		front, ok := meta.points.Front()
		if !ok || front.timeUnixNano >= cutoffUnixNano {
			break
		}
		s.metrics.PopFront()
		s.removeFrontMetricLocked(sid)
		expiredMetrics++
	}
	if s.metricsOutOfOrder && s.metrics.Len() > 0 {
		cursors := make(map[uint32]int, len(s.seriesByID))
		dirtySeries := make(map[uint32]int)
		var prevTs int64
		stillOOO := false
		removed := s.metrics.Compact(func(sid uint32) bool {
			meta := s.seriesByID[sid]
			if meta == nil {
				return false
			}
			idx := cursors[sid]
			cursors[sid] = idx + 1
			if idx >= meta.points.Len() {
				return false
			}
			ts := meta.points.At(idx).timeUnixNano
			if ts < cutoffUnixNano {
				dirtySeries[sid]++
				return false
			}
			if prevTs > 0 && ts < prevTs {
				stillOOO = true
			}
			prevTs = ts
			return true
		}, nil)
		expiredMetrics += removed
		for sid, dropped := range dirtySeries {
			meta := s.seriesByID[sid]
			if meta == nil {
				continue
			}
			var keepMask []bool
			if meta.hasHist {
				keepMask = make([]bool, meta.points.Len())
			}
			var sPrev int64
			sOOO := false
			meta.points.Compact(func(i int, p seriesPoint) bool {
				keep := p.timeUnixNano >= cutoffUnixNano
				if keepMask != nil {
					keepMask[i] = keep
				}
				if keep {
					if sPrev > 0 && p.timeUnixNano < sPrev {
						sOOO = true
					}
					sPrev = p.timeUnixNano
				}
				return keep
			})
			if meta.hasHist {
				meta.hists.Compact(func(i int, _ *metricHistogram) bool {
					return i < len(keepMask) && keepMask[i]
				})
			}
			meta.outOfOrder = sOOO
			if meta.points.Len() > 0 {
				meta.lastTs = meta.points.At(meta.points.Len() - 1).timeUnixNano
			} else {
				meta.lastTs = 0
				if meta.hasHist {
					meta.hists = ringQueue[*metricHistogram]{}
					meta.hasHist = false
				}
			}
			for k := 0; k < dropped; k++ {
				s.releaseSeriesLocked(meta)
			}
		}
		s.metricsOutOfOrder = stillOOO
		if s.metrics.Len() > 0 {
			if lastMeta := s.seriesByID[s.metrics.At(s.metrics.Len()-1)]; lastMeta != nil && lastMeta.points.Len() > 0 {
				s.metricsLastTs = lastMeta.points.At(lastMeta.points.Len() - 1).timeUnixNano
			}
		}
	}
	if s.metrics.Len() == 0 {
		s.metricsOutOfOrder = false
		s.metricsLastTs = 0
	}

	// Logs
	for s.logs.Len() > 0 && compactLogTimeNs(s.logs.PtrAt(0)) < cutoffUnixNano {
		old, _ := s.logs.PopFront()
		s.releaseLogRefsLocked(old)
		expiredLogs++
	}
	if s.logsOutOfOrder && s.logs.Len() > 0 {
		var prevTs int64
		stillOOO := false
		removed := s.logs.Compact(func(l compactLog) bool {
			ts := compactLogTimeNs(&l)
			if ts < cutoffUnixNano {
				return false
			}
			if prevTs > 0 && ts < prevTs {
				stillOOO = true
			}
			prevTs = ts
			return true
		}, func(old compactLog) {
			s.releaseLogRefsLocked(old)
		})
		expiredLogs += removed
		s.logsOutOfOrder = stillOOO
		if s.logs.Len() > 0 {
			s.logsLastTs = compactLogTimeNs(s.logs.PtrAt(s.logs.Len() - 1))
		}
	}
	if s.logs.Len() == 0 {
		s.logsOutOfOrder = false
		s.logsLastTs = 0
	}

	if expiredSpans+expiredMetrics+expiredLogs > 0 {
		s.dataVersion++
	}
	if triggerCompact && s.persist && !s.closed {
		if expiredSpans > 0 && !s.tracesWAL.compacting && shouldCompactAfterExpiry(s.tracesWAL.lines, s.spans.Len()) {
			startAsyncCompactionLocked(s, &s.tracesWAL, s.snapshotSpansLocked(), jsonWALCompactor[SpanRecord]())
		}
		if expiredMetrics > 0 && !s.metricsWAL.compacting && shouldCompactAfterExpiry(s.metricsWAL.lines, s.metrics.Len()) {
			startAsyncCompactionLocked(s, &s.metricsWAL, s.snapshotMetricsLocked(), s.newMetricsWALCompactor())
		}
		if expiredLogs > 0 && !s.logsWAL.compacting && shouldCompactAfterExpiry(s.logsWAL.lines, s.logs.Len()) {
			startAsyncCompactionLocked(s, &s.logsWAL, s.snapshotLogsLocked(), jsonWALCompactor[LogRecord]())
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
