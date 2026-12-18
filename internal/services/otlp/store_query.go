package otlp

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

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

	all := make([]TraceSummary, 0, min(len(s.spansByTrace)+len(s.customTraces), 256))
	for key, link := range s.spansByTrace {
		if link.count == 0 {
			continue
		}
		summary, matches := s.buildTraceSummaryLocked(key, "", link, service, status, qLower, sinceNs)
		if !matches {
			continue
		}
		all = append(all, summary)
	}
	for tid, link := range s.customTraces {
		if link.count == 0 {
			continue
		}
		summary, matches := s.buildTraceSummaryLocked(traceKey{}, tid, link, service, status, qLower, sinceNs)
		if !matches {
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

func (s *Store) buildTraceSummaryLocked(key traceKey, customTraceID string, link traceLink, filterService, filterStatus, qLower string, sinceNs int64) (TraceSummary, bool) {
	var minStart, maxEnd int64
	var root *compactSpan
	var firstSpan *compactSpan
	errCount := 0
	var firstSvc string
	var svcSet map[string]struct{}
	hasFilterSvc := filterService == ""
	matchesQ := qLower == ""

	var traceID string
	if !matchesQ {
		if customTraceID != "" {
			traceID = customTraceID
		} else {
			traceID = traceKeyToString(key)
		}
		if strings.Contains(strings.ToLower(traceID), qLower) {
			matchesQ = true
		}
	}

	seq := link.headSeq
	count := 0
	for {
		idx := int(seq - s.spansBaseSeq)
		if idx < 0 || idx >= s.spans.Len() {
			break
		}
		sp := s.spans.PtrAt(idx)
		if count == 0 {
			firstSpan = sp
			minStart = sp.startNs
			maxEnd = sp.endNs
		} else {
			if sp.startNs < minStart {
				minStart = sp.startNs
			}
			if sp.endNs > maxEnd {
				maxEnd = sp.endNs
			}
		}
		count++
		if sp.statusCode == statusCodeError {
			errCount++
		}
		svc := s.scopes.service(sp.scopeID)
		if svc != "" {
			if firstSvc == "" {
				firstSvc = svc
			} else if svc != firstSvc {
				if svcSet == nil {
					svcSet = map[string]struct{}{firstSvc: {}, svc: {}}
				} else {
					svcSet[svc] = struct{}{}
				}
			}
			if svc == filterService {
				hasFilterSvc = true
			}
		}
		if !s.spanHasParent(sp) {
			if root == nil || sp.startNs < root.startNs {
				root = sp
			}
		}
		if !matchesQ {
			name := s.spanNames.get(sp.nameID)
			if strings.Contains(strings.ToLower(name), qLower) ||
				strings.Contains(strings.ToLower(svc), qLower) ||
				strings.Contains(strings.ToLower(coldReadField(sp.cold, coldTagStatusMsg)), qLower) ||
				coldAttrsMatchQuery(sp.cold, qLower) {
				matchesQ = true
			}
		}
		if sp.nextDelta == 0 {
			break
		}
		seq += uint64(sp.nextDelta)
	}
	if count == 0 {
		return TraceSummary{}, false
	}
	if sinceNs > 0 && maxEnd < sinceNs && minStart < sinceNs {
		return TraceSummary{}, false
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

	if root == nil {
		// Fall back to earliest span when root span was evicted or absent.
		root = firstSpan
		seq = link.headSeq
		for {
			idx := int(seq - s.spansBaseSeq)
			if idx < 0 || idx >= s.spans.Len() {
				break
			}
			sp := s.spans.PtrAt(idx)
			if sp.startNs < root.startNs {
				root = sp
			}
			if sp.nextDelta == 0 {
				break
			}
			seq += uint64(sp.nextDelta)
		}
	}

	if traceID == "" {
		if customTraceID != "" {
			traceID = customTraceID
		} else {
			traceID = traceKeyToString(key)
		}
	}

	var svcs []string
	if svcSet != nil {
		svcs = make([]string, 0, len(svcSet))
		for svc := range svcSet {
			svcs = append(svcs, svc)
		}
		sort.Strings(svcs)
	} else if firstSvc != "" {
		svcs = []string{firstSvc}
	} else {
		svcs = []string{}
	}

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
		Service:           s.scopes.service(root.scopeID),
		Services:          svcs,
		RootSpan:          s.spanNames.get(root.nameID),
		StartTimeUnixNano: minStart,
		EndTimeUnixNano:   maxEnd,
		DurationMs:        durMs,
		SpanCount:         count,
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

	var (
		link traceLink
		ok   bool
	)
	if hi, lo, parsed := parseLowerHex128(traceID); parsed && (hi != 0 || lo != 0) {
		link, ok = s.spansByTrace[makeTraceKey(hi, lo)]
	}
	if !ok && len(s.customTraces) > 0 {
		if l, found := s.customTraces[traceID]; found {
			link, ok = l, true
		} else {
			for k, l := range s.customTraces {
				if strings.EqualFold(k, traceID) {
					link, ok = l, true
					break
				}
			}
		}
	}
	if !ok || link.count == 0 {
		return nil, false
	}

	copied := make([]SpanRecord, 0, link.count)
	byID := make(map[string]int, link.count)
	svcSet := make(map[string]struct{})
	var minStart, maxEnd int64
	hasErr := false

	seq := link.headSeq
	for {
		idx := int(seq - s.spansBaseSeq)
		if idx < 0 || idx >= s.spans.Len() {
			break
		}
		sp := s.spans.PtrAt(idx)
		rec := s.materializeSpanLocked(sp)
		i := len(copied)
		copied = append(copied, rec)
		byID[rec.SpanID] = i
		if i == 0 || rec.StartTimeUnixNano < minStart {
			minStart = rec.StartTimeUnixNano
		}
		if i == 0 || rec.EndTimeUnixNano > maxEnd {
			maxEnd = rec.EndTimeUnixNano
		}
		if rec.StatusCode == "ERROR" {
			hasErr = true
		}
		if rec.Service != "" {
			svcSet[rec.Service] = struct{}{}
		}
		if sp.nextDelta == 0 {
			break
		}
		seq += uint64(sp.nextDelta)
	}
	if len(copied) == 0 {
		return nil, false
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
		metas := s.seriesByName[name]
		totalCap := 0
		for _, meta := range metas {
			if service != "" && meta.Service != service {
				continue
			}
			totalCap += meta.points.Len()
		}
		pts := make([]metricPoint, 0, totalCap)
		for _, meta := range metas {
			if service != "" && meta.Service != service {
				continue
			}
			first, second := meta.points.Segments()
			offset := 0
			for _, seg := range [2][]seriesPoint{first, second} {
				for i, sp := range seg {
					if sinceNs > 0 && sp.timeUnixNano < sinceNs {
						continue
					}
					pts = append(pts, metricPoint{
						meta:         meta,
						hist:         meta.histAt(offset + i),
						timeUnixNano: sp.timeUnixNano,
						value:        sp.value,
					})
				}
				offset += len(seg)
			}
		}
		sort.Slice(pts, func(i, j int) bool {
			if pts[i].timeUnixNano != pts[j].timeUnixNano {
				return pts[i].timeUnixNano < pts[j].timeUnixNano
			}
			return pts[i].meta.AttrSignature < pts[j].meta.AttrSignature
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
		recs := make([]MetricRecord, len(pts))
		for i, pt := range pts {
			recs[i] = pt.toRecord()
		}
		return MetricsResult{
			Total:    total,
			Services: services,
			Metric:   meta,
			Points:   recs,
		}
	}

	// Catalog mode: iterate per-series rings directly without global ring indirection.
	type seriesKey struct {
		service string
		name    string
	}
	type seriesAcc struct {
		latestMeta *metricSeriesMeta
		latestTs   int64
		latestVal  float64
		minVal     float64
		maxVal     float64
		sum        float64
		count      int
		attrSigs   map[string]struct{}
	}
	grouped := make(map[seriesKey]*seriesAcc, len(s.seriesByName))
	for _, m := range s.seriesByID {
		if m.points.Len() == 0 {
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
		first, second := m.points.Segments()
		for _, seg := range [2][]seriesPoint{first, second} {
			for _, sp := range seg {
				if sinceNs > 0 && sp.timeUnixNano < sinceNs {
					continue
				}
				acc := grouped[k]
				if acc == nil {
					acc = &seriesAcc{
						latestMeta: m,
						latestTs:   sp.timeUnixNano,
						latestVal:  sp.value,
						minVal:     sp.value,
						maxVal:     sp.value,
						sum:        sp.value,
						count:      1,
						attrSigs:   map[string]struct{}{m.AttrSignature: {}},
					}
					grouped[k] = acc
					continue
				}
				acc.attrSigs[m.AttrSignature] = struct{}{}
				if sp.timeUnixNano > acc.latestTs ||
					(sp.timeUnixNano == acc.latestTs && m.AttrSignature < acc.latestMeta.AttrSignature) {
					acc.latestMeta = m
					acc.latestTs = sp.timeUnixNano
					acc.latestVal = sp.value
				}
				if sp.value < acc.minVal {
					acc.minVal = sp.value
				}
				if sp.value > acc.maxVal {
					acc.maxVal = sp.value
				}
				acc.sum += sp.value
				acc.count++
			}
		}
	}

	series := make([]MetricSeriesSummary, 0, len(grouped))
	for _, acc := range grouped {
		lm := acc.latestMeta
		series = append(series, MetricSeriesSummary{
			Name:               lm.Name,
			Service:            lm.Service,
			Type:               lm.Type,
			Unit:               lm.Unit,
			Description:        lm.Description,
			LatestValue:        acc.latestVal,
			LatestTimeUnixNano: acc.latestTs,
			MinValue:           acc.minVal,
			MaxValue:           acc.maxVal,
			AvgValue:           acc.sum / float64(acc.count),
			PointCount:         acc.count,
			SeriesCount:        len(acc.attrSigs),
			SelfMonitor:        strings.HasPrefix(lm.Name, "midbox."),
		})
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

func summarizeMetricPoints(pts []metricPoint) MetricSeriesSummary {
	latest := pts[0]
	minVal := pts[0].value
	maxVal := pts[0].value
	sum := 0.0
	seriesSet := make(map[string]struct{})
	for _, p := range pts {
		seriesSet[p.meta.AttrSignature] = struct{}{}
		if p.timeUnixNano > latest.timeUnixNano ||
			(p.timeUnixNano == latest.timeUnixNano && p.meta.AttrSignature < latest.meta.AttrSignature) {
			latest = p
		}
		if p.value < minVal {
			minVal = p.value
		}
		if p.value > maxVal {
			maxVal = p.value
		}
		sum += p.value
	}
	lm := latest.meta
	return MetricSeriesSummary{
		Name:               lm.Name,
		Service:            lm.Service,
		Type:               lm.Type,
		Unit:               lm.Unit,
		Description:        lm.Description,
		LatestValue:        latest.value,
		LatestTimeUnixNano: latest.timeUnixNano,
		MinValue:           minVal,
		MaxValue:           maxVal,
		AvgValue:           sum / float64(len(pts)),
		PointCount:         len(pts),
		SeriesCount:        len(seriesSet),
		SelfMonitor:        strings.HasPrefix(lm.Name, "midbox."),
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
	compLower := strings.ToLower(component)
	severity = strings.ToUpper(strings.TrimSpace(severity))
	traceID = strings.ToLower(strings.TrimSpace(traceID))
	qLower := strings.ToLower(strings.TrimSpace(q))

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]LogRecord, 0, min(s.logs.Len(), limit))
	total := 0
	for i := s.logs.Len() - 1; i >= 0; i-- {
		cl := s.logs.PtrAt(i)
		if sinceNs > 0 && compactLogTimeNs(cl) < sinceNs {
			if !s.logsOutOfOrder {
				break
			}
			continue
		}
		svc, scopeName, _ := s.scopes.get(cl.scopeID)
		if service != "" && svc != service {
			continue
		}
		if component != "" && !s.logMatchesComponentLocked(cl, scopeName, component, compLower) {
			continue
		}
		if severity != "" && severity != "ALL" && strings.ToUpper(decodeSeverityText(cl.severityCode, cl.cold)) != severity {
			continue
		}
		if traceID != "" && coldReadField(cl.cold, coldTagTraceID) != traceID {
			continue
		}
		if qLower != "" {
			if !strings.Contains(strings.ToLower(cl.body), qLower) &&
				!strings.Contains(strings.ToLower(svc), qLower) &&
				!strings.Contains(strings.ToLower(scopeName), qLower) &&
				!strings.Contains(strings.ToLower(coldReadField(cl.cold, coldTagTraceID)), qLower) &&
				!coldAttrsMatchQuery(cl.cold, qLower) {
				continue
			}
		}
		total++
		if len(out) < limit {
			out = append(out, s.materializeLogLocked(cl))
		}
	}

	return LogsResult{
		Total:      total,
		Services:   s.discoveredServicesLocked(),
		Components: s.discoveredLogComponentsLocked(),
		Logs:       out,
	}
}

func (s *Store) logMatchesComponentLocked(cl *compactLog, scopeName, component, compLower string) bool {
	if strings.EqualFold(s.logComponentStr(cl), component) {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(scopeName), component) {
		return true
	}
	// Check secondary attribute keys (component/subsystem) only if attrsJSON could match.
	raw := coldReadField(cl.cold, coldTagAttrsJSON)
	if raw == "" {
		return false
	}
	if !strings.Contains(raw, `\u`) && !strings.Contains(strings.ToLower(raw), compLower) {
		return false
	}
	var attrs map[string]any
	if err := json.Unmarshal([]byte(raw), &attrs); err != nil {
		return false
	}
	for _, key := range []string{"midbox.service", "component", "subsystem"} {
		if v := attrString(attrs, key); v != "" && strings.EqualFold(v, component) {
			return true
		}
	}
	return false
}

func (s *Store) discoveredLogComponentsLocked() []string {
	seen := make(map[string]string, s.logComponents.len())
	for i := 1; i < len(s.logComponents.entries); i++ {
		e := &s.logComponents.entries[i]
		if e.refCount <= 0 || e.val == "" {
			continue
		}
		key := strings.ToLower(e.val)
		if _, exists := seen[key]; !exists {
			seen[key] = e.val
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
