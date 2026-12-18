package otlp

import (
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
	var firstSvc string
	var svcSet map[string]struct{}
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
			if firstSvc == "" {
				firstSvc = sp.Service
			} else if sp.Service != firstSvc {
				if svcSet == nil {
					svcSet = map[string]struct{}{firstSvc: {}, sp.Service: {}}
				} else {
					svcSet[sp.Service] = struct{}{}
				}
			}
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
		copied[i].resEntry = nil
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
			for _, seg := range [2][]seriesPoint{first, second} {
				for _, sp := range seg {
					if sinceNs > 0 && sp.timeUnixNano < sinceNs {
						continue
					}
					pts = append(pts, metricPoint{
						meta:         meta,
						hist:         sp.hist,
						timeUnixNano: sp.timeUnixNano,
						value:        sp.value,
					})
				}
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

	// Catalog mode: group by (service, name) using streaming accumulators without copying points.
	type seriesKey struct {
		service string
		name    string
	}
	type seriesAcc struct {
		latest   metricPoint
		minVal   float64
		maxVal   float64
		sum      float64
		count    int
		attrSigs map[string]struct{}
	}
	grouped := make(map[seriesKey]*seriesAcc, len(s.seriesByName))
	for i := 0; i < s.metrics.Len(); i++ {
		pt := s.metrics.At(i)
		if sinceNs > 0 && pt.timeUnixNano < sinceNs {
			continue
		}
		m := pt.meta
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
		acc := grouped[k]
		if acc == nil {
			acc = &seriesAcc{
				latest:   pt,
				minVal:   pt.value,
				maxVal:   pt.value,
				sum:      pt.value,
				count:    1,
				attrSigs: map[string]struct{}{m.AttrSignature: {}},
			}
			grouped[k] = acc
			continue
		}
		acc.attrSigs[m.AttrSignature] = struct{}{}
		if pt.timeUnixNano > acc.latest.timeUnixNano ||
			(pt.timeUnixNano == acc.latest.timeUnixNano && m.AttrSignature < acc.latest.meta.AttrSignature) {
			acc.latest = pt
		}
		if pt.value < acc.minVal {
			acc.minVal = pt.value
		}
		if pt.value > acc.maxVal {
			acc.maxVal = pt.value
		}
		acc.sum += pt.value
		acc.count++
	}

	series := make([]MetricSeriesSummary, 0, len(grouped))
	for _, acc := range grouped {
		lm := acc.latest.meta
		series = append(series, MetricSeriesSummary{
			Name:               lm.Name,
			Service:            lm.Service,
			Type:               lm.Type,
			Unit:               lm.Unit,
			Description:        lm.Description,
			LatestValue:        acc.latest.value,
			LatestTimeUnixNano: acc.latest.timeUnixNano,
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
			cp := *l
			cp.resEntry = nil
			out = append(out, cp)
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
