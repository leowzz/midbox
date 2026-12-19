package otlp

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

type selfDashboardCacheKey struct {
	version           uint64
	selfMonitor       bool
	scrapeIntervalSec int
	otlpAddr          string
	projectFilter     string
	window            string
	limit             int
	recentLimit       int
	sinceNs           int64
	seriesMetric      string
}

type selfDashboardCacheEntry struct {
	key    selfDashboardCacheKey
	result SelfDashboardResult
}

// QuerySelfDashboard aggregates all MidBox self-monitoring signals (process metrics,
// per-service metric series, recent midbox traces, recent midbox logs, and totals) in one pass,
// consistently filtered by sinceNs when > 0.
func (s *Store) QuerySelfDashboard(selfMonitor bool, scrapeIntervalSec int, otlpAddr, projectFilter, window string, limit, recentLimit int, sinceNs int64) SelfDashboardResult {
	return s.QuerySelfDashboardFiltered(selfMonitor, scrapeIntervalSec, otlpAddr, projectFilter, window, limit, recentLimit, sinceNs, "")
}

// QuerySelfDashboardFiltered behaves like QuerySelfDashboard, and when seriesMetric is non-empty
// (e.g. "ops_per_sec"), only populates full time-series points for that single per-service metric
// while still computing all 6 latest scalar metrics and totals in O(1) per series.
func (s *Store) QuerySelfDashboardFiltered(selfMonitor bool, scrapeIntervalSec int, otlpAddr, projectFilter, window string, limit, recentLimit int, sinceNs int64, seriesMetric string) SelfDashboardResult {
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
	seriesMetric = strings.TrimSpace(seriesMetric)
	if window == "" {
		window = "all"
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	cacheKey := selfDashboardCacheKey{
		version:           s.dataVersion,
		selfMonitor:       selfMonitor,
		scrapeIntervalSec: scrapeIntervalSec,
		otlpAddr:          otlpAddr,
		projectFilter:     projectFilter,
		window:            window,
		limit:             limit,
		recentLimit:       recentLimit,
		sinceNs:           sinceNs,
		seriesMetric:      seriesMetric,
	}
	s.dashCacheMu.Lock()
	if s.dashCache != nil && s.dashCache.key == cacheKey {
		cached := s.dashCache.result
		s.dashCacheMu.Unlock()
		return cached
	}
	s.dashCacheMu.Unlock()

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
		{name: "midbox.managed.memory_mb", unit: "MB"},
		{name: "midbox.managed.cpu_percent", unit: "%"},
		{name: "midbox.managed.processes", unit: "1"},
	}

	process := make(map[string]SelfDashboardSeries, len(processDefs))
	for _, def := range processDefs {
		unit := def.unit
		var pts []SelfDashboardPoint
		matchedSeries := 0
		for _, meta := range s.seriesByName[def.name] {
			if meta.Service != "midbox" {
				continue
			}
			if meta.Unit != "" {
				unit = meta.Unit
			}
			tail := collectSeriesTail(meta, limit, sinceNs)
			if len(tail) == 0 {
				continue
			}
			matchedSeries++
			if matchedSeries == 1 {
				pts = tail
			} else {
				pts = append(pts, tail...)
			}
		}
		if matchedSeries > 1 {
			sort.Slice(pts, func(i, j int) bool {
				return pts[i].TimestampNs < pts[j].TimestampNs
			})
			if len(pts) > limit {
				pts = pts[len(pts)-limit:]
			}
		}
		if pts == nil {
			pts = []SelfDashboardPoint{}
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
		{metricName: "midbox.service.memory_bytes", fieldKey: "memory_bytes"},
		{metricName: "midbox.service.cpu_percent", fieldKey: "cpu_percent"},
		{metricName: "midbox.service.processes", fieldKey: "processes"},
	}
	svcMetricField := map[string]string{
		"midbox.service.ops_per_sec":   "ops_per_sec",
		"midbox.service.ops_total":     "ops_total",
		"midbox.service.connections":   "connections",
		"midbox.service.errors_total":  "errors_total",
		"midbox.service.storage_bytes": "storage_bytes",
		"midbox.service.items":         "items",
		"midbox.service.memory_bytes":  "memory_bytes",
		"midbox.service.cpu_percent":   "cpu_percent",
		"midbox.service.processes":     "processes",
	}
	if seriesMetric != "" {
		valid := false
		for _, sm := range serviceMetricMap {
			if sm.fieldKey == seriesMetric {
				valid = true
				break
			}
		}
		if !valid {
			seriesMetric = ""
		}
	}

	type svcKey struct {
		project string
		service string
	}
	type svcBucket struct {
		series    map[string][]SelfDashboardPoint
		multi     map[string]bool
		latest    map[string]SelfDashboardPoint
		hasLatest map[string]bool
	}
	svcBuckets := make(map[svcKey]*svcBucket)

	for _, meta := range s.seriesByID {
		if meta.Service != "midbox" || meta.MidboxService == "" {
			continue
		}
		fieldKey, ok := svcMetricField[meta.Name]
		if !ok {
			continue
		}
		if projectFilter != "" && meta.MidboxProject != projectFilter {
			continue
		}
		k := svcKey{project: meta.MidboxProject, service: meta.MidboxService}
		bucket := svcBuckets[k]
		if bucket == nil {
			seriesCap := len(serviceMetricMap)
			if seriesMetric != "" {
				seriesCap = 1
			}
			bucket = &svcBucket{
				series:    make(map[string][]SelfDashboardPoint, seriesCap),
				latest:    make(map[string]SelfDashboardPoint, len(serviceMetricMap)),
				hasLatest: make(map[string]bool, len(serviceMetricMap)),
			}
			svcBuckets[k] = bucket
		}

		if seriesMetric == "" || fieldKey == seriesMetric {
			tail := collectSeriesTail(meta, limit, sinceNs)
			if len(tail) > 0 {
				if existing := bucket.series[fieldKey]; len(existing) == 0 {
					bucket.series[fieldKey] = tail
				} else {
					bucket.series[fieldKey] = append(existing, tail...)
					if bucket.multi == nil {
						bucket.multi = make(map[string]bool, 1)
					}
					bucket.multi[fieldKey] = true
				}
			}
		} else if pt, ok := latestSeriesPoint(meta, sinceNs); ok {
			if !bucket.hasLatest[fieldKey] || pt.TimestampNs >= bucket.latest[fieldKey].TimestampNs {
				bucket.latest[fieldKey] = pt
				bucket.hasLatest[fieldKey] = true
			}
		}
	}

	services := make([]SelfDashboardService, 0, len(svcBuckets))
	var totals SelfDashboardTotals
	for k, bucket := range svcBuckets {
		seriesCap := len(serviceMetricMap)
		if seriesMetric != "" {
			seriesCap = 1
		}
		entry := SelfDashboardService{
			Service: k.service,
			Project: k.project,
			Series:  make(map[string][]SelfDashboardPoint, seriesCap),
		}
		for _, sm := range serviceMetricMap {
			wantSeries := seriesMetric == "" || sm.fieldKey == seriesMetric
			var last SelfDashboardPoint
			hasLast := false
			if wantSeries {
				pts := bucket.series[sm.fieldKey]
				if len(pts) == 0 {
					entry.Series[sm.fieldKey] = []SelfDashboardPoint{}
					continue
				}
				if bucket.multi[sm.fieldKey] {
					sort.Slice(pts, func(i, j int) bool {
						return pts[i].TimestampNs < pts[j].TimestampNs
					})
					if len(pts) > limit {
						pts = pts[len(pts)-limit:]
					}
				}
				entry.Series[sm.fieldKey] = pts
				last = pts[len(pts)-1]
				hasLast = true
			} else if bucket.hasLatest[sm.fieldKey] {
				last = bucket.latest[sm.fieldKey]
				hasLast = true
			}
			if !hasLast {
				continue
			}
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
			case "memory_bytes":
				entry.MemoryBytes = last.Value
			case "cpu_percent":
				entry.CPUPercent = last.Value
			case "processes":
				entry.Processes = last.Value
			}
		}
		services = append(services, entry)
		totals.TotalOps += entry.OpsTotal
		totals.TotalOpsPerSec += entry.OpsPerSec
		totals.TotalConnections += entry.Connections
		totals.TotalErrors += entry.ErrorsTotal
		totals.TotalStorageBytes += entry.StorageBytes
		totals.TotalItems += entry.Items
		totals.TotalMemoryBytes += entry.MemoryBytes
		totals.TotalCPUPercent += entry.CPUPercent
		totals.TotalProcesses += entry.Processes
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
	allTraces := make([]TraceSummary, 0, min(len(s.spansByTrace)+len(s.customTraces), 64))
	for key, link := range s.spansByTrace {
		if link.count == 0 {
			continue
		}
		summary, matches := s.buildTraceSummaryLocked(key, "", link, "midbox", "", "", sinceNs)
		if !matches {
			continue
		}
		allTraces = append(allTraces, summary)
	}
	for tid, link := range s.customTraces {
		if link.count == 0 {
			continue
		}
		summary, matches := s.buildTraceSummaryLocked(traceKey{}, tid, link, "midbox", "", "", sinceNs)
		if !matches {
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
		cl := s.logs.PtrAt(i)
		if sinceNs > 0 && compactLogTimeNs(cl) < sinceNs {
			if !s.logsOutOfOrder {
				break
			}
			continue
		}
		if s.scopes.service(cl.scopeID) != "midbox" {
			continue
		}
		totals.MidboxLogs++
		if len(recentLogs) < recentLimit {
			recentLogs = append(recentLogs, s.materializeLogLocked(cl))
		}
	}

	result := SelfDashboardResult{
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

	s.dashCacheMu.Lock()
	s.dashCache = &selfDashboardCacheEntry{
		key:    cacheKey,
		result: result,
	}
	s.dashCacheMu.Unlock()

	return result
}

// collectSeriesTail returns up to the latest limit points of meta at or after sinceNs
// in chronological order, running in O(min(len, limit)) when the series is in-order.
func collectSeriesTail(meta *metricSeriesMeta, limit int, sinceNs int64) []SelfDashboardPoint {
	n := meta.points.Len()
	if n == 0 || limit <= 0 {
		return nil
	}
	first, second := meta.points.Segments()
	if !meta.outOfOrder {
		pts := make([]SelfDashboardPoint, 0, min(n, limit))
		done := false
		for _, seg := range [2][]seriesPoint{second, first} {
			for i := len(seg) - 1; i >= 0; i-- {
				sp := seg[i]
				if sinceNs > 0 && sp.timeUnixNano < sinceNs {
					done = true
					break
				}
				pts = append(pts, SelfDashboardPoint{
					TimestampNs: sp.timeUnixNano,
					Value:       sp.value,
				})
				if len(pts) >= limit {
					done = true
					break
				}
			}
			if done {
				break
			}
		}
		for l, r := 0, len(pts)-1; l < r; l, r = l+1, r-1 {
			pts[l], pts[r] = pts[r], pts[l]
		}
		return pts
	}

	pts := make([]SelfDashboardPoint, 0, min(n, limit))
	for _, seg := range [2][]seriesPoint{first, second} {
		for _, sp := range seg {
			if sinceNs > 0 && sp.timeUnixNano < sinceNs {
				continue
			}
			pts = append(pts, SelfDashboardPoint{
				TimestampNs: sp.timeUnixNano,
				Value:       sp.value,
			})
		}
	}
	if len(pts) > 1 {
		sort.Slice(pts, func(i, j int) bool {
			return pts[i].TimestampNs < pts[j].TimestampNs
		})
	}
	if len(pts) > limit {
		pts = pts[len(pts)-limit:]
	}
	return pts
}

// latestSeriesPoint returns the newest point of meta at or after sinceNs in O(1)
// when the series is in-order (no slice allocations).
func latestSeriesPoint(meta *metricSeriesMeta, sinceNs int64) (SelfDashboardPoint, bool) {
	if meta.points.Len() == 0 {
		return SelfDashboardPoint{}, false
	}
	first, second := meta.points.Segments()
	if !meta.outOfOrder {
		var sp seriesPoint
		if len(second) > 0 {
			sp = second[len(second)-1]
		} else {
			sp = first[len(first)-1]
		}
		if sinceNs > 0 && sp.timeUnixNano < sinceNs {
			return SelfDashboardPoint{}, false
		}
		return SelfDashboardPoint{TimestampNs: sp.timeUnixNano, Value: sp.value}, true
	}

	var best SelfDashboardPoint
	found := false
	for _, seg := range [2][]seriesPoint{first, second} {
		for _, sp := range seg {
			if sinceNs > 0 && sp.timeUnixNano < sinceNs {
				continue
			}
			if !found || sp.timeUnixNano >= best.TimestampNs {
				best = SelfDashboardPoint{TimestampNs: sp.timeUnixNano, Value: sp.value}
				found = true
			}
		}
	}
	return best, found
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
