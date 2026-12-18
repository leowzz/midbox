package otlp

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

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
		q := s.metricsByName[def.name]
		pts := make([]SelfDashboardPoint, 0, min(q.Len(), limit))
		unit := def.unit
		first, second := q.Segments()
		if !s.metricsOutOfOrder {
			unitFound := false
			done := false
			for _, seg := range [2][]metricPoint{second, first} {
				for i := len(seg) - 1; i >= 0; i-- {
					pt := seg[i]
					if pt.meta.Service != "midbox" {
						continue
					}
					if !unitFound && pt.meta.Unit != "" {
						unit = pt.meta.Unit
						unitFound = true
					}
					if sinceNs > 0 && pt.timeUnixNano < sinceNs {
						done = true
						break
					}
					pts = append(pts, SelfDashboardPoint{
						TimestampNs: pt.timeUnixNano,
						Value:       pt.value,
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
		} else {
			for _, seg := range [2][]metricPoint{first, second} {
				for _, pt := range seg {
					if pt.meta.Service != "midbox" {
						continue
					}
					if pt.meta.Unit != "" {
						unit = pt.meta.Unit
					}
					if sinceNs > 0 && pt.timeUnixNano < sinceNs {
						continue
					}
					pts = append(pts, SelfDashboardPoint{
						TimestampNs: pt.timeUnixNano,
						Value:       pt.value,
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

	if !s.metricsOutOfOrder {
		// Discover all monitored (project, service) pairs and per-metric counts from O(series)
		// metadata so backward scans can stop as soon as every series reaches limit or sinceNs.
		svcMetricField := map[string]string{
			"midbox.service.ops_per_sec":   "ops_per_sec",
			"midbox.service.ops_total":     "ops_total",
			"midbox.service.connections":   "connections",
			"midbox.service.errors_total":  "errors_total",
			"midbox.service.storage_bytes": "storage_bytes",
			"midbox.service.items":         "items",
		}
		targetByField := make(map[string]map[svcKey]struct{}, len(serviceMetricMap))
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
			if _, exists := svcBuckets[k]; !exists {
				svcBuckets[k] = make(map[string][]SelfDashboardPoint, len(serviceMetricMap))
			}
			set := targetByField[fieldKey]
			if set == nil {
				set = make(map[svcKey]struct{})
				targetByField[fieldKey] = set
			}
			set[k] = struct{}{}
		}

		for _, sm := range serviceMetricMap {
			targetCount := len(targetByField[sm.fieldKey])
			if targetCount == 0 {
				continue
			}
			q := s.metricsByName[sm.metricName]
			first, second := q.Segments()
			fullCount := 0
			done := false
			for _, seg := range [2][]metricPoint{second, first} {
				for i := len(seg) - 1; i >= 0; i-- {
					pt := seg[i]
					if sinceNs > 0 && pt.timeUnixNano < sinceNs {
						done = true
						break
					}
					meta := pt.meta
					if meta.Service != "midbox" || meta.MidboxService == "" {
						continue
					}
					if projectFilter != "" && meta.MidboxProject != projectFilter {
						continue
					}
					k := svcKey{project: meta.MidboxProject, service: meta.MidboxService}
					seriesByField := svcBuckets[k]
					pts := seriesByField[sm.fieldKey]
					if len(pts) >= limit {
						continue
					}
					if pts == nil {
						pts = make([]SelfDashboardPoint, 0, min(limit, 128))
					}
					pts = append(pts, SelfDashboardPoint{
						TimestampNs: pt.timeUnixNano,
						Value:       pt.value,
					})
					seriesByField[sm.fieldKey] = pts
					if len(pts) == limit {
						fullCount++
						if fullCount >= targetCount {
							done = true
							break
						}
					}
				}
				if done {
					break
				}
			}
		}
	} else {
		for _, sm := range serviceMetricMap {
			q := s.metricsByName[sm.metricName]
			first, second := q.Segments()
			for _, seg := range [2][]metricPoint{first, second} {
				for _, pt := range seg {
					meta := pt.meta
					if meta.Service != "midbox" {
						continue
					}
					svcName := meta.MidboxService
					if svcName == "" {
						continue
					}
					projName := meta.MidboxProject
					if projectFilter != "" && projName != projectFilter {
						continue
					}
					k := svcKey{project: projName, service: svcName}
					seriesByField, exists := svcBuckets[k]
					if !exists {
						seriesByField = make(map[string][]SelfDashboardPoint, len(serviceMetricMap))
						svcBuckets[k] = seriesByField
					}
					if sinceNs > 0 && pt.timeUnixNano < sinceNs {
						continue
					}
					seriesByField[sm.fieldKey] = append(seriesByField[sm.fieldKey], SelfDashboardPoint{
						TimestampNs: pt.timeUnixNano,
						Value:       pt.value,
					})
				}
			}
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
			if !s.metricsOutOfOrder {
				for l, r := 0, len(pts)-1; l < r; l, r = l+1, r-1 {
					pts[l], pts[r] = pts[r], pts[l]
				}
			} else {
				if len(pts) > 1 {
					sort.Slice(pts, func(i, j int) bool {
						return pts[i].TimestampNs < pts[j].TimestampNs
					})
				}
				if len(pts) > limit {
					pts = pts[len(pts)-limit:]
				}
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
			cp := *l
			cp.resEntry = nil
			recentLogs = append(recentLogs, cp)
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
