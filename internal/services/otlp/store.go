package otlp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

const (
	tracesFileName  = "traces.jsonl"
	metricsFileName = "metrics.jsonl"
	logsFileName    = "logs.jsonl"
)

// Store holds bounded in-memory telemetry rings backed by optional JSONL WAL files.
type Store struct {
	mu         sync.RWMutex
	dataDir    string
	persist    bool
	maxSpans   int
	maxMetrics int
	maxLogs    int
	closed     bool

	spans        []*SpanRecord
	spansByTrace map[string][]*SpanRecord
	errorSpans   int

	metrics       []*MetricRecord
	metricsByName map[string][]*MetricRecord

	logs []*LogRecord

	tracesFile   *os.File
	metricsFile  *os.File
	logsFile     *os.File
	tracesLines  int
	metricsLines int
	logsLines    int
	tracesBytes  int64
	metricsBytes int64
	logsBytes    int64
}

// OpenStore initializes the telemetry store and restores any persisted JSONL records from dataDir.
func OpenStore(dataDir string, persist bool, maxSpans, maxMetrics, maxLogs int) (*Store, error) {
	if maxSpans < 100 {
		maxSpans = 100
	}
	if maxMetrics < 100 {
		maxMetrics = 100
	}
	if maxLogs < 100 {
		maxLogs = 100
	}
	st := &Store{
		dataDir:       dataDir,
		persist:       persist,
		maxSpans:      maxSpans,
		maxMetrics:    maxMetrics,
		maxLogs:       maxLogs,
		spansByTrace:  make(map[string][]*SpanRecord),
		metricsByName: make(map[string][]*MetricRecord),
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

// Close flushes and closes any open JSONL WAL files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var firstErr error
	for _, fp := range []**os.File{&s.tracesFile, &s.metricsFile, &s.logsFile} {
		if *fp != nil {
			if err := (*fp).Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			*fp = nil
		}
	}
	return firstErr
}

func (s *Store) openFiles() error {
	var err error
	if s.tracesFile == nil {
		if s.tracesFile, s.tracesBytes, err = openAppendFile(filepath.Join(s.dataDir, tracesFileName)); err != nil {
			return err
		}
	}
	if s.metricsFile == nil {
		if s.metricsFile, s.metricsBytes, err = openAppendFile(filepath.Join(s.dataDir, metricsFileName)); err != nil {
			return err
		}
	}
	if s.logsFile == nil {
		if s.logsFile, s.logsBytes, err = openAppendFile(filepath.Join(s.dataDir, logsFileName)); err != nil {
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
	if err := s.loadJSONL(filepath.Join(s.dataDir, tracesFileName), func(line []byte) {
		var sp SpanRecord
		if err := json.Unmarshal(line, &sp); err == nil && sp.TraceID != "" {
			s.addSpanMem(sp)
			s.tracesLines++
		}
	}); err != nil {
		return err
	}
	if err := s.loadJSONL(filepath.Join(s.dataDir, metricsFileName), func(line []byte) {
		var m MetricRecord
		if err := json.Unmarshal(line, &m); err == nil && m.Name != "" {
			s.addMetricMem(m)
			s.metricsLines++
		}
	}); err != nil {
		return err
	}
	if err := s.loadJSONL(filepath.Join(s.dataDir, logsFileName), func(line []byte) {
		var l LogRecord
		if err := json.Unmarshal(line, &l); err == nil {
			s.addLogMem(l)
			s.logsLines++
		}
	}); err != nil {
		return err
	}

	if s.tracesLines > s.maxSpans*2 {
		_ = s.compactTracesLocked()
	}
	if s.metricsLines > s.maxMetrics*2 {
		_ = s.compactMetricsLocked()
	}
	if s.logsLines > s.maxLogs*2 {
		_ = s.compactLogsLocked()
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

// AppendSpans stores spans in the bounded ring and appends them to traces.jsonl when persistence is enabled.
func (s *Store) AppendSpans(spans []SpanRecord) {
	if len(spans) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for _, sp := range spans {
		if sp.TraceID == "" {
			continue
		}
		s.addSpanMem(sp)
		if s.persist && s.tracesFile != nil {
			if b, err := json.Marshal(sp); err == nil {
				b = append(b, '\n')
				if n, err := s.tracesFile.Write(b); err == nil {
					s.tracesBytes += int64(n)
					s.tracesLines++
				}
			}
		}
	}
	if s.persist && s.tracesLines > s.maxSpans*2 {
		_ = s.compactTracesLocked()
	}
}

func (s *Store) addSpanMem(sp SpanRecord) {
	rec := sp
	ptr := &rec
	s.spans = append(s.spans, ptr)
	s.spansByTrace[rec.TraceID] = append(s.spansByTrace[rec.TraceID], ptr)
	if rec.StatusCode == "ERROR" {
		s.errorSpans++
	}
	if len(s.spans) > s.maxSpans {
		evict := len(s.spans) - s.maxSpans
		for i := 0; i < evict; i++ {
			old := s.spans[i]
			if old.StatusCode == "ERROR" && s.errorSpans > 0 {
				s.errorSpans--
			}
			list := s.spansByTrace[old.TraceID]
			for j, cand := range list {
				if cand == old {
					list = append(list[:j], list[j+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(s.spansByTrace, old.TraceID)
			} else {
				s.spansByTrace[old.TraceID] = list
			}
			s.spans[i] = nil
		}
		remaining := len(s.spans) - evict
		copy(s.spans, s.spans[evict:])
		for i := remaining; i < len(s.spans); i++ {
			s.spans[i] = nil
		}
		s.spans = s.spans[:remaining]
	}
}

// AppendMetrics stores metric points in the bounded ring and appends them to metrics.jsonl when enabled.
func (s *Store) AppendMetrics(metrics []MetricRecord) {
	if len(metrics) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for _, m := range metrics {
		if m.Name == "" {
			continue
		}
		s.addMetricMem(m)
		if s.persist && s.metricsFile != nil {
			if b, err := json.Marshal(m); err == nil {
				b = append(b, '\n')
				if n, err := s.metricsFile.Write(b); err == nil {
					s.metricsBytes += int64(n)
					s.metricsLines++
				}
			}
		}
	}
	if s.persist && s.metricsLines > s.maxMetrics*2 {
		_ = s.compactMetricsLocked()
	}
}

func (s *Store) addMetricMem(m MetricRecord) {
	rec := m
	ptr := &rec
	s.metrics = append(s.metrics, ptr)
	s.metricsByName[rec.Name] = append(s.metricsByName[rec.Name], ptr)
	if len(s.metrics) > s.maxMetrics {
		evict := len(s.metrics) - s.maxMetrics
		for i := 0; i < evict; i++ {
			old := s.metrics[i]
			list := s.metricsByName[old.Name]
			for j, cand := range list {
				if cand == old {
					list = append(list[:j], list[j+1:]...)
					break
				}
			}
			if len(list) == 0 {
				delete(s.metricsByName, old.Name)
			} else {
				s.metricsByName[old.Name] = list
			}
			s.metrics[i] = nil
		}
		remaining := len(s.metrics) - evict
		copy(s.metrics, s.metrics[evict:])
		for i := remaining; i < len(s.metrics); i++ {
			s.metrics[i] = nil
		}
		s.metrics = s.metrics[:remaining]
	}
}

// AppendLogs stores log records in the bounded ring and appends them to logs.jsonl when enabled.
func (s *Store) AppendLogs(logs []LogRecord) {
	if len(logs) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for _, l := range logs {
		s.addLogMem(l)
		if s.persist && s.logsFile != nil {
			if b, err := json.Marshal(l); err == nil {
				b = append(b, '\n')
				if n, err := s.logsFile.Write(b); err == nil {
					s.logsBytes += int64(n)
					s.logsLines++
				}
			}
		}
	}
	if s.persist && s.logsLines > s.maxLogs*2 {
		_ = s.compactLogsLocked()
	}
}

func (s *Store) addLogMem(l LogRecord) {
	rec := l
	s.logs = append(s.logs, &rec)
	if len(s.logs) > s.maxLogs {
		evict := len(s.logs) - s.maxLogs
		remaining := len(s.logs) - evict
		copy(s.logs, s.logs[evict:])
		for i := remaining; i < len(s.logs); i++ {
			s.logs[i] = nil
		}
		s.logs = s.logs[:remaining]
	}
}

func (s *Store) compactTracesLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, tracesFileName)
	if s.tracesFile != nil {
		_ = s.tracesFile.Close()
		s.tracesFile = nil
	}
	lines, bytesWritten, err := writeAtomicJSONL(path, len(s.spans), func(i int) any { return s.spans[i] })
	if err != nil {
		return err
	}
	s.tracesLines = lines
	s.tracesBytes = bytesWritten
	f, sz, err := openAppendFile(path)
	if err == nil {
		s.tracesFile = f
		s.tracesBytes = sz
	}
	return err
}

func (s *Store) compactMetricsLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, metricsFileName)
	if s.metricsFile != nil {
		_ = s.metricsFile.Close()
		s.metricsFile = nil
	}
	lines, bytesWritten, err := writeAtomicJSONL(path, len(s.metrics), func(i int) any { return s.metrics[i] })
	if err != nil {
		return err
	}
	s.metricsLines = lines
	s.metricsBytes = bytesWritten
	f, sz, err := openAppendFile(path)
	if err == nil {
		s.metricsFile = f
		s.metricsBytes = sz
	}
	return err
}

func (s *Store) compactLogsLocked() error {
	if !s.persist || s.dataDir == "" {
		return nil
	}
	path := filepath.Join(s.dataDir, logsFileName)
	if s.logsFile != nil {
		_ = s.logsFile.Close()
		s.logsFile = nil
	}
	lines, bytesWritten, err := writeAtomicJSONL(path, len(s.logs), func(i int) any { return s.logs[i] })
	if err != nil {
		return err
	}
	s.logsLines = lines
	s.logsBytes = bytesWritten
	f, sz, err := openAppendFile(path)
	if err == nil {
		s.logsFile = f
		s.logsBytes = sz
	}
	return err
}

func writeAtomicJSONL(path string, count int, at func(int) any) (int, int64, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, 0, err
	}
	bw := bufio.NewWriter(f)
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
	s.mu.Lock()
	defer s.mu.Unlock()

	sig := strings.ToLower(strings.TrimSpace(signal))
	if sig == "" {
		sig = "all"
	}
	switch sig {
	case "all", "traces", "metrics", "logs":
	default:
		return fmt.Errorf("unknown signal %q (expected all, traces, metrics, or logs)", signal)
	}

	if sig == "all" || sig == "traces" {
		s.spans = nil
		s.spansByTrace = make(map[string][]*SpanRecord)
		s.errorSpans = 0
		if err := s.compactTracesLocked(); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "metrics" {
		s.metrics = nil
		s.metricsByName = make(map[string][]*MetricRecord)
		if err := s.compactMetricsLocked(); err != nil {
			return err
		}
	}
	if sig == "all" || sig == "logs" {
		s.logs = nil
		if err := s.compactLogsLocked(); err != nil {
			return err
		}
	}
	return nil
}

// Counts returns current counts of spans, traces, metrics, and logs.
func (s *Store) Counts() (spans, traces, metrics, logs int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.spans), len(s.spansByTrace), len(s.metrics), len(s.logs)
}

// StorageBytes returns total bytes persisted in JSONL files.
func (s *Store) StorageBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tracesBytes + s.metricsBytes + s.logsBytes
}

// Summary returns high-level telemetry statistics.
func (s *Store) Summary(selfMonitor bool, scrapeIntervalSec int) SummaryResult {
	s.mu.RLock()
	defer s.mu.RUnlock()

	services := s.discoveredServicesLocked()
	seriesSet := make(map[string]struct{}, len(s.metricsByName))
	for _, m := range s.metrics {
		seriesSet[m.Service+"\x00"+m.Name] = struct{}{}
	}
	return SummaryResult{
		Spans:             len(s.spans),
		Traces:            len(s.spansByTrace),
		Metrics:           len(s.metrics),
		MetricSeries:      len(seriesSet),
		Logs:              len(s.logs),
		ErrorSpans:        s.errorSpans,
		Services:          services,
		SelfMonitor:       selfMonitor,
		ScrapeIntervalSec: scrapeIntervalSec,
		Persist:           s.persist,
		StorageBytes:      s.tracesBytes + s.metricsBytes + s.logsBytes,
	}
}

func (s *Store) discoveredServicesLocked() []string {
	set := make(map[string]struct{})
	for _, sp := range s.spans {
		if sp.Service != "" {
			set[sp.Service] = struct{}{}
		}
	}
	for _, m := range s.metrics {
		if m.Service != "" {
			set[m.Service] = struct{}{}
		}
	}
	for _, l := range s.logs {
		if l.Service != "" {
			set[l.Service] = struct{}{}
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

// QueryTraces groups spans into traces and applies service, status, search, and limit filters.
func (s *Store) QueryTraces(service, status, q string, limit int) TracesResult {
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
	for traceID, spans := range s.spansByTrace {
		if len(spans) == 0 {
			continue
		}
		summary, matches := buildTraceSummary(traceID, spans, service, status, qLower)
		if matches {
			all = append(all, summary)
		}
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

	raw := s.spansByTrace[traceID]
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
// or returns chronological time-series points for a specific metric name.
func (s *Store) QueryMetrics(name, service, q string, limit int) MetricsResult {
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
		list := s.metricsByName[name]
		pts := make([]MetricRecord, 0, len(list))
		for _, m := range list {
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
	for _, m := range s.metrics {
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

// QueryLogs filters stored logs by service, severity, trace_id, and text search, returning newest first.
func (s *Store) QueryLogs(service, severity, traceID, q string, limit int) LogsResult {
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	service = strings.TrimSpace(service)
	severity = strings.ToUpper(strings.TrimSpace(severity))
	traceID = strings.ToLower(strings.TrimSpace(traceID))
	qLower := strings.ToLower(strings.TrimSpace(q))

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]LogRecord, 0, min(len(s.logs), limit))
	total := 0
	for i := len(s.logs) - 1; i >= 0; i-- {
		l := s.logs[i]
		if service != "" && l.Service != service {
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
		Total:    total,
		Services: s.discoveredServicesLocked(),
		Logs:     out,
	}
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
// per-service metric series, recent midbox traces, recent midbox logs, and totals) in one pass.
func (s *Store) QuerySelfDashboard(selfMonitor bool, scrapeIntervalSec int, otlpAddr, projectFilter string, limit, recentLimit int) SelfDashboardResult {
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

	s.mu.RLock()
	defer s.mu.RUnlock()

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
		raw := s.metricsByName[def.name]
		pts := make([]SelfDashboardPoint, 0, len(raw))
		unit := def.unit
		for _, m := range raw {
			if m.Service != "midbox" {
				continue
			}
			if m.Unit != "" {
				unit = m.Unit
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
		raw := s.metricsByName[sm.metricName]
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
		totals.RunningServices = len(services)
	}

	// Recent midbox traces (newest first).
	allTraces := make([]TraceSummary, 0)
	for traceID, spans := range s.spansByTrace {
		if len(spans) == 0 {
			continue
		}
		summary, matches := buildTraceSummary(traceID, spans, "midbox", "", "")
		if matches {
			allTraces = append(allTraces, summary)
		}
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
	recentLogs := make([]LogRecord, 0, min(len(s.logs), recentLimit))
	for i := len(s.logs) - 1; i >= 0; i-- {
		l := s.logs[i]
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
