package es

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Service implements an embedded, pure-Go Elasticsearch engine with inverted index, BM25, and WAL/Snapshot persistence.
type Service struct {
	mu          sync.Mutex
	opts        core.StartOptions
	logger      *core.ServiceLogger
	engine      *Engine
	handler     *httpHandler
	server      *http.Server
	listener    net.Listener
	clusterName string
	autoCreate  bool
	defaultSize int
	fsync       string
	running     atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64 // float64 * 100
	startedAt  time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted Elasticsearch middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "es",
		DisplayName: "Elasticsearch",
		Category:    "search",
		Engine:      "Inverted Index + BM25 + WAL",
		Protocol:    "ES HTTP JSON",
		DefaultHost: "127.0.0.1",
		DefaultPort: 9200,
		Workbench:   "search",
		Description: "Embedded full-text search engine with BM25 ranking, CJK/Unicode analysis, aggregations, and ES REST API.",
		Options: []core.OptionSpec{
			{
				Key:         "cluster_name",
				Label:       "Cluster Name",
				Type:        "string",
				Default:     "midbox-es",
				Description: "Logical cluster name reported by / and /_cluster/health.",
			},
			{
				Key:         "auto_create_index",
				Label:       "Auto Create Index",
				Type:        "bool",
				Default:     true,
				Description: "Automatically create indices when indexing documents into a new index.",
			},
			{
				Key:         "default_size",
				Label:       "Default Search Size",
				Type:        "int",
				Default:     10,
				Description: "Default number of hits returned by _search when size is omitted.",
			},
			{
				Key:         "fsync",
				Label:       "WAL Fsync Policy",
				Type:        "select",
				Default:     "everysec",
				Choices:     []string{"everysec", "always", "no"},
				Description: "Balance write durability vs indexing throughput.",
			},
		},
	}
}

func (s *Service) Start(ctx context.Context, opts core.StartOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running.Load() {
		return nil
	}

	s.opts = opts
	s.logger = opts.Logger
	s.clusterName = optString(opts.Options, "cluster_name", "midbox-es")
	s.autoCreate = optBool(opts.Options, "auto_create_index", true)
	s.defaultSize = optInt(opts.Options, "default_size", 10)
	if s.defaultSize < 1 || s.defaultSize > 10000 {
		s.defaultSize = 10
	}
	s.fsync = optString(opts.Options, "fsync", "everysec")

	engine, err := openEngineWithLogger(opts.DataDir, s.clusterName, s.autoCreate, s.defaultSize, s.fsync, opts.Logger)
	if err != nil {
		return fmt.Errorf("open es engine: %w", err)
	}

	handler := newHTTPHandler(
		engine,
		func() { s.totalOps.Add(1) },
		func() { s.errorCount.Add(1) },
	)
	handler.logger = opts.Logger

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	rawLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = engine.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	ln := core.WrapAutoTLSListener(rawLn, core.ResolveServerTLSConfig(opts.TLSConfig, "http/1.1"))

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ConnState: func(_ net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				s.conns.Add(1)
			case http.StateHijacked, http.StateClosed:
				s.conns.Add(-1)
			}
		},
	}

	s.engine = engine
	s.handler = handler
	s.listener = ln
	s.server = srv
	s.startedAt = time.Now()
	s.conns.Store(0)
	s.stopCh = make(chan struct{})
	s.running.Store(true)

	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			s.errorCount.Add(1)
		}
	}()
	go s.opsMeterLoop()

	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.running.Swap(false) {
		s.mu.Unlock()
		return nil
	}
	close(s.stopCh)
	srv := s.server
	engine := s.engine
	s.server = nil
	s.listener = nil
	s.handler = nil
	s.engine = nil
	s.mu.Unlock()

	if srv != nil {
		shutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = srv.Shutdown(shutCtx)
		cancel()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	if engine != nil {
		return engine.Close()
	}
	return nil
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.mu.Lock()
	running := s.running.Load()
	engine := s.engine
	startedAt := s.startedAt
	clusterName := s.clusterName
	autoCreate := s.autoCreate
	defaultSize := s.defaultSize
	fsync := s.fsync
	if running && engine != nil {
		s.wg.Add(1)
	} else {
		engine = nil
	}
	s.mu.Unlock()

	var docs int64
	var storage int64
	var indexCount int
	if engine != nil {
		docs = engine.TotalDocs()
		storage = engine.StorageBytes()
		indexCount = engine.IndexCount()
		s.wg.Done()
	}
	var uptime int64
	if !startedAt.IsZero() && running {
		uptime = int64(time.Since(startedAt).Seconds())
	}

	conns := s.conns.Load()
	if conns < 0 {
		conns = 0
	}

	return core.ServiceMetrics{
		Connections:   conns,
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storage,
		ItemCount:     docs,
		UptimeSeconds: uptime,
		Extra: map[string]any{
			"cluster_name":      clusterName,
			"index_count":       indexCount,
			"auto_create_index": autoCreate,
			"default_size":      defaultSize,
			"fsync":             fsync,
			"version":           esVersionString,
		},
	}
}

// ListenAddr returns the bound TCP address (useful when starting on port 0 in tests).
func (s *Service) ListenAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Service) opsMeterLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := s.totalOps.Load()
	for {
		select {
		case <-ticker.C:
			cur := s.totalOps.Load()
			diff := cur - prev
			prev = cur
			if diff < 0 {
				diff = 0
			}
			s.opsPerSec.Store(uint64(diff * 100))
		case <-s.stopCh:
			return
		}
	}
}

// Inspect implements core.Inspector for the unified MidBox Porcelain Studio Search Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	if !s.running.Load() || s.engine == nil || s.handler == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("elasticsearch service is not running")
	}
	engine := s.engine
	handler := s.handler
	clusterName := s.clusterName
	defaultSize := s.defaultSize
	s.wg.Add(1)
	s.mu.Unlock()
	defer s.wg.Done()

	switch action {
	case "overview":
		return map[string]any{
			"cluster_name":  clusterName,
			"cluster_uuid":  engine.clusterUUID,
			"status":        "green",
			"version":       esVersionString,
			"index_count":   engine.IndexCount(),
			"total_docs":    engine.TotalDocs(),
			"storage_bytes": engine.StorageBytes(),
		}, nil

	case "indices":
		pattern := optString(params, "pattern", "")
		list := engine.ListIndices(pattern)
		return map[string]any{
			"total":   len(list),
			"indices": list,
		}, nil

	case "create_index":
		name := strings.TrimSpace(optString(params, "index", ""))
		if name == "" {
			return nil, fmt.Errorf("missing index name")
		}
		var mappings map[string]any
		if m, ok := params["mappings"].(map[string]any); ok {
			mappings = m
		} else if ms, ok := params["mappings"].(string); ok && strings.TrimSpace(ms) != "" {
			if err := json.Unmarshal([]byte(ms), &mappings); err != nil {
				return nil, fmt.Errorf("invalid mappings JSON: %w", err)
			}
		}
		var settings map[string]any
		if st, ok := params["settings"].(map[string]any); ok {
			settings = st
		}
		idx, err := engine.CreateIndex(name, settings, mappings, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"acknowledged": true,
			"index":        idx.name,
			"uuid":         idx.uuid,
		}, nil

	case "delete_index":
		name := strings.TrimSpace(optString(params, "index", ""))
		if name == "" {
			return nil, fmt.Errorf("missing index name")
		}
		deleted, err := engine.DeleteIndex(name)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"acknowledged": true,
			"deleted":      deleted,
		}, nil

	case "index_detail":
		name := strings.TrimSpace(optString(params, "index", ""))
		if name == "" {
			return nil, fmt.Errorf("missing index name")
		}
		limit := optInt(params, "limit", 25)
		indices, err := engine.ResolveIndices(name, false)
		if err != nil {
			return nil, err
		}
		if len(indices) == 0 {
			return nil, fmt.Errorf("index %q not found", name)
		}
		idx := indices[0]
		mapping := idx.GetMapping()
		return map[string]any{
			"name":        idx.name,
			"uuid":        idx.uuid,
			"health":      "green",
			"docs_count":  idx.Count(),
			"size_bytes":  idx.SizeBytes(),
			"aliases":     engine.IndexAliases(idx.name),
			"mappings":    mapping,
			"fields":      mapping.FlatFields(),
			"settings":    idx.GetSettings(),
			"sample_docs": idx.SampleDocs(limit),
		}, nil

	case "index_doc":
		name := strings.TrimSpace(optString(params, "index", ""))
		if name == "" {
			return nil, fmt.Errorf("missing index name")
		}
		id := strings.TrimSpace(optString(params, "id", ""))
		var rawDoc []byte
		switch d := params["doc"].(type) {
		case string:
			rawDoc = []byte(strings.TrimSpace(d))
		case map[string]any:
			var err error
			rawDoc, err = json.Marshal(d)
			if err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("missing doc payload")
		}
		if len(rawDoc) == 0 {
			return nil, fmt.Errorf("empty doc payload")
		}
		resIdx, docID, ver, seq, created, err := engine.IndexDoc(name, id, rawDoc, false)
		if err != nil {
			return nil, err
		}
		res := "updated"
		if created {
			res = "created"
		}
		return map[string]any{
			"_index":   resIdx,
			"_id":      docID,
			"_version": ver,
			"_seq_no":  seq,
			"result":   res,
		}, nil

	case "delete_doc":
		name := strings.TrimSpace(optString(params, "index", ""))
		id := strings.TrimSpace(optString(params, "id", ""))
		if name == "" || id == "" {
			return nil, fmt.Errorf("index and id are required")
		}
		resIdx, ver, seq, found, err := engine.DeleteDoc(name, id)
		if err != nil {
			return nil, err
		}
		res := "not_found"
		if found {
			res = "deleted"
		}
		return map[string]any{
			"_index":   resIdx,
			"_id":      id,
			"_version": ver,
			"_seq_no":  seq,
			"result":   res,
			"found":    found,
		}, nil

	case "search":
		index := strings.TrimSpace(optString(params, "index", ""))
		var req SearchRequest
		if qStr := strings.TrimSpace(optString(params, "q", "")); qStr != "" {
			req.Query = map[string]any{
				"query_string": map[string]any{"query": qStr},
			}
		}
		if qObj, ok := params["query"].(map[string]any); ok && len(qObj) > 0 {
			req.Query = qObj
		}
		if from := optInt(params, "from", 0); from > 0 {
			req.From = from
		}
		if _, hasSize := params["size"]; hasSize {
			sz := optInt(params, "size", defaultSize)
			req.Size = &sz
		}
		if sortSpec, ok := params["sort"]; ok {
			req.Sort = sortSpec
		}
		if hl, ok := params["highlight"].(map[string]any); ok {
			req.Highlight = hl
		}
		if aggs, ok := params["aggs"].(map[string]any); ok {
			req.Aggs = aggs
		}
		s.totalOps.Add(1)
		res, err := engine.Search(index, req)
		if err != nil {
			status, _ := classifyError(err)
			s.logger.WarnLimited("query.error", err.Error(), map[string]any{
				"index":  index,
				"status": status,
				"err":    err.Error(),
			})
			return nil, err
		}
		return res, nil

	case "request":
		method := strings.ToUpper(strings.TrimSpace(optString(params, "method", "GET")))
		if method == "" {
			method = http.MethodGet
		}
		reqPath := strings.TrimSpace(optString(params, "path", "/"))
		if reqPath == "" {
			reqPath = "/"
		}
		if !strings.HasPrefix(reqPath, "/") {
			reqPath = "/" + reqPath
		}
		var bodyBytes []byte
		switch b := params["body"].(type) {
		case string:
			bodyBytes = []byte(b)
		case map[string]any:
			bodyBytes, _ = json.Marshal(b)
		}

		httpReq, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1"+reqPath, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, fmt.Errorf("invalid request path %q: %w", reqPath, err)
		}
		httpReq.Header.Set("Content-Type", "application/json")

		rec := newInProcessRecorder()
		start := time.Now()
		handler.ServeHTTP(rec, httpReq)
		elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0

		rawBody := rec.body.String()
		headers := make(map[string]string, len(rec.header))
		for k, vals := range rec.header {
			if len(vals) > 0 {
				headers[k] = vals[0]
			}
		}

		result := map[string]any{
			"status":     rec.status,
			"headers":    headers,
			"body":       rawBody,
			"elapsed_ms": elapsedMs,
		}
		var parsed any
		if err := json.Unmarshal(rec.body.Bytes(), &parsed); err == nil {
			result["body_json"] = parsed
		}
		return result, nil

	case "seed_demo":
		return seedDemoData(engine)

	case "compact":
		if err := engine.Compact(); err != nil {
			return nil, err
		}
		return map[string]any{
			"status":        "compacted",
			"storage_bytes": engine.StorageBytes(),
		}, nil

	default:
		return nil, fmt.Errorf("unsupported elasticsearch inspect action %q", action)
	}
}

func seedDemoData(engine *Engine) (map[string]any, error) {
	// Ensure products index exists with clean mapping
	if !engine.IndexExists("products") {
		_, err := engine.CreateIndex("products", nil, map[string]any{
			"properties": map[string]any{
				"title": map[string]any{
					"type": "text",
					"fields": map[string]any{
						"keyword": map[string]any{"type": "keyword", "ignore_above": 256},
					},
				},
				"description": map[string]any{"type": "text"},
				"category":    map[string]any{"type": "keyword"},
				"brand":       map[string]any{"type": "keyword"},
				"price":       map[string]any{"type": "double"},
				"rating":      map[string]any{"type": "double"},
				"stock":       map[string]any{"type": "long"},
				"in_stock":    map[string]any{"type": "boolean"},
				"tags":        map[string]any{"type": "keyword"},
				"created_at":  map[string]any{"type": "date"},
			},
		}, nil)
		if err != nil && !errors.Is(err, ErrIndexExists) {
			return nil, err
		}
	}

	products := []struct {
		id  string
		doc map[string]any
	}{
		{"prod-1", map[string]any{
			"title": "Mechanical Keyboard Pro 75", "description": "Hot-swappable wireless mechanical keyboard with tactile switches and CNC aluminum frame.",
			"category": "peripherals", "brand": "KeyForge", "price": 169.0, "rating": 4.9, "stock": 42, "in_stock": true,
			"tags": []string{"wireless", "keyboard", "mechanical"}, "created_at": "2026-03-01T10:00:00Z",
		}},
		{"prod-2", map[string]any{
			"title": "极简无线静音鼠标 Air", "description": "超轻量化人体工学无线鼠标，支持多设备蓝牙切换与高精度光学传感器。",
			"category": "peripherals", "brand": "KeyForge", "price": 79.5, "rating": 4.7, "stock": 85, "in_stock": true,
			"tags": []string{"wireless", "mouse", "ergonomic"}, "created_at": "2026-03-04T08:30:00Z",
		}},
		{"prod-3", map[string]any{
			"title": "4K Studio IPS Monitor 27\"", "description": "Factory-calibrated 4K UHD display with USB-C 90W power delivery and matte anti-glare finish.",
			"category": "displays", "brand": "Lumina", "price": 549.0, "rating": 4.8, "stock": 18, "in_stock": true,
			"tags": []string{"4k", "usb-c", "monitor"}, "created_at": "2026-03-08T14:20:00Z",
		}},
		{"prod-4", map[string]any{
			"title": "降噪头戴式耳机 Studio ANC", "description": "旗舰级主动降噪无线耳机，支持空间音频、40小时长续航和低延迟编码。",
			"category": "audio", "brand": "SonicLab", "price": 299.0, "rating": 4.85, "stock": 27, "in_stock": true,
			"tags": []string{"anc", "wireless", "headphones"}, "created_at": "2026-03-11T09:15:00Z",
		}},
		{"prod-5", map[string]any{
			"title": "Thunderbolt 4 NVMe Dock", "description": "12-in-1 desktop docking station with integrated M.2 NVMe SSD enclosure and 2.5GbE ethernet.",
			"category": "storage", "brand": "VoltIO", "price": 239.0, "rating": 4.6, "stock": 31, "in_stock": true,
			"tags": []string{"thunderbolt", "nvme", "dock"}, "created_at": "2026-03-14T16:45:00Z",
		}},
		{"prod-6", map[string]any{
			"title": "高速固态硬盘 NVMe 2TB", "description": "PCIe 4.0 超高速固态硬盘，顺序读取高达 7400MB/s，适合数据库与全文搜索引擎缓存。",
			"category": "storage", "brand": "VoltIO", "price": 159.0, "rating": 4.9, "stock": 64, "in_stock": true,
			"tags": []string{"nvme", "ssd", "pcie4"}, "created_at": "2026-03-18T11:10:00Z",
		}},
		{"prod-7", map[string]any{
			"title": "USB-C Condenser Broadcast Mic", "description": "Cardioid studio condenser microphone with onboard DSP limiter and zero-latency monitoring.",
			"category": "audio", "brand": "SonicLab", "price": 149.0, "rating": 4.5, "stock": 0, "in_stock": false,
			"tags": []string{"microphone", "usb-c", "studio"}, "created_at": "2026-03-20T12:00:00Z",
		}},
		{"prod-8", map[string]any{
			"title": "便携 16 英寸 OLED 副屏", "description": "超薄铝合金便携显示器，120Hz 高刷新率 OLED 面板，一线通直连笔记本。",
			"category": "displays", "brand": "Lumina", "price": 329.0, "rating": 4.75, "stock": 12, "in_stock": true,
			"tags": []string{"oled", "portable", "120hz"}, "created_at": "2026-03-24T17:30:00Z",
		}},
	}

	seededDocs := 0
	for _, p := range products {
		raw, _ := json.Marshal(p.doc)
		if _, _, _, _, _, err := engine.IndexDoc("products", p.id, raw, false); err != nil {
			return nil, err
		}
		seededDocs++
	}

	if !engine.IndexExists("app-logs") {
		_, err := engine.CreateIndex("app-logs", nil, map[string]any{
			"properties": map[string]any{
				"level":       map[string]any{"type": "keyword"},
				"service":     map[string]any{"type": "keyword"},
				"region":      map[string]any{"type": "keyword"},
				"status_code": map[string]any{"type": "long"},
				"latency_ms":  map[string]any{"type": "double"},
				"message":     map[string]any{"type": "text"},
				"timestamp":   map[string]any{"type": "date"},
			},
		}, nil)
		if err != nil && !errors.Is(err, ErrIndexExists) {
			return nil, err
		}
	}

	logs := []struct {
		id  string
		doc map[string]any
	}{
		{"log-101", map[string]any{"level": "INFO", "service": "api-gateway", "region": "us-west", "status_code": 200, "latency_ms": 12.4, "message": "GET /v1/products search completed with BM25 ranking", "timestamp": "2026-03-28T09:00:01Z"}},
		{"log-102", map[string]any{"level": "WARN", "service": "checkout", "region": "us-west", "status_code": 429, "latency_ms": 148.2, "message": "Rate limit threshold approached for payment webhook", "timestamp": "2026-03-28T09:05:14Z"}},
		{"log-103", map[string]any{"level": "ERROR", "service": "search-indexer", "region": "ap-east", "status_code": 503, "latency_ms": 512.8, "message": "Upstream timeout while syncing catalog snapshot to search cluster", "timestamp": "2026-03-28T09:10:22Z"}},
		{"log-104", map[string]any{"level": "INFO", "service": "auth", "region": "eu-central", "status_code": 200, "latency_ms": 8.9, "message": "JWT session refreshed for workspace operator", "timestamp": "2026-03-28T09:12:40Z"}},
		{"log-105", map[string]any{"level": "ERROR", "service": "checkout", "region": "us-west", "status_code": 500, "latency_ms": 340.5, "message": "Failed to acquire inventory lock for SKU prod-7 out of stock", "timestamp": "2026-03-28T09:18:05Z"}},
		{"log-106", map[string]any{"level": "INFO", "service": "search-indexer", "region": "ap-east", "status_code": 200, "latency_ms": 23.1, "message": "中文分词与倒排索引构建完成，共更新 8 条商品记录", "timestamp": "2026-03-28T09:20:00Z"}},
	}
	for _, l := range logs {
		raw, _ := json.Marshal(l.doc)
		if _, _, _, _, _, err := engine.IndexDoc("app-logs", l.id, raw, false); err != nil {
			return nil, err
		}
		seededDocs++
	}

	return map[string]any{
		"status":      "seeded",
		"indices":     []string{"products", "app-logs"},
		"docs_seeded": seededDocs,
		"total_docs":  engine.TotalDocs(),
	}, nil
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(n); err == nil {
			return parsed
		}
	}
	return def
}
