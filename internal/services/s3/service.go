package s3

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"mime"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/core"
)

const maxInspectPreviewBytes = 256 * 1024

// runtimeState holds immutable configuration & store handles for a running Service instance.
// Access is guarded by Service.runMu so Start/Stop never race with ServeHTTP, Inspect, or Metrics.
type runtimeState struct {
	store       *Store
	opts        core.StartOptions
	accessKey   string
	secretKey   string
	region      string
	requireAuth bool
	startedAt   time.Time
}

func (rt *runtimeState) endpointHost() string {
	host := rt.opts.Host
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("%s:%d", host, rt.opts.Port)
}

// Service implements an ultra-lightweight, zero-CGO embedded S3-compatible object storage server.
type Service struct {
	mu       sync.Mutex   // serializes Start and Stop
	runMu    sync.RWMutex // guards rt and prevents Stop from closing store during in-flight requests/Inspect
	rt       *runtimeState
	listener net.Listener
	server   *http.Server
	running  atomic.Bool

	conns      atomic.Int64
	totalOps   atomic.Int64
	errorCount atomic.Int64
	opsPerSec  atomic.Uint64
	reqSeq     atomic.Uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a new unstarted S3 Storage middleware instance.
func New() core.Service {
	return &Service{}
}

func (s *Service) Meta() core.ServiceMeta {
	return core.ServiceMeta{
		Type:        "s3",
		DisplayName: "S3 Storage",
		Category:    "storage",
		Engine:      "Local FS Blobs + Meta Index",
		Protocol:    "S3 HTTP XML",
		DefaultHost: "127.0.0.1",
		DefaultPort: 9000,
		Workbench:   "storage",
		Description: "Embedded S3-compatible object storage with streaming disk blobs, multipart uploads, AWS SigV4, and presigned URLs.",
		Options: []core.OptionSpec{
			{
				Key:         "access_key",
				Label:       "Access Key ID",
				Type:        "string",
				Default:     "midbox",
				Description: "AWS SigV4 access key ID for S3 clients and presigned URLs.",
			},
			{
				Key:         "secret_key",
				Label:       "Secret Access Key",
				Type:        "string",
				Default:     "midboxsecret",
				Description: "AWS SigV4 secret access key used to sign and verify requests.",
			},
			{
				Key:         "region",
				Label:       "Region",
				Type:        "string",
				Default:     "us-east-1",
				Description: "Default AWS region returned by GetBucketLocation and used for SigV4 scope.",
			},
			{
				Key:         "require_auth",
				Label:       "Require SigV4 Auth",
				Type:        "bool",
				Default:     false,
				Description: "When enabled, verifies AWS SigV4 headers or presigned query signatures on every request.",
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

	accessKey := optString(opts.Options, "access_key", "midbox")
	if accessKey == "" {
		accessKey = "midbox"
	}
	secretKey := optString(opts.Options, "secret_key", "midboxsecret")
	if secretKey == "" {
		secretKey = "midboxsecret"
	}
	region := optString(opts.Options, "region", "us-east-1")
	if region == "" {
		region = "us-east-1"
	}
	requireAuth := optBool(opts.Options, "require_auth", false)

	store, err := openStore(opts.DataDir)
	if err != nil {
		return fmt.Errorf("open s3 store: %w", err)
	}

	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		_ = store.Close()
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	resolvedOpts := opts
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
		resolvedOpts.Port = tcpAddr.Port
	}

	srv := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		ConnState: func(_ net.Conn, state http.ConnState) {
			switch state {
			case http.StateNew:
				s.conns.Add(1)
			case http.StateHijacked, http.StateClosed:
				s.conns.Add(-1)
			}
		},
	}

	rt := &runtimeState{
		store:       store,
		opts:        resolvedOpts,
		accessKey:   accessKey,
		secretKey:   secretKey,
		region:      region,
		requireAuth: requireAuth,
		startedAt:   time.Now(),
	}

	s.runMu.Lock()
	s.rt = rt
	s.runMu.Unlock()

	s.listener = ln
	s.server = srv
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
	defer s.mu.Unlock()
	if !s.running.Swap(false) {
		return nil
	}
	close(s.stopCh)
	srv := s.server
	s.server = nil
	s.listener = nil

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

	// Wait for any in-flight Inspect/ServeHTTP/Metrics readers before closing the store.
	s.runMu.Lock()
	rt := s.rt
	s.rt = nil
	s.runMu.Unlock()

	if rt != nil && rt.store != nil {
		return rt.store.Close()
	}
	return nil
}

func (s *Service) Metrics() core.ServiceMetrics {
	s.runMu.RLock()
	rt := s.rt
	var buckets int
	var objects, storageBytes int64
	var uploads int
	var uptime int64
	extra := map[string]any{}
	if rt != nil {
		if rt.store != nil {
			buckets, objects, storageBytes, uploads = rt.store.Stats()
		}
		if !rt.startedAt.IsZero() && s.running.Load() {
			uptime = int64(time.Since(rt.startedAt).Seconds())
		}
		extra = map[string]any{
			"buckets":                  buckets,
			"region":                   rt.region,
			"require_auth":             rt.requireAuth,
			"access_key":               rt.accessKey,
			"active_multipart_uploads": uploads,
			"endpoint":                 "http://" + rt.endpointHost(),
		}
	}
	s.runMu.RUnlock()

	conns := s.conns.Load()
	if conns < 0 {
		conns = 0
	}
	return core.ServiceMetrics{
		Connections:   conns,
		TotalOps:      s.totalOps.Load(),
		OpsPerSec:     float64(s.opsPerSec.Load()) / 100.0,
		ErrorCount:    s.errorCount.Load(),
		StorageBytes:  storageBytes,
		ItemCount:     objects,
		UptimeSeconds: uptime,
		Extra:         extra,
	}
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

func (s *Service) nextRequestID() string {
	seq := s.reqSeq.Add(1)
	return fmt.Sprintf("mbx-%x-%06x", time.Now().UnixNano()&0xffffffff, seq)
}

func (s *Service) endpointHost() string {
	s.runMu.RLock()
	defer s.runMu.RUnlock()
	if s.rt == nil {
		return "127.0.0.1:9000"
	}
	return s.rt.endpointHost()
}

// Inspect implements core.Inspector for the MidBox Storage Workbench.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.runMu.RLock()
	defer s.runMu.RUnlock()

	rt := s.rt
	if !s.running.Load() || rt == nil || rt.store == nil {
		return nil, fmt.Errorf("s3 service is not running")
	}

	switch action {
	case "overview":
		buckets := rt.store.ListBuckets()
		bCount, objCount, totalBytes, uploads := rt.store.Stats()
		return map[string]any{
			"endpoint":       "http://" + rt.endpointHost(),
			"host":           rt.endpointHost(),
			"region":         rt.region,
			"access_key":     rt.accessKey,
			"secret_key":     rt.secretKey,
			"require_auth":   rt.requireAuth,
			"bucket_count":   bCount,
			"object_count":   objCount,
			"total_bytes":    totalBytes,
			"active_uploads": uploads,
			"buckets":        buckets,
		}, nil

	case "buckets":
		buckets := rt.store.ListBuckets()
		return map[string]any{
			"total":   len(buckets),
			"buckets": buckets,
		}, nil

	case "create_bucket":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		if bucket == "" {
			return nil, fmt.Errorf("missing bucket name")
		}
		if err := rt.store.CreateBucket(bucket); err != nil {
			return nil, err
		}
		return map[string]any{"status": "created", "bucket": bucket}, nil

	case "delete_bucket":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		if bucket == "" {
			return nil, fmt.Errorf("missing bucket name")
		}
		force := optBool(params, "force", false)
		if err := rt.store.DeleteBucket(bucket, force); err != nil {
			return nil, err
		}
		return map[string]any{"status": "deleted", "bucket": bucket, "force": force}, nil

	case "list_objects":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		if bucket == "" {
			return nil, fmt.Errorf("missing bucket name")
		}
		prefix := optString(params, "prefix", "")
		delimiter := optString(params, "delimiter", "/")
		if _, has := params["delimiter"]; has && delimiter == "" {
			delimiter = ""
		}
		limit := optInt(params, "limit", 500)
		token := optString(params, "continuation_token", "")
		res, err := rt.store.ListObjects(bucket, ListObjectsParams{
			Prefix:            prefix,
			Delimiter:         delimiter,
			ContinuationToken: token,
			MaxKeys:           limit,
			MaxKeysSet:        limit > 0,
		})
		if err != nil {
			return nil, err
		}

		folders := make([]map[string]any, len(res.CommonPrefixes))
		for i, cp := range res.CommonPrefixes {
			rel := strings.TrimPrefix(cp, prefix)
			folders[i] = map[string]any{
				"prefix": cp,
				"name":   strings.TrimSuffix(rel, "/"),
			}
		}
		objects := make([]map[string]any, len(res.Objects))
		for i, obj := range res.Objects {
			rel := strings.TrimPrefix(obj.Key, prefix)
			objects[i] = map[string]any{
				"key":           obj.Key,
				"name":          rel,
				"size":          obj.Size,
				"etag":          obj.ETag,
				"content_type":  obj.ContentType,
				"last_modified": obj.LastModified,
				"storage_class": obj.StorageClass,
				"metadata":      obj.Metadata,
			}
		}
		return map[string]any{
			"bucket":                  bucket,
			"prefix":                  prefix,
			"delimiter":               delimiter,
			"folders":                 folders,
			"objects":                 objects,
			"total_folders":           len(folders),
			"total_objects":           len(objects),
			"is_truncated":            res.IsTruncated,
			"next_continuation_token": res.NextContinuationToken,
		}, nil

	case "get_object":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		key := optString(params, "key", "")
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("missing bucket or key")
		}
		meta, f, err := rt.store.OpenObject(bucket, key)
		if err != nil {
			return nil, err
		}
		defer f.Close()

		raw, err := io.ReadAll(io.LimitReader(f, maxInspectPreviewBytes))
		if err != nil {
			return nil, err
		}
		truncated := meta.Size > int64(len(raw))
		mode, previewText, previewB64 := classifyPreview(meta.Key, meta.ContentType, raw)
		presigned := GeneratePresignedURL("http", rt.endpointHost(), http.MethodGet, bucket, key, rt.accessKey, rt.secretKey, rt.region, time.Hour, time.Now())

		return map[string]any{
			"bucket":         bucket,
			"key":            meta.Key,
			"size":           meta.Size,
			"etag":           meta.ETag,
			"content_type":   meta.ContentType,
			"last_modified":  meta.LastModified,
			"storage_class":  meta.StorageClass,
			"metadata":       meta.Metadata,
			"preview_mode":   mode,
			"preview_text":   previewText,
			"preview_base64": previewB64,
			"preview_bytes":  len(raw),
			"truncated":      truncated,
			"presigned_url":  presigned,
			"s3_uri":         fmt.Sprintf("s3://%s/%s", bucket, meta.Key),
		}, nil

	case "put_object":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		key := strings.TrimPrefix(optString(params, "key", ""), "/")
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("missing bucket or key")
		}
		ct := strings.TrimSpace(optString(params, "content_type", ""))
		if ct == "" {
			ct = detectContentType(key)
		}
		userMeta := optStringMap(params, "metadata")

		var payload []byte
		if b64 := optString(params, "body_base64", ""); b64 != "" {
			decoded, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, fmt.Errorf("invalid base64 payload: %w", err)
			}
			payload = decoded
		} else {
			payload = []byte(optString(params, "body", ""))
		}

		meta, err := rt.store.PutObject(bucket, key, ct, userMeta, bytes.NewReader(payload), "")
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{
			"bucket":        bucket,
			"key":           meta.Key,
			"size":          meta.Size,
			"etag":          meta.ETag,
			"content_type":  meta.ContentType,
			"last_modified": meta.LastModified,
		}, nil

	case "delete_object":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		key := optString(params, "key", "")
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("missing bucket or key")
		}
		deleted, err := rt.store.DeleteObject(bucket, key)
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{"deleted": deleted, "bucket": bucket, "key": key}, nil

	case "presign":
		bucket := strings.TrimSpace(optString(params, "bucket", ""))
		key := optString(params, "key", "")
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("missing bucket or key")
		}
		method := strings.ToUpper(strings.TrimSpace(optString(params, "method", http.MethodGet)))
		if method != http.MethodGet && method != http.MethodPut && method != http.MethodHead && method != http.MethodDelete {
			return nil, fmt.Errorf("unsupported presign method %q", method)
		}
		expiresSec := optInt(params, "expires_seconds", 3600)
		if expiresSec <= 0 {
			expiresSec = 3600
		}
		if expiresSec > 604800 {
			expiresSec = 604800
		}
		now := time.Now()
		u := GeneratePresignedURL("http", rt.endpointHost(), method, bucket, key, rt.accessKey, rt.secretKey, rt.region, time.Duration(expiresSec)*time.Second, now)
		return map[string]any{
			"url":             u,
			"method":          method,
			"bucket":          bucket,
			"key":             key,
			"expires_seconds": expiresSec,
			"expires_at":      now.UTC().Add(time.Duration(expiresSec) * time.Second),
		}, nil

	case "seed_demo":
		count, err := seedDemoData(rt)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status":  "seeded",
			"bucket":  "demo-assets",
			"objects": count,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported s3 inspect action %q", action)
	}
}

func seedDemoData(rt *runtimeState) (int, error) {
	for _, b := range []string{"demo-assets", "app-logs"} {
		if err := rt.store.CreateBucket(b); err != nil && !errors.Is(err, errBucketAlreadyExists) {
			return 0, err
		}
	}

	demoSVG := `<svg xmlns="http://www.w3.org/2000/svg" width="420" height="160" viewBox="0 0 420 160">
  <rect width="420" height="160" rx="14" fill="#18181b"/>
  <circle cx="52" cy="80" r="24" fill="#ea580c"/>
  <rect x="42" y="70" width="20" height="20" rx="4" fill="#ffffff" opacity="0.92"/>
  <text x="94" y="74" font-family="ui-sans-serif, system-ui, sans-serif" font-size="22" font-weight="600" fill="#fafafa">MidBox S3 Storage</text>
  <text x="94" y="100" font-family="ui-monospace, monospace" font-size="13" fill="#a1a1aa">Local FS Blobs · SigV4 · Multipart · Zero CGO</text>
</svg>`

	demoPNG := buildDemoPNG()

	samples := []struct {
		bucket string
		key    string
		ct     string
		body   []byte
		meta   map[string]string
	}{
		{
			bucket: "demo-assets",
			key:    "config/app.json",
			ct:     "application/json",
			body: []byte(`{
  "service": "midbox-demo",
  "version": "1.0.0",
  "storage": {
    "engine": "s3",
    "endpoint": "http://` + rt.endpointHost() + `",
    "region": "` + rt.region + `",
    "multipart_threshold_mb": 5
  },
  "features": ["sigv4", "presigned-urls", "range-reads", "cors"]
}`),
			meta: map[string]string{"env": "local", "owner": "platform"},
		},
		{
			bucket: "demo-assets",
			key:    "docs/README.md",
			ct:     "text/markdown",
			body: []byte("# MidBox Embedded S3\n\nThis bucket was seeded with sample JSON, Markdown, SVG, PNG, and NDJSON objects.\n\n- Supports path-style and virtual-hosted-style requests\n- Streaming disk writes with zero full-object RAM buffering\n- Real AWS SigV4 verification and presigned URLs\n"),
			meta: map[string]string{"author": "midbox"},
		},
		{
			bucket: "demo-assets",
			key:    "images/midbox-badge.svg",
			ct:     "image/svg+xml",
			body:   []byte(demoSVG),
			meta:   map[string]string{"kind": "brand-asset"},
		},
		{
			bucket: "demo-assets",
			key:    "images/gradient-card.png",
			ct:     "image/png",
			body:   demoPNG,
			meta:   map[string]string{"dimensions": "240x120"},
		},
		{
			bucket: "demo-assets",
			key:    "data/events.ndjson",
			ct:     "application/x-ndjson",
			body: []byte(`{"ts":"2026-04-01T10:00:01Z","event":"bucket.created","bucket":"demo-assets"}
{"ts":"2026-04-01T10:00:02Z","event":"object.put","key":"config/app.json","bytes":248}
{"ts":"2026-04-01T10:00:03Z","event":"multipart.completed","parts":3,"etag":"8d777f385d3dfec8815d20f7496026dc-3"}
`),
			meta: map[string]string{"format": "ndjson"},
		},
		{
			bucket: "demo-assets",
			key:    "releases/manifest.yaml",
			ct:     "text/yaml",
			body:   []byte("release: 2026.04\nchannel: stable\nartifacts:\n  - name: midbox-darwin-arm64\n    sha256: 9f86d081884c7d659a2feaa0c55ad015\n  - name: midbox-linux-amd64\n    sha256: 4b227777d4dd1fc61c6f884f48641d02\n"),
		},
		{
			bucket: "app-logs",
			key:    "2026/api-gateway.log",
			ct:     "text/plain",
			body:   []byte("2026-04-01T09:14:22Z INFO  s3.PutObject bucket=demo-assets key=config/app.json status=200 latency=0.42ms\n2026-04-01T09:14:25Z INFO  s3.GetObject bucket=demo-assets key=images/midbox-badge.svg status=200 latency=0.18ms\n"),
		},
	}

	for _, item := range samples {
		if _, err := rt.store.PutObject(item.bucket, item.key, item.ct, item.meta, bytes.NewReader(item.body), ""); err != nil {
			return 0, err
		}
	}
	return len(samples), nil
}

func buildDemoPNG() []byte {
	const w, h = 240, 120
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			r := uint8(24 + (x*210)/w)
			g := uint8(24 + (y*90)/h)
			b := uint8(36 + ((w-x)*140)/w)
			img.Set(x, y, color.RGBA{R: r, G: g, B: b, A: 255})
		}
	}
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}

func classifyPreview(key, contentType string, raw []byte) (mode, previewText, previewB64 string) {
	ct := strings.ToLower(strings.Split(contentType, ";")[0])
	ext := strings.ToLower(path.Ext(key))

	if strings.HasPrefix(ct, "image/") || ext == ".png" || ext == ".jpg" || ext == ".jpeg" || ext == ".webp" || ext == ".gif" || ext == ".svg" {
		if ct == "image/svg+xml" || ext == ".svg" {
			return "image", string(raw), base64.StdEncoding.EncodeToString(raw)
		}
		return "image", "", base64.StdEncoding.EncodeToString(raw)
	}

	isJSONType := ct == "application/json" || strings.HasSuffix(ct, "+json") || ext == ".json"
	if isJSONType && utf8.Valid(raw) {
		var js any
		if json.Unmarshal(raw, &js) == nil {
			return "json", string(raw), ""
		}
	}

	isTextType := strings.HasPrefix(ct, "text/") ||
		ct == "application/xml" ||
		ct == "application/javascript" ||
		ct == "application/yaml" ||
		ct == "application/x-yaml" ||
		ct == "application/x-ndjson" ||
		ext == ".md" || ext == ".txt" || ext == ".yaml" || ext == ".yml" ||
		ext == ".toml" || ext == ".xml" || ext == ".csv" || ext == ".log" ||
		ext == ".ndjson" || ext == ".sql" || ext == ".go" || ext == ".ts" || ext == ".js" || ext == ".html" || ext == ".css"

	if isTextType || (len(raw) > 0 && looksLikeText(raw)) {
		if utf8.Valid(raw) {
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
				var js any
				if json.Unmarshal(trimmed, &js) == nil {
					return "json", string(raw), ""
				}
			}
			return "text", string(raw), ""
		}
	}
	if len(raw) == 0 {
		return "text", "", ""
	}
	return "binary", "", ""
}

func looksLikeText(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	limit := len(b)
	if limit > 4096 {
		limit = 4096
	}
	for i := 0; i < limit; i++ {
		if b[i] == 0 {
			return false
		}
	}
	return true
}

func detectContentType(key string) string {
	ext := strings.ToLower(path.Ext(key))
	switch ext {
	case ".json":
		return "application/json"
	case ".ndjson", ".jsonl":
		return "application/x-ndjson"
	case ".yaml", ".yml":
		return "text/yaml"
	case ".md":
		return "text/markdown"
	case ".svg":
		return "image/svg+xml"
	case ".log", ".txt":
		return "text/plain"
	case ".csv":
		return "text/csv"
	}
	if ext != "" {
		if ct := mime.TypeByExtension(ext); ct != "" {
			return ct
		}
	}
	return "application/octet-stream"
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

func optStringMap(m map[string]any, key string) map[string]string {
	if m == nil {
		return nil
	}
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	switch raw := v.(type) {
	case map[string]string:
		return cloneStringMap(raw)
	case map[string]any:
		out := make(map[string]string, len(raw))
		for k, val := range raw {
			k = strings.ToLower(strings.TrimSpace(k))
			if k == "" {
				continue
			}
			out[k] = fmt.Sprint(val)
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}
	return nil
}
