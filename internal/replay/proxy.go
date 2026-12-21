package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

const (
	ModeAuto   = "auto"
	ModeRecord = "record"
	ModeReplay = "replay"
)

var defaultRedactedHeaders = map[string]bool{
	"authorization":       true,
	"proxy-authorization": true,
	"x-api-key":           true,
	"api-key":             true,
	"cookie":              true,
	"set-cookie":          true,
}

// Cassette stores one recorded HTTP/LLM or WebSocket session on disk.
type Cassette struct {
	Key            string              `json:"key"`
	Protocol       string              `json:"protocol,omitempty"` // http | websocket
	Method         string              `json:"method"`
	Path           string              `json:"path"`
	Query          string              `json:"query,omitempty"`
	Model          string              `json:"model,omitempty"`
	Stream         bool                `json:"stream,omitempty"`
	RequestHeaders map[string][]string `json:"request_headers,omitempty"`
	RequestBody    string              `json:"request_body,omitempty"`
	StatusCode     int                 `json:"status_code"`
	ResponseHeader map[string][]string `json:"response_headers,omitempty"`
	ResponseBodyB6 string              `json:"response_body_b64,omitempty"`
	WSMessages     []WSMessage         `json:"ws_messages,omitempty"`
	DurationMs     int64               `json:"duration_ms,omitempty"`
	RecordedAt     time.Time           `json:"recorded_at"`
}

// Config configures the HTTP/LLM record-and-replay proxy.
type Config struct {
	UpstreamURL      string
	CassetteDir      string
	Mode             string // auto | record | replay
	Timeout          time.Duration
	RedactHeaders    []string
	AllowEmptyUpAuto bool // allow empty UpstreamURL in auto mode (miss returns 502)
	AllowInsecureTLS bool
}

// Server is a deterministic HTTP reverse proxy recording and replaying cassettes.
type Server struct {
	cfgMu            sync.RWMutex
	upstream         *url.URL
	upstreamRaw      string
	dir              string
	mode             string
	redactHeaders    map[string]bool
	httpClient       *http.Client
	allowEmptyUpAuto bool
	allowInsecureTLS bool

	keyLocksMu sync.Mutex
	keyLocks   map[string]*sync.Mutex

	hits      atomic.Int64
	misses    atomic.Int64
	recorded  atomic.Int64
	totalOps  atomic.Int64
	errors    atomic.Int64
	lastEvent atomic.Int64 // unix milli
}

// NewServer constructs a replay Server.
func NewServer(cfg Config) (*Server, error) {
	mode, err := normalizeMode(cfg.Mode)
	if err != nil {
		return nil, err
	}
	dir := filepath.Clean(strings.TrimSpace(cfg.CassetteDir))
	if dir == "" || dir == "." {
		return nil, fmt.Errorf("cassette directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create cassette dir %s: %w", dir, err)
	}

	parsed, rawUp, err := parseUpstream(cfg.UpstreamURL, mode, cfg.AllowEmptyUpAuto)
	if err != nil {
		return nil, err
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.AllowInsecureTLS {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}

	redact := make(map[string]bool, len(defaultRedactedHeaders)+len(cfg.RedactHeaders))
	for k := range defaultRedactedHeaders {
		redact[k] = true
	}
	for _, h := range cfg.RedactHeaders {
		if trimmed := strings.ToLower(strings.TrimSpace(h)); trimmed != "" {
			redact[trimmed] = true
		}
	}

	return &Server{
		upstream:         parsed,
		upstreamRaw:      rawUp,
		dir:              dir,
		mode:             mode,
		redactHeaders:    redact,
		allowEmptyUpAuto: cfg.AllowEmptyUpAuto,
		allowInsecureTLS: cfg.AllowInsecureTLS,
		httpClient:       &http.Client{Timeout: timeout, Transport: transport},
		keyLocks:         make(map[string]*sync.Mutex),
	}, nil
}

func normalizeMode(raw string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(raw))
	if mode == "" {
		mode = ModeAuto
	}
	switch mode {
	case ModeAuto, ModeRecord, ModeReplay:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid proxy mode %q (expected: auto, record, replay)", raw)
	}
}

func parseUpstream(raw string, mode string, allowEmptyAuto bool) (*url.URL, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		u, err := url.Parse(trimmed)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, "", fmt.Errorf("invalid upstream URL %q", raw)
		}
		return u, trimmed, nil
	}
	if mode == ModeReplay || (mode == ModeAuto && allowEmptyAuto) {
		return nil, "", nil
	}
	return nil, "", fmt.Errorf("upstream URL is required in %s mode", mode)
}

// SetMode switches the active proxy mode (auto | record | replay) at runtime.
func (s *Server) SetMode(raw string) (string, error) {
	mode, err := normalizeMode(raw)
	if err != nil {
		return "", err
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	if mode == ModeRecord && s.upstream == nil {
		return "", fmt.Errorf("upstream URL is required before switching to record mode")
	}
	s.mode = mode
	return mode, nil
}

// SetUpstream updates the upstream gateway base URL at runtime.
func (s *Server) SetUpstream(raw string) (string, error) {
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	parsed, cleaned, err := parseUpstream(raw, s.mode, s.allowEmptyUpAuto)
	if err != nil {
		return "", err
	}
	s.upstream = parsed
	s.upstreamRaw = cleaned
	return cleaned, nil
}

func (s *Server) snapshotConfig() (mode string, upstream *url.URL, upstreamRaw string, redact map[string]bool) {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.mode, s.upstream, s.upstreamRaw, s.redactHeaders
}

func (s *Server) keyLock(key string) *sync.Mutex {
	s.keyLocksMu.Lock()
	defer s.keyLocksMu.Unlock()
	lk, ok := s.keyLocks[key]
	if !ok {
		lk = &sync.Mutex{}
		s.keyLocks[key] = lk
	}
	return lk
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/_midbox_proxy/stats":
		s.handleStats(w)
		return
	case "/_midbox_proxy/entries":
		s.handleEntries(w)
		return
	}

	if isWebSocketUpgrade(r) {
		s.serveWebSocket(w, r)
		return
	}

	s.totalOps.Add(1)
	s.lastEvent.Store(time.Now().UnixMilli())

	reqBody, err := io.ReadAll(r.Body)
	if err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadRequest, map[string]any{"error": "read request body: " + err.Error()})
		return
	}
	key := RequestKey(r.Method, r.URL.Path, r.URL.Query(), reqBody)
	lk := s.keyLock(key)
	lk.Lock()
	defer lk.Unlock()

	mode, upstream, _, redact := s.snapshotConfig()
	cassettePath := filepath.Join(s.dir, key+".json")
	if mode != ModeRecord {
		if c, ok := loadCassette(cassettePath); ok {
			s.hits.Add(1)
			w.Header().Set("X-Midbox-Proxy", "hit")
			w.Header().Set("X-Midbox-Cassette-Key", key)
			writeCassetteResponse(w, c, redact)
			return
		}
	}

	s.misses.Add(1)
	if mode == ModeReplay || upstream == nil {
		s.errors.Add(1)
		msg := "cassette miss in replay mode"
		if mode != ModeReplay && upstream == nil {
			msg = "cassette miss (no upstream_url configured)"
		}
		w.Header().Set("X-Midbox-Proxy", "miss")
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{
			"error": msg,
			"key":   key,
			"path":  r.URL.Path,
		})
		return
	}

	targetURL := *upstream
	switch strings.ToLower(targetURL.Scheme) {
	case "ws":
		targetURL.Scheme = "http"
	case "wss":
		targetURL.Scheme = "https"
	}
	targetURL.Path = joinURLPath(upstream.Path, r.URL.Path)
	targetURL.RawQuery = r.URL.RawQuery

	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL.String(), bytes.NewReader(reqBody))
	if err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
		return
	}
	for k, vals := range r.Header {
		if strings.EqualFold(k, "Host") || strings.EqualFold(k, "Accept-Encoding") {
			continue
		}
		for _, v := range vals {
			upReq.Header.Add(k, v)
		}
	}
	upReq.Host = upstream.Host

	start := time.Now()
	resp, err := s.httpClient.Do(upReq)
	if err != nil {
		s.errors.Add(1)
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "upstream request failed: " + err.Error()})
		return
	}
	defer resp.Body.Close()

	// Real-time streaming passthrough: forward headers immediately and flush every chunk
	// to the client while teeing bytes into respBuf for cassette persistence.
	sanitizedRespHdr := sanitizeHeaders(resp.Header, redact)
	for k, vals := range sanitizedRespHdr {
		if redact[strings.ToLower(k)] {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Midbox-Proxy", "recorded")
	w.Header().Set("X-Midbox-Cassette-Key", key)
	w.WriteHeader(resp.StatusCode)

	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	var respBuf bytes.Buffer
	chunk := make([]byte, 32*1024)
	streamOK := true
	for {
		n, rerr := resp.Body.Read(chunk)
		if n > 0 {
			respBuf.Write(chunk[:n])
			if _, werr := w.Write(chunk[:n]); werr != nil {
				streamOK = false
				break
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if rerr != nil {
			if rerr != io.EOF {
				streamOK = false
				s.errors.Add(1)
			}
			break
		}
	}
	durationMs := time.Since(start).Milliseconds()

	if !streamOK {
		return
	}

	model, isStream := extractLLMHints(reqBody, resp.Header.Get("Content-Type"))
	cassette := Cassette{
		Key:            key,
		Protocol:       "http",
		Method:         r.Method,
		Path:           r.URL.Path,
		Query:          r.URL.RawQuery,
		Model:          model,
		Stream:         isStream,
		RequestHeaders: sanitizeHeaders(r.Header, redact),
		RequestBody:    string(reqBody),
		StatusCode:     resp.StatusCode,
		ResponseHeader: sanitizedRespHdr,
		ResponseBodyB6: base64.StdEncoding.EncodeToString(respBuf.Bytes()),
		DurationMs:     durationMs,
		RecordedAt:     time.Now().UTC(),
	}
	if err := fsutil.WriteJSONAtomic(cassettePath, cassette, 0o644); err == nil {
		s.recorded.Add(1)
	}
}

func (s *Server) handleStats(w http.ResponseWriter) {
	st := s.Stats()
	writeProxyJSON(w, http.StatusOK, map[string]any{
		"mode":         st.Mode,
		"upstream_url": st.UpstreamURL,
		"dir":          st.Dir,
		"hits":         st.Hits,
		"misses":       st.Misses,
		"recorded":     st.Recorded,
		"entries":      st.Entries,
	})
}

func (s *Server) handleEntries(w http.ResponseWriter) {
	entries, _, _ := s.ListCassettes("", "", 0, 500)
	writeProxyJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

// RequestKey computes a deterministic SHA-256 cache key for an HTTP request.
func RequestKey(method, path string, query url.Values, body []byte) string {
	canonQuery := canonicalQuery(query)
	canonBody := canonicalBody(body)
	h := sha256.New()
	_, _ = h.Write([]byte(strings.ToUpper(strings.TrimSpace(method))))
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write([]byte(path))
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write([]byte(canonQuery))
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write(canonBody)
	return hex.EncodeToString(h.Sum(nil))
}

func extractLLMHints(reqBody []byte, respContentType string) (model string, isStream bool) {
	if strings.Contains(strings.ToLower(respContentType), "text/event-stream") {
		isStream = true
	}
	trimmed := bytes.TrimSpace(reqBody)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return model, isStream
	}
	var payload map[string]any
	if json.Unmarshal(trimmed, &payload) != nil {
		return model, isStream
	}
	if m, ok := payload["model"].(string); ok {
		model = strings.TrimSpace(m)
	}
	if st, ok := payload["stream"].(bool); ok && st {
		isStream = true
	}
	return model, isStream
}

func canonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		for j, v := range vals {
			if i > 0 || j > 0 {
				b.WriteByte('&')
			}
			b.WriteString(url.QueryEscape(k))
			b.WriteByte('=')
			b.WriteString(url.QueryEscape(v))
		}
	}
	return b.String()
}

func canonicalBody(body []byte) []byte {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '{' || trimmed[0] == '[' {
		var decoded any
		if json.Unmarshal(trimmed, &decoded) == nil {
			if norm, err := json.Marshal(decoded); err == nil {
				return norm
			}
		}
	}
	return trimmed
}

func sanitizeHeaders(h http.Header, redact map[string]bool) map[string][]string {
	out := make(map[string][]string, len(h))
	for k, vals := range h {
		if redact[strings.ToLower(k)] {
			out[k] = []string{"[REDACTED]"}
			continue
		}
		if strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Connection") || strings.EqualFold(k, "Transfer-Encoding") {
			continue
		}
		cp := make([]string, len(vals))
		copy(cp, vals)
		out[k] = cp
	}
	return out
}

func loadCassette(path string) (*Cassette, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	var c Cassette
	if json.Unmarshal(raw, &c) != nil {
		return nil, false
	}
	return &c, true
}

func writeCassetteResponse(w http.ResponseWriter, c *Cassette, redact map[string]bool) {
	for k, vals := range c.ResponseHeader {
		if redact[strings.ToLower(k)] {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	body, _ := base64.StdEncoding.DecodeString(c.ResponseBodyB6)
	status := c.StatusCode
	if status <= 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func joinURLPath(base, rel string) string {
	b := strings.TrimRight(base, "/")
	if rel == "" {
		return b
	}
	if !strings.HasPrefix(rel, "/") {
		rel = "/" + rel
	}
	return b + rel
}

func writeProxyJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// SendInternalRequest invokes ServeHTTP in-process (used by Inspector send_test).
func (s *Server) SendInternalRequest(ctx context.Context, method, rawPath string, headers map[string]string, body string) (status int, proxyState string, cassetteKey string, respHeaders map[string][]string, respBody string, durationMs int64) {
	if strings.TrimSpace(method) == "" {
		method = http.MethodPost
	}
	if strings.TrimSpace(rawPath) == "" {
		rawPath = "/v1/chat/completions"
	}
	if !strings.HasPrefix(rawPath, "/") {
		rawPath = "/" + rawPath
	}
	req, err := http.NewRequestWithContext(ctx, strings.ToUpper(strings.TrimSpace(method)), "http://127.0.0.1"+rawPath, strings.NewReader(body))
	if err != nil {
		return http.StatusBadRequest, "error", "", nil, err.Error(), 0
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		if strings.TrimSpace(k) != "" {
			req.Header.Set(k, v)
		}
	}
	rec := newMemoryResponseWriter()
	start := time.Now()
	s.ServeHTTP(rec, req)
	elapsed := time.Since(start).Milliseconds()
	return rec.status, rec.header.Get("X-Midbox-Proxy"), rec.header.Get("X-Midbox-Cassette-Key"), rec.header, rec.body.String(), elapsed
}

type memoryResponseWriter struct {
	header http.Header
	body   bytes.Buffer
	status int
}

func newMemoryResponseWriter() *memoryResponseWriter {
	return &memoryResponseWriter{header: make(http.Header), status: http.StatusOK}
}

func (m *memoryResponseWriter) Header() http.Header         { return m.header }
func (m *memoryResponseWriter) WriteHeader(code int)        { m.status = code }
func (m *memoryResponseWriter) Write(p []byte) (int, error) { return m.body.Write(p) }
