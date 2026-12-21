package replay

import (
	"bytes"
	"crypto/sha256"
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

var redactedHeaders = map[string]bool{
	"authorization":       true,
	"proxy-authorization": true,
	"x-api-key":           true,
	"api-key":             true,
	"cookie":              true,
	"set-cookie":          true,
}

// Cassette stores one recorded HTTP/LLM request-response pair on disk.
type Cassette struct {
	Key            string              `json:"key"`
	Method         string              `json:"method"`
	Path           string              `json:"path"`
	Query          string              `json:"query,omitempty"`
	RequestHeaders map[string][]string `json:"request_headers,omitempty"`
	RequestBody    string              `json:"request_body,omitempty"`
	StatusCode     int                 `json:"status_code"`
	ResponseHeader map[string][]string `json:"response_headers,omitempty"`
	ResponseBodyB6 string              `json:"response_body_b64,omitempty"`
	RecordedAt     time.Time           `json:"recorded_at"`
}

// Config configures the HTTP/LLM record-and-replay proxy.
type Config struct {
	UpstreamURL string
	CassetteDir string
	Mode        string // auto | record | replay
}

// Server is a deterministic HTTP reverse proxy recording and replaying cassettes.
type Server struct {
	upstream   *url.URL
	dir        string
	mode       string
	httpClient *http.Client

	keyLocksMu sync.Mutex
	keyLocks   map[string]*sync.Mutex

	hits     atomic.Int64
	misses   atomic.Int64
	recorded atomic.Int64
}

// NewServer constructs a replay Server.
func NewServer(cfg Config) (*Server, error) {
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = ModeAuto
	}
	switch mode {
	case ModeAuto, ModeRecord, ModeReplay:
	default:
		return nil, fmt.Errorf("invalid proxy mode %q (expected: auto, record, replay)", cfg.Mode)
	}
	dir := filepath.Clean(strings.TrimSpace(cfg.CassetteDir))
	if dir == "" || dir == "." {
		return nil, fmt.Errorf("cassette directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create cassette dir %s: %w", dir, err)
	}

	var parsed *url.URL
	if rawUp := strings.TrimSpace(cfg.UpstreamURL); rawUp != "" {
		u, err := url.Parse(rawUp)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("invalid upstream URL %q", cfg.UpstreamURL)
		}
		parsed = u
	} else if mode != ModeReplay {
		return nil, fmt.Errorf("upstream URL is required in %s mode", mode)
	}

	return &Server{
		upstream:   parsed,
		dir:        dir,
		mode:       mode,
		httpClient: &http.Client{Timeout: 2 * time.Minute},
		keyLocks:   make(map[string]*sync.Mutex),
	}, nil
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

	reqBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeProxyJSON(w, http.StatusBadRequest, map[string]any{"error": "read request body: " + err.Error()})
		return
	}
	key := RequestKey(r.Method, r.URL.Path, r.URL.Query(), reqBody)
	lk := s.keyLock(key)
	lk.Lock()
	defer lk.Unlock()

	cassettePath := filepath.Join(s.dir, key+".json")
	if s.mode != ModeRecord {
		if c, ok := loadCassette(cassettePath); ok {
			s.hits.Add(1)
			writeCassetteResponse(w, c)
			return
		}
	}

	s.misses.Add(1)
	if s.mode == ModeReplay || s.upstream == nil {
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{
			"error": "cassette miss in replay mode",
			"key":   key,
			"path":  r.URL.Path,
		})
		return
	}

	targetURL := *s.upstream
	targetURL.Path = joinURLPath(s.upstream.Path, r.URL.Path)
	targetURL.RawQuery = r.URL.RawQuery

	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL.String(), bytes.NewReader(reqBody))
	if err != nil {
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
	upReq.Host = s.upstream.Host

	resp, err := s.httpClient.Do(upReq)
	if err != nil {
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "upstream request failed: " + err.Error()})
		return
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		writeProxyJSON(w, http.StatusBadGateway, map[string]any{"error": "read upstream body: " + err.Error()})
		return
	}

	cassette := Cassette{
		Key:            key,
		Method:         r.Method,
		Path:           r.URL.Path,
		Query:          r.URL.RawQuery,
		RequestHeaders: sanitizeHeaders(r.Header),
		RequestBody:    string(reqBody),
		StatusCode:     resp.StatusCode,
		ResponseHeader: sanitizeHeaders(resp.Header),
		ResponseBodyB6: base64.StdEncoding.EncodeToString(respBody),
		RecordedAt:     time.Now().UTC(),
	}
	if err := fsutil.WriteJSONAtomic(cassettePath, cassette, 0o644); err == nil {
		s.recorded.Add(1)
	}
	writeCassetteResponse(w, &cassette)
}

func (s *Server) handleStats(w http.ResponseWriter) {
	entries, _ := s.listEntries()
	writeProxyJSON(w, http.StatusOK, map[string]any{
		"mode":     s.mode,
		"dir":      s.dir,
		"hits":     s.hits.Load(),
		"misses":   s.misses.Load(),
		"recorded": s.recorded.Load(),
		"entries":  len(entries),
	})
}

func (s *Server) handleEntries(w http.ResponseWriter) {
	entries, _ := s.listEntries()
	writeProxyJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (s *Server) listEntries() ([]map[string]any, error) {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(des))
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		c, ok := loadCassette(filepath.Join(s.dir, de.Name()))
		if !ok {
			continue
		}
		out = append(out, map[string]any{
			"key":         c.Key,
			"method":      c.Method,
			"path":        c.Path,
			"status_code": c.StatusCode,
			"recorded_at": c.RecordedAt,
		})
	}
	return out, nil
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

func sanitizeHeaders(h http.Header) map[string][]string {
	out := make(map[string][]string, len(h))
	for k, vals := range h {
		if redactedHeaders[strings.ToLower(k)] {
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

func writeCassetteResponse(w http.ResponseWriter, c *Cassette) {
	for k, vals := range c.ResponseHeader {
		if redactedHeaders[strings.ToLower(k)] {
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
