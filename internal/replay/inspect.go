package replay

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/leo/midbox/internal/fsutil"
)

// Stats summarizes live replay server counters and storage footprint.
type Stats struct {
	Mode         string `json:"mode"`
	UpstreamURL  string `json:"upstream_url"`
	Dir          string `json:"dir"`
	Hits         int64  `json:"hits"`
	Misses       int64  `json:"misses"`
	Recorded     int64  `json:"recorded"`
	TotalOps     int64  `json:"total_ops"`
	ErrorCount   int64  `json:"error_count"`
	Entries      int    `json:"entries"`
	StorageBytes int64  `json:"storage_bytes"`
}

// CassetteSummary is a lightweight row returned by ListCassettes.
type CassetteSummary struct {
	Key          string    `json:"key"`
	Protocol     string    `json:"protocol"`
	Method       string    `json:"method"`
	Path         string    `json:"path"`
	Query        string    `json:"query,omitempty"`
	Model        string    `json:"model,omitempty"`
	Stream       bool      `json:"stream"`
	WSFrames     int       `json:"ws_frames,omitempty"`
	StatusCode   int       `json:"status_code"`
	RequestBytes int       `json:"request_bytes"`
	ResponseSize int       `json:"response_bytes"`
	FileBytes    int64     `json:"file_bytes"`
	DurationMs   int64     `json:"duration_ms"`
	RecordedAt   time.Time `json:"recorded_at"`
	Preview      string    `json:"preview,omitempty"`
}

// CassetteDetail contains the full redacted request and decoded response payload.
type CassetteDetail struct {
	Key             string              `json:"key"`
	Protocol        string              `json:"protocol"`
	Method          string              `json:"method"`
	Path            string              `json:"path"`
	Query           string              `json:"query,omitempty"`
	Model           string              `json:"model,omitempty"`
	Stream          bool                `json:"stream"`
	StatusCode      int                 `json:"status_code"`
	RequestHeaders  map[string][]string `json:"request_headers,omitempty"`
	RequestBody     string              `json:"request_body"`
	ResponseHeaders map[string][]string `json:"response_headers,omitempty"`
	ResponseBody    string              `json:"response_body"`
	ResponseBinary  bool                `json:"response_binary"`
	WSMessages      []WSMessage         `json:"ws_messages,omitempty"`
	DurationMs      int64               `json:"duration_ms"`
	RecordedAt      time.Time           `json:"recorded_at"`
}

// Stats returns live counters and disk usage for the cassette directory.
func (s *Server) Stats() Stats {
	mode, _, upstreamRaw, _ := s.snapshotConfig()
	count, totalBytes := s.dirMetrics()
	return Stats{
		Mode:         mode,
		UpstreamURL:  upstreamRaw,
		Dir:          s.dir,
		Hits:         s.hits.Load(),
		Misses:       s.misses.Load(),
		Recorded:     s.recorded.Load(),
		TotalOps:     s.totalOps.Load(),
		ErrorCount:   s.errors.Load(),
		Entries:      count,
		StorageBytes: totalBytes,
	}
}

func (s *Server) dirMetrics() (count int, totalBytes int64) {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, 0
	}
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		count++
		if info, err := de.Info(); err == nil {
			totalBytes += info.Size()
		}
	}
	return count, totalBytes
}

// ListCassettes lists recorded cassettes newest-first with optional search/filter.
func (s *Server) ListCassettes(q, method string, statusFilter, limit int) ([]CassetteSummary, int, error) {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, 0, err
	}
	needle := strings.ToLower(strings.TrimSpace(q))
	methodUpper := strings.ToUpper(strings.TrimSpace(method))
	if limit <= 0 {
		limit = 200
	}

	items := make([]CassetteSummary, 0, len(des))
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		fullPath := filepath.Join(s.dir, de.Name())
		c, ok := loadCassette(fullPath)
		if !ok {
			continue
		}
		model := c.Model
		stream := c.Stream
		if model == "" && !stream {
			ct := ""
			for k, vals := range c.ResponseHeader {
				if strings.EqualFold(k, "Content-Type") && len(vals) > 0 {
					ct = vals[0]
					break
				}
			}
			model, stream = extractLLMHints([]byte(c.RequestBody), ct)
		}
		if methodUpper != "" && !strings.EqualFold(c.Method, methodUpper) {
			continue
		}
		if statusFilter > 0 && c.StatusCode != statusFilter {
			continue
		}
		if needle != "" {
			hay := strings.ToLower(c.Key + " " + c.Method + " " + c.Path + " " + model + " " + c.RequestBody)
			if !strings.Contains(hay, needle) {
				continue
			}
		}
		var fileBytes int64
		if info, err := de.Info(); err == nil {
			fileBytes = info.Size()
		}
		proto := c.Protocol
		if proto == "" {
			proto = "http"
		}
		rawResp, _ := base64.StdEncoding.DecodeString(c.ResponseBodyB6)
		items = append(items, CassetteSummary{
			Key:          c.Key,
			Protocol:     proto,
			Method:       c.Method,
			Path:         c.Path,
			Query:        c.Query,
			Model:        model,
			Stream:       stream,
			WSFrames:     len(c.WSMessages),
			StatusCode:   c.StatusCode,
			RequestBytes: len(c.RequestBody),
			ResponseSize: len(rawResp),
			FileBytes:    fileBytes,
			DurationMs:   c.DurationMs,
			RecordedAt:   c.RecordedAt,
			Preview:      snippetRunes(c.RequestBody, 120),
		})
	}

	sort.Slice(items, func(i, j int) bool {
		if !items[i].RecordedAt.Equal(items[j].RecordedAt) {
			return items[i].RecordedAt.After(items[j].RecordedAt)
		}
		return items[i].Key < items[j].Key
	})

	total := len(items)
	if len(items) > limit {
		items = items[:limit]
	}
	return items, total, nil
}

// GetCassette loads and decodes a single cassette by SHA-256 key.
func (s *Server) GetCassette(key string) (*CassetteDetail, error) {
	clean, err := validateCassetteKey(key)
	if err != nil {
		return nil, err
	}
	c, ok := loadCassette(filepath.Join(s.dir, clean+".json"))
	if !ok {
		return nil, fmt.Errorf("cassette %q not found", clean)
	}
	rawResp, _ := base64.StdEncoding.DecodeString(c.ResponseBodyB6)
	isBin := !utf8.Valid(rawResp)
	respStr := string(rawResp)
	if isBin {
		respStr = c.ResponseBodyB6
	}
	model := c.Model
	stream := c.Stream
	if model == "" && !stream {
		ct := ""
		for k, vals := range c.ResponseHeader {
			if strings.EqualFold(k, "Content-Type") && len(vals) > 0 {
				ct = vals[0]
				break
			}
		}
		model, stream = extractLLMHints([]byte(c.RequestBody), ct)
	}
	proto := c.Protocol
	if proto == "" {
		proto = "http"
	}
	return &CassetteDetail{
		Key:             c.Key,
		Protocol:        proto,
		Method:          c.Method,
		Path:            c.Path,
		Query:           c.Query,
		Model:           model,
		Stream:          stream,
		StatusCode:      c.StatusCode,
		RequestHeaders:  c.RequestHeaders,
		RequestBody:     c.RequestBody,
		ResponseHeaders: c.ResponseHeader,
		ResponseBody:    respStr,
		ResponseBinary:  isBin,
		WSMessages:      c.WSMessages,
		DurationMs:      c.DurationMs,
		RecordedAt:      c.RecordedAt,
	}, nil
}

// DeleteCassette removes a single cassette file from disk.
func (s *Server) DeleteCassette(key string) error {
	clean, err := validateCassetteKey(key)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, clean+".json")
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("cassette %q not found", clean)
		}
		return err
	}
	return nil
}

// ClearCassettes deletes all cassette JSON files and resets hit/miss/recorded counters.
func (s *Server) ClearCassettes() (int, error) {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		if err := os.Remove(filepath.Join(s.dir, de.Name())); err == nil {
			deleted++
		}
	}
	s.hits.Store(0)
	s.misses.Store(0)
	s.recorded.Store(0)
	return deleted, nil
}

// SeedDemo writes two realistic redacted LLM cassettes (non-stream JSON + SSE stream).
func (s *Server) SeedDemo() ([]CassetteSummary, error) {
	now := time.Now().UTC()
	samples := []struct {
		method      string
		path        string
		reqBody     string
		respCT      string
		respBody    string
		durationMs  int64
		recordedOff time.Duration
	}{
		{
			method:     http.MethodPost,
			path:       "/v1/chat/completions",
			reqBody:    `{"model":"deepseek-flash","temperature":0,"messages":[{"role":"system","content":"You are an eval judge. Reply JSON."},{"role":"user","content":"Verify city updated to Harbor Bay and forgotten token absent."}]}`,
			respCT:     "application/json",
			respBody:   `{"id":"chatcmpl-midbox-demo-1","object":"chat.completion","model":"deepseek-flash","choices":[{"index":0,"message":{"role":"assistant","content":"{\"verdict\":\"PASS\",\"reason\":\"City is Harbor Bay and forgotten token is absent.\"}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":42,"completion_tokens":21,"total_tokens":63}}`,
			durationMs: 412,
		},
		{
			method:      http.MethodPost,
			path:        "/v1/chat/completions",
			reqBody:     `{"model":"deepseek-flash","temperature":0,"stream":true,"messages":[{"role":"user","content":"Summarize MidBox replay proxy in one sentence."}]}`,
			respCT:      "text/event-stream",
			respBody:    "data: {\"id\":\"chatcmpl-midbox-demo-2\",\"object\":\"chat.completion.chunk\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"MidBox LLM Replay Proxy records upstream responses once \"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"chatcmpl-midbox-demo-2\",\"object\":\"chat.completion.chunk\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"and replays them deterministically offline with credentials redacted.\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
			durationMs:  238,
			recordedOff: -time.Second,
		},
	}

	for _, sm := range samples {
		key := RequestKey(sm.method, sm.path, url.Values{}, []byte(sm.reqBody))
		model, isStream := extractLLMHints([]byte(sm.reqBody), sm.respCT)
		c := Cassette{
			Key:    key,
			Method: sm.method,
			Path:   sm.path,
			Model:  model,
			Stream: isStream,
			RequestHeaders: map[string][]string{
				"Authorization": {"[REDACTED]"},
				"Content-Type":  {"application/json"},
			},
			RequestBody: sm.reqBody,
			StatusCode:  http.StatusOK,
			ResponseHeader: map[string][]string{
				"Content-Type": {sm.respCT},
			},
			ResponseBodyB6: base64.StdEncoding.EncodeToString([]byte(sm.respBody)),
			DurationMs:     sm.durationMs,
			RecordedAt:     now.Add(sm.recordedOff),
		}
		if err := fsutil.WriteJSONAtomic(filepath.Join(s.dir, key+".json"), c, 0o644); err != nil {
			return nil, err
		}
	}
	items, _, err := s.ListCassettes("", "", 0, 50)
	return items, err
}

func validateCassetteKey(key string) (string, error) {
	clean := strings.TrimSpace(key)
	if clean == "" || strings.ContainsAny(clean, `/\`) || strings.Contains(clean, "..") {
		return "", fmt.Errorf("invalid cassette key %q", key)
	}
	return clean, nil
}

func snippetRunes(raw string, maxRunes int) string {
	collapsed := strings.Join(strings.Fields(raw), " ")
	runes := []rune(collapsed)
	if len(runes) <= maxRunes {
		return collapsed
	}
	return string(runes[:maxRunes]) + "…"
}
