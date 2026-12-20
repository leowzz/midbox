package home

import (
	"crypto/subtle"
	"encoding/json/v2"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var reasons = [...]string{"auth", "busy", "rate", "body", "format", "policy", "batch"}

type receiver struct {
	config    Config
	db        *store
	started   int64
	units     map[string]string
	ingest    chan struct{}
	observe   chan struct{}
	writeAuth string
	readAuth  string
	rejected  map[string]*atomic.Uint64
	rateMu    sync.Mutex
	window    time.Time
	requests  int
}

func newReceiver(c Config, db *store, write, read string) *receiver {
	s := &receiver{
		config: c, db: db, started: time.Now().Unix(), units: make(map[string]string),
		ingest: make(chan struct{}, c.MaxInflight), observe: make(chan struct{}, 2),
		writeAuth: "Bearer " + write, readAuth: "Bearer " + read, rejected: make(map[string]*atomic.Uint64),
	}
	for _, m := range c.Metrics {
		s.units[m.Name] = m.Unit
	}
	for _, key := range reasons {
		s.rejected[key] = new(atomic.Uint64)
	}
	return s
}

func (s *receiver) allow(now time.Time) bool {
	s.rateMu.Lock()
	defer s.rateMu.Unlock()
	if s.window.IsZero() || now.Sub(s.window) >= time.Second {
		s.window = now
		s.requests = 0
	}
	if s.requests >= s.config.RequestsPerSecond {
		return false
	}
	s.requests++
	return true
}

func authorized(r *http.Request, credential string) bool {
	h := r.Header.Values("Authorization")
	return len(h) == 1 && subtle.ConstantTimeCompare([]byte(h[0]), []byte(credential)) == 1
}

func (s *receiver) reject(w http.ResponseWriter, reason string, status int) {
	s.rejected[reason].Add(1)
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	http.Error(w, reason, status)
}

func (s *receiver) write(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !authorized(r, s.writeAuth) {
		s.reject(w, "auth", 401)
		return
	}
	if r.Method != http.MethodPost || r.RequestURI != "/v1/metrics" || r.Header.Get("Origin") != "" {
		s.reject(w, "policy", 400)
		return
	}
	if !s.allow(time.Now()) {
		s.reject(w, "rate", 429)
		return
	}
	select {
	case s.ingest <- struct{}{}:
		defer func() { <-s.ingest }()
	default:
		s.reject(w, "busy", 503)
		return
	}
	typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	encodings := r.Header.Values("Content-Encoding")
	if err != nil || typ != "application/json" || len(r.Header.Values("Content-Type")) != 1 ||
		len(encodings) > 1 || len(encodings) == 1 && !strings.EqualFold(encodings[0], "identity") {
		s.reject(w, "format", 415)
		return
	}
	if r.ContentLength > int64(s.config.MaxBodyBytes) {
		s.reject(w, "body", 413)
		return
	}
	buf, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(s.config.MaxBodyBytes)))
	if err != nil {
		s.reject(w, "body", 413)
		return
	}
	pts, reason := decodePoints(buf, s.units, s.config.MaxBatchPoints)
	if reason != "" {
		s.reject(w, reason, 400)
		return
	}
	if r.Context().Err() != nil || s.db.add(time.Now(), pts) != nil {
		s.reject(w, "busy", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, "{}")
}

func (s *receiver) snapshot() Status {
	c := s.config
	out := Status{
		Version: 1, Target: c.Target, Owner: c.Owner, Source: c.Source, StartedAt: s.started,
		RetentionMinutes: c.RetentionMinutes, MaxBodyBytes: c.MaxBodyBytes, MaxBatchPoints: c.MaxBatchPoints,
		RequestsPerSecond: c.RequestsPerSecond, MaxInflight: c.MaxInflight, CheckpointSeconds: c.CheckpointSeconds,
		CheckpointMaxBytes: maxCheckpointBytes, RejectedRequests: make(map[string]uint64, len(reasons)),
	}
	for key, n := range s.rejected {
		out.RejectedRequests[key] = n.Load()
	}
	s.db.fill(time.Now(), &out)
	return out
}

func (s *receiver) read(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !authorized(r, s.readAuth) {
		http.Error(w, "unauthorized", 401)
		return
	}
	if r.Method != http.MethodGet || r.RequestURI != "/v1/status" || r.Header.Get("Origin") != "" || r.ContentLength != 0 {
		http.Error(w, "expected status request", 400)
		return
	}
	select {
	case s.observe <- struct{}{}:
		defer func() { <-s.observe }()
	default:
		http.Error(w, "busy", 503)
		return
	}
	body, err := json.Marshal(s.snapshot())
	if err != nil || len(body) > maxCheckpointBytes {
		http.Error(w, "status unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}
