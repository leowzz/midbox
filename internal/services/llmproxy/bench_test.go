package llmproxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/replay"
)

func BenchmarkRequestKeyCanonicalJSON(b *testing.B) {
	q := url.Values{
		"api-version": {"2025-01-01"},
		"stream":      {"false"},
	}
	body := []byte(`{"temperature":0.2,"model":"gpt-4o-mini","messages":[{"content":"ping","role":"user"}]}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = replay.RequestKey(http.MethodPost, "/v1/chat/completions", q, body)
	}
}

func BenchmarkReplayHitMemoryHandler(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-bench","model":"gpt-4o-mini","choices":[{"message":{"role":"assistant","content":"pong"}}]}`))
	}))
	defer upstream.Close()

	srv, err := replay.NewServer(replay.Config{
		UpstreamURL:      upstream.URL,
		CassetteDir:      b.TempDir(),
		Mode:             replay.ModeAuto,
		AllowEmptyUpAuto: true,
	})
	if err != nil {
		b.Fatal(err)
	}

	payload := []byte(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"ping"}]}`)
	// Warm record once, then switch to strict offline replay.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		b.Fatalf("warmup record failed: %d", rec.Code)
	}
	if _, err := srv.SetMode(replay.ModeReplay); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
		r.Header.Set("Content-Type", "application/json")
		srv.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			b.Fatalf("replay hit failed: %d", w.Code)
		}
	}
}

func BenchmarkHTTPReplayHitTCP(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-tcp","model":"gpt-4o-mini","choices":[{"message":{"role":"assistant","content":"pong"}}]}`))
	}))
	defer upstream.Close()

	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
		Options: map[string]any{
			"mode":         replay.ModeAuto,
			"upstream_url": upstream.URL,
		},
	}); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = svc.Stop(context.Background()) })

	endpoint := "http://" + svc.Addr() + "/v1/chat/completions"
	payload := []byte(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"tcp-bench"}]}`)
	client := &http.Client{}

	// Warm record once, then switch to offline replay.
	resp, err := client.Post(endpoint, "application/json", bytes.NewReader(payload))
	if err != nil {
		b.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b.Fatalf("warmup failed: %d", resp.StatusCode)
	}
	if _, err := svc.Inspect(context.Background(), "set_mode", map[string]any{"mode": replay.ModeReplay}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Post(endpoint, "application/json", bytes.NewReader(payload))
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("replay failed: %d", resp.StatusCode)
		}
	}
}
