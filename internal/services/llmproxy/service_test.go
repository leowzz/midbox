package llmproxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/leo/midbox/internal/core"
	"github.com/leo/midbox/internal/replay"
)

func TestServiceRecordRedactOfflineReplayAndInspect(t *testing.T) {
	var upstreamHits int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"cmpl-1","model":"deepseek-flash","choices":[{"message":{"content":"ok"}}]}`))
	}))
	defer upstream.Close()

	dataDir := t.TempDir()
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: map[string]any{
			"mode":         replay.ModeAuto,
			"upstream_url": upstream.URL,
		},
	})
	if err != nil {
		t.Fatalf("start llmproxy: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	baseURL := "http://" + svc.Addr()
	payload := `{"model":"deepseek-flash","messages":[{"role":"user","content":"hello"}]}`

	// 1. First call records from upstream and redacts Authorization on disk.
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-unit-test-secret-value")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("first call: %v", err)
	}
	body1, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Midbox-Proxy") != "recorded" {
		t.Fatalf("expected 200 recorded, got %d header=%q body=%s", resp.StatusCode, resp.Header.Get("X-Midbox-Proxy"), string(body1))
	}
	key := resp.Header.Get("X-Midbox-Cassette-Key")
	rawCassette, err := os.ReadFile(filepath.Join(dataDir, "cassettes", key+".json"))
	if err != nil {
		t.Fatalf("read cassette: %v", err)
	}
	if strings.Contains(string(rawCassette), "sk-unit-test-secret-value") {
		t.Fatalf("secret leaked into cassette file!")
	}

	// 2. Switch to strict offline replay mode and close upstream.
	upstream.Close()
	if _, err := svc.Inspect(context.Background(), "set_mode", map[string]any{"mode": "replay"}); err != nil {
		t.Fatalf("set_mode replay: %v", err)
	}

	req2, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader([]byte(payload)))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer dummy")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("replay call: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || resp2.Header.Get("X-Midbox-Proxy") != "hit" || string(body2) != string(body1) {
		t.Fatalf("unexpected replay response: status=%d hdr=%q body=%s", resp2.StatusCode, resp2.Header.Get("X-Midbox-Proxy"), string(body2))
	}
	if upstreamHits != 1 {
		t.Fatalf("expected exactly 1 upstream hit, got %d", upstreamHits)
	}

	// 3. Verify Inspector actions: overview, cassettes, get, send_test, seed_demo, delete, clear.
	ov, err := svc.Inspect(context.Background(), "overview", nil)
	if err != nil {
		t.Fatalf("inspect overview: %v", err)
	}
	if ov.(map[string]any)["entries"].(int) != 1 {
		t.Fatalf("expected 1 cassette entry, got %+v", ov)
	}
	det, err := svc.Inspect(context.Background(), "get", map[string]any{"key": key})
	if err != nil {
		t.Fatalf("inspect get: %v", err)
	}
	if det.(*replay.CassetteDetail).Model != "deepseek-flash" {
		t.Fatalf("expected model deepseek-flash, got %+v", det)
	}
	if _, err := svc.Inspect(context.Background(), "seed_demo", nil); err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	if _, err := svc.Inspect(context.Background(), "delete", map[string]any{"key": key}); err != nil {
		t.Fatalf("delete cassette: %v", err)
	}
	clr, err := svc.Inspect(context.Background(), "clear", nil)
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	if clr.(map[string]any)["deleted"].(int) < 2 {
		t.Fatalf("expected >=2 deleted cassettes, got %+v", clr)
	}
}

func TestServiceStartsWithEmptyUpstreamInAutoMode(t *testing.T) {
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("expected auto mode with empty upstream to start cleanly, got: %v", err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	res, err := svc.Inspect(context.Background(), "send_test", map[string]any{
		"method": "POST",
		"path":   "/v1/chat/completions",
		"body":   `{"model":"deepseek-flash","messages":[{"role":"user","content":"miss"}]}`,
	})
	if err != nil {
		t.Fatalf("send_test: %v", err)
	}
	m := res.(map[string]any)
	if m["status_code"].(int) != http.StatusBadGateway || m["proxy_state"].(string) != "miss" {
		t.Fatalf("expected 502 miss, got %+v", m)
	}
}
