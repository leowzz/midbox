package smoke

import (
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSmokeLlmProxy(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("data: {\"delta\":\"hello\"}\n\ndata: [DONE]\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"smoke-1","model":"deepseek-flash","choices":[{"message":{"content":"smoke-ok"}}]}`))
	}))
	defer upstream.Close()

	env := startEnv(t)
	addr := env.startService(t, "llmproxy", map[string]any{
		"mode":         "auto",
		"upstream_url": upstream.URL,
	})
	baseURL := "http://" + addr
	httpsBaseURL := "https://" + addr

	payload := `{"model":"deepseek-flash","messages":[{"role":"user","content":"smoke"}]}`
	streamPayload := `{"model":"deepseek-flash","stream":true,"messages":[{"role":"user","content":"stream-smoke"}]}`

	var key1 string

	t.Run("record_redact_and_sse", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-smoke-secret-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("record POST: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("X-Midbox-Proxy") != "recorded" {
			t.Fatalf("expected 200 recorded, got %d hdr=%q body=%s", resp.StatusCode, resp.Header.Get("X-Midbox-Proxy"), string(b))
		}
		key1 = resp.Header.Get("X-Midbox-Cassette-Key")

		// Stream over same-port HTTPS via Auto-TLS
		tlsClient := &http.Client{
			Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
			Timeout:   5 * time.Second,
		}
		sreq, _ := http.NewRequest(http.MethodPost, httpsBaseURL+"/v1/chat/completions", strings.NewReader(streamPayload))
		sreq.Header.Set("Content-Type", "application/json")
		sreq.Header.Set("Authorization", "Bearer sk-smoke-secret-token")
		sresp, err := tlsClient.Do(sreq)
		if err != nil {
			t.Fatalf("HTTPS stream POST: %v", err)
		}
		sb, _ := io.ReadAll(sresp.Body)
		_ = sresp.Body.Close()
		if sresp.StatusCode != 200 || !strings.Contains(string(sb), "data: [DONE]") {
			t.Fatalf("unexpected stream response: status=%d body=%s", sresp.StatusCode, string(sb))
		}

		// Verify Authorization redacted via Inspector get
		det := env.inspect(t, "llmproxy", "get", map[string]any{"key": key1})
		reqHdrs, _ := det["request_headers"].(map[string]any)
		authVals, _ := reqHdrs["Authorization"].([]any)
		if len(authVals) != 1 || authVals[0] != "[REDACTED]" {
			t.Fatalf("expected Authorization=[REDACTED], got %+v", reqHdrs)
		}
	})

	t.Run("offline_replay_after_upstream_closed", func(t *testing.T) {
		upstream.Close()
		env.inspect(t, "llmproxy", "set_mode", map[string]any{"mode": "replay"})

		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer sk-fake-offline")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("replay POST: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("X-Midbox-Proxy") != "hit" || !strings.Contains(string(b), "smoke-ok") {
			t.Fatalf("expected offline hit, got status=%d hdr=%q body=%s", resp.StatusCode, resp.Header.Get("X-Midbox-Proxy"), string(b))
		}

		ov := env.inspect(t, "llmproxy", "overview", nil)
		if entries, _ := ov["entries"].(float64); entries < 2 {
			t.Fatalf("expected >=2 cassette entries, got %+v", ov)
		}
	})
}
