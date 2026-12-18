package smoke

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSmokeWebhook(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "webhook", map[string]any{
		"max_requests":   100,
		"max_body_mb":    4,
		"default_status": 200,
		"default_body":   `{"ok":true}`,
		"persist":        true,
	})
	baseURL := "http://" + addr
	httpsBaseURL := "https://" + addr

	var persistedID string

	t.Run("protocol/http_https_rules_and_signatures", func(t *testing.T) {
		// 1. Default catch-all HTTP POST
		resp, err := http.Post(baseURL+"/hooks/orders?source=smoke", "application/json", strings.NewReader(`{"order_id":"ord_smoke_1","amount":199}`))
		if err != nil {
			t.Fatalf("POST webhook: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 || string(body) != `{"ok":true}` {
			t.Fatalf("unexpected default response: status=%d body=%q", resp.StatusCode, string(body))
		}
		persistedID = resp.Header.Get("X-Midbox-Webhook-ID")
		if persistedID == "" {
			t.Fatalf("missing X-Midbox-Webhook-ID header")
		}

		// 2. Same-port HTTPS via MidBox Dev Root CA
		tlsClient := &http.Client{
			Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
			Timeout:   5 * time.Second,
		}
		tlsResp, err := tlsClient.Post(httpsBaseURL+"/hooks/secure", "application/json", strings.NewReader(`{"secure":true}`))
		if err != nil {
			t.Fatalf("HTTPS POST webhook: %v", err)
		}
		_, _ = io.Copy(io.Discard, tlsResp.Body)
		_ = tlsResp.Body.Close()
		tlsID := tlsResp.Header.Get("X-Midbox-Webhook-ID")
		tlsDetail := env.inspect(t, "webhook", "get", map[string]any{"id": tlsID})
		if tlsFlag, _ := tlsDetail["tls"].(bool); !tlsFlag {
			t.Fatalf("expected tls=true on HTTPS request, got %+v", tlsDetail)
		}

		// 3. Configure rule with fail_first_n=1 + signature check
		secret := "smoke_gh_secret"
		env.inspect(t, "webhook", "save_rule", map[string]any{
			"name":         "GitHub Flaky Rule",
			"enabled":      true,
			"method":       "POST",
			"path_pattern": "/hooks/github/*",
			"match_type":   "wildcard",
			"status_code":  202,
			"body":         `{"accepted":true}`,
			"fail_first_n": 1,
			"fail_status":  503,
			"secret":       secret,
			"sig_scheme":   "github",
		})

		payload := `{"ref":"refs/heads/main","smoke":true}`
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(payload))
		sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

		sendSigned := func() (int, string, string) {
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/hooks/github/push", strings.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Hub-Signature-256", sig)
			r, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("signed post: %v", err)
			}
			b, _ := io.ReadAll(r.Body)
			_ = r.Body.Close()
			return r.StatusCode, string(b), r.Header.Get("X-Midbox-Webhook-ID")
		}

		st1, _, id1 := sendSigned()
		if st1 != 503 {
			t.Fatalf("first hit expected 503 (fail_first_n=1), got %d", st1)
		}
		st2, b2, _ := sendSigned()
		if st2 != 202 || b2 != `{"accepted":true}` {
			t.Fatalf("second hit expected 202 accepted, got status=%d body=%q", st2, b2)
		}

		sigDetail := env.inspect(t, "webhook", "get", map[string]any{"id": id1})
		sigObj, _ := sigDetail["signature"].(map[string]any)
		if sigObj == nil || sigObj["valid"] != true || sigObj["scheme"] != "github" {
			t.Fatalf("expected valid github signature diagnostic, got %+v", sigDetail["signature"])
		}

		// 4. Challenge echo rule
		env.inspect(t, "webhook", "save_rule", map[string]any{
			"name":         "Challenge Echo",
			"enabled":      true,
			"method":       "POST",
			"path_pattern": "/hooks/challenge",
			"match_type":   "exact",
			"status_code":  200,
			"echo_field":   "challenge",
		})
		chResp, err := http.Post(baseURL+"/hooks/challenge", "application/json", strings.NewReader(`{"challenge":"tok_991"}`))
		if err != nil {
			t.Fatalf("challenge post: %v", err)
		}
		chBody, _ := io.ReadAll(chResp.Body)
		_ = chResp.Body.Close()
		if chResp.StatusCode != 200 || string(chBody) != `{"challenge":"tok_991"}` {
			t.Fatalf("unexpected challenge response: status=%d body=%q", chResp.StatusCode, string(chBody))
		}
	})

	t.Run("inspector/wait_replay_seed_and_stats", func(t *testing.T) {
		// Blocking wait wakes when matching request arrives
		waitDone := make(chan map[string]any, 1)
		go func() {
			res := env.inspect(t, "webhook", "wait", map[string]any{
				"path":       "/hooks/async-complete",
				"method":     "POST",
				"timeout_ms": 5000,
			})
			waitDone <- res
		}()
		time.Sleep(50 * time.Millisecond)
		r, err := http.Post(baseURL+"/hooks/async-complete", "application/json", strings.NewReader(`{"done":true}`))
		if err != nil {
			t.Fatalf("post async-complete: %v", err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()

		select {
		case waited := <-waitDone:
			if waited["path"] != "/hooks/async-complete" {
				t.Fatalf("unexpected waited payload: %+v", waited)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for webhook wait action")
		}

		// Replay captured request to downstream mock
		downstreamPaths := make([]string, 0, 2)
		downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			downstreamPaths = append(downstreamPaths, r.URL.Path)
			w.WriteHeader(204)
		}))
		defer downstream.Close()

		// Save a persistent mapped target and test 1-click auto-resolved replay ("last")
		env.inspect(t, "webhook", "save_target", map[string]any{
			"name":           "Orders Local",
			"base_url":       downstream.URL,
			"path_prefix":    "/hooks/async-complete",
			"strip_prefix":   "/hooks",
			"rewrite_prefix": "/internal",
			"is_default":     true,
		})
		autoRepRes := env.inspect(t, "webhook", "replay", map[string]any{"id": "last"})
		autoRepObj, _ := autoRepRes["replay"].(map[string]any)
		if autoRepObj == nil || int(autoRepObj["status_code"].(float64)) != 204 || autoRepObj["target_name"] != "Orders Local" {
			t.Fatalf("unexpected auto-resolved replay result: %+v", autoRepRes)
		}

		repRes := env.inspect(t, "webhook", "replay", map[string]any{
			"id":         persistedID,
			"target_url": downstream.URL + "/replayed",
		})
		repObj, _ := repRes["replay"].(map[string]any)
		if len(downstreamPaths) != 2 || downstreamPaths[0] != "/internal/async-complete" || repObj == nil || int(repObj["status_code"].(float64)) != 204 {
			t.Fatalf("unexpected replay result: paths=%v res=%+v", downstreamPaths, repRes)
		}

		// Seed demo & stats
		seedRes := env.inspect(t, "webhook", "seed_demo", nil)
		if int(seedRes["count"].(float64)) < 4 {
			t.Fatalf("expected >=4 seeded webhooks, got %+v", seedRes)
		}
		stats := env.inspect(t, "webhook", "stats", nil)
		if int(stats["total_requests"].(float64)) < 8 {
			t.Fatalf("expected >=8 total requests in stats, got %+v", stats)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		env.restartService(t, "webhook")

		got := env.inspect(t, "webhook", "get", map[string]any{"id": persistedID})
		if got["path"] != "/hooks/orders" || !strings.Contains(got["body_text"].(string), "ord_smoke_1") {
			t.Fatalf("persisted webhook request not recovered after restart: %+v", got)
		}

		rulesRes := env.inspect(t, "webhook", "rules", nil)
		rulesList, _ := rulesRes["rules"].([]any)
		if len(rulesList) < 2 {
			t.Fatalf("expected persisted rules after restart, got %+v", rulesRes)
		}
	})
}
