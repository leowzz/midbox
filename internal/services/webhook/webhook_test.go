package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func startTestService(t *testing.T, dataDir string, options map[string]any) *Service {
	t.Helper()
	svc := New().(*Service)
	tlsMgr, err := core.NewTLSManager("", "", "")
	if err != nil {
		t.Fatalf("new tls manager: %v", err)
	}
	if err := svc.Start(context.Background(), core.StartOptions{
		Project:   "test",
		Host:      "127.0.0.1",
		Port:      0,
		DataDir:   dataDir,
		Options:   options,
		TLSConfig: tlsMgr.ServerTLSConfig(),
	}); err != nil {
		t.Fatalf("start webhook service: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc
}

func TestWebhookCaptureRulesReplayAndWait(t *testing.T) {
	svc := startTestService(t, t.TempDir(), map[string]any{
		"max_requests":   20,
		"default_status": 201,
		"default_body":   `{"caught":true}`,
	})
	baseURL := "http://" + svc.Addr()

	// 1. Default catch-all capture
	resp, err := http.Post(baseURL+"/orders/created?env=dev", "application/json", strings.NewReader(`{"order_id":"ord_101","total":99}`))
	if err != nil {
		t.Fatalf("POST default: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 201 || string(bodyBytes) != `{"caught":true}` {
		t.Fatalf("unexpected default response: status=%d body=%q", resp.StatusCode, string(bodyBytes))
	}
	id := resp.Header.Get("X-Midbox-Webhook-ID")
	if id == "" {
		t.Fatalf("expected X-Midbox-Webhook-ID header")
	}

	// Verify detail via Inspect
	gotRaw, err := svc.Inspect(context.Background(), "get", map[string]any{"id": id})
	if err != nil {
		t.Fatalf("inspect get: %v", err)
	}
	detail := gotRaw.(RequestDetail)
	if detail.Method != "POST" || detail.Path != "/orders/created" || detail.RawQuery != "env=dev" {
		t.Fatalf("unexpected detail: %+v", detail)
	}
	if !strings.Contains(detail.BodyJSON, `"order_id": "ord_101"`) {
		t.Fatalf("expected pretty JSON body, got %q", detail.BodyJSON)
	}

	// 2. HTTPS on the same port via AutoTLS
	httpsClient := &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
		Timeout:   5 * time.Second,
	}
	httpsResp, err := httpsClient.Post("https://"+svc.Addr()+"/tls/ping", "text/plain", strings.NewReader("hello-tls"))
	if err != nil {
		t.Fatalf("HTTPS request failed: %v", err)
	}
	_ = httpsResp.Body.Close()
	tlsID := httpsResp.Header.Get("X-Midbox-Webhook-ID")
	tlsDetailRaw, err := svc.Inspect(context.Background(), "get", map[string]any{"id": tlsID})
	if err != nil {
		t.Fatalf("inspect get tls: %v", err)
	}
	if !tlsDetailRaw.(RequestDetail).TLS {
		t.Fatalf("expected TLS=true on captured HTTPS request")
	}

	// 3. Rule with fail_first_n = 2 and delay_ms = 25
	saveRes, err := svc.Inspect(context.Background(), "save_rule", map[string]any{
		"name":         "Retry Flaky Hook",
		"enabled":      true,
		"method":       "POST",
		"path_pattern": "/hooks/flaky/*",
		"match_type":   "wildcard",
		"status_code":  200,
		"body":         `{"recovered":true}`,
		"delay_ms":     25,
		"fail_first_n": 2,
		"fail_status":  503,
	})
	if err != nil {
		t.Fatalf("save_rule: %v", err)
	}
	ruleID := saveRes.(map[string]any)["rule"].(Rule).ID

	for attempt := 1; attempt <= 3; attempt++ {
		t0 := time.Now()
		r, err := http.Post(baseURL+"/hooks/flaky/job-1", "application/json", strings.NewReader(`{"attempt":1}`))
		if err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
		b, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if time.Since(t0) < 20*time.Millisecond {
			t.Fatalf("expected >= 20ms artificial delay on attempt %d", attempt)
		}
		if attempt <= 2 && r.StatusCode != 503 {
			t.Fatalf("attempt %d expected 503, got %d body=%s", attempt, r.StatusCode, string(b))
		}
		if attempt == 3 && (r.StatusCode != 200 || string(b) != `{"recovered":true}`) {
			t.Fatalf("attempt 3 expected 200 recovered, got %d body=%s", r.StatusCode, string(b))
		}
	}

	// Reset rule hits -> fails again on next request
	if _, err := svc.Inspect(context.Background(), "reset_rule", map[string]any{"id": ruleID}); err != nil {
		t.Fatalf("reset_rule: %v", err)
	}
	rAfterReset, err := http.Post(baseURL+"/hooks/flaky/job-2", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("post after reset: %v", err)
	}
	_ = rAfterReset.Body.Close()
	if rAfterReset.StatusCode != 503 {
		t.Fatalf("expected 503 after reset_rule, got %d", rAfterReset.StatusCode)
	}

	// 4. Echo / Challenge rule
	if _, err := svc.Inspect(context.Background(), "save_rule", map[string]any{
		"name":         "Echo Challenge",
		"enabled":      true,
		"method":       "POST",
		"path_pattern": "/hooks/challenge",
		"match_type":   "exact",
		"status_code":  200,
		"echo_field":   "challenge",
	}); err != nil {
		t.Fatalf("save challenge rule: %v", err)
	}
	chResp, err := http.Post(baseURL+"/hooks/challenge", "application/json", strings.NewReader(`{"challenge":"abc_123"}`))
	if err != nil {
		t.Fatalf("challenge post: %v", err)
	}
	chBody, _ := io.ReadAll(chResp.Body)
	_ = chResp.Body.Close()
	if chResp.StatusCode != 200 || string(chBody) != `{"challenge":"abc_123"}` {
		t.Fatalf("unexpected challenge echo: status=%d body=%q", chResp.StatusCode, string(chBody))
	}

	// 5. Replay to downstream server
	var replayedMethod, replayedFrom, replayedBody string
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replayedMethod = r.Method
		replayedFrom = r.Header.Get("X-Midbox-Webhook-Replayed-From")
		b, _ := io.ReadAll(r.Body)
		replayedBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"replayed_ok":true}`))
	}))
	defer downstream.Close()

	repRes, err := svc.Inspect(context.Background(), "replay", map[string]any{
		"id":         id,
		"target_url": downstream.URL + "/replayed",
	})
	if err != nil {
		t.Fatalf("replay inspect: %v", err)
	}
	repMap := repRes.(map[string]any)
	repRec := repMap["replay"].(ReplayRecord)
	if repRec.StatusCode != 202 || replayedMethod != "POST" || replayedFrom != id || !strings.Contains(replayedBody, "ord_101") {
		t.Fatalf("unexpected replay outcome: rec=%+v method=%s from=%s body=%s", repRec, replayedMethod, replayedFrom, replayedBody)
	}

	// 6. Blocking wait wakes immediately when matching request arrives
	waitCh := make(chan any, 1)
	waitErrCh := make(chan error, 1)
	go func() {
		res, err := svc.Inspect(context.Background(), "wait", map[string]any{
			"path":       "/async/done",
			"method":     "POST",
			"timeout_ms": 3000,
		})
		if err != nil {
			waitErrCh <- err
			return
		}
		waitCh <- res
	}()

	time.Sleep(40 * time.Millisecond)
	_, err = http.Post(baseURL+"/async/done", "application/json", strings.NewReader(`{"job":"ok"}`))
	if err != nil {
		t.Fatalf("post async done: %v", err)
	}
	select {
	case err := <-waitErrCh:
		t.Fatalf("wait failed: %v", err)
	case res := <-waitCh:
		waited := res.(RequestDetail)
		if waited.Path != "/async/done" || !strings.Contains(waited.BodyText, `"job":"ok"`) {
			t.Fatalf("unexpected waited request: %+v", waited)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for wait goroutine")
	}
}

func TestWebhookSignaturesAndForwarding(t *testing.T) {
	// Test all signature verification schemes
	body := []byte(`{"id":"evt_1","amount":100}`)
	secret := "top_secret_key"

	// GitHub
	ghSig := "sha256=" + computeHMACHex([]byte(secret), body)
	ghRes := VerifySignature(map[string][]string{"X-Hub-Signature-256": {ghSig}}, body, secret, "auto")
	if ghRes == nil || !ghRes.Valid || ghRes.Scheme != "github" {
		t.Fatalf("expected valid github sig, got %+v", ghRes)
	}

	// Stripe
	ts := "1700000000"
	stripeSig := "t=" + ts + ",v1=" + computeHMACHex([]byte(secret), []byte(ts+"."+string(body)))
	stripeRes := VerifySignature(map[string][]string{"Stripe-Signature": {stripeSig}}, body, secret, "auto")
	if stripeRes == nil || !stripeRes.Valid || stripeRes.Scheme != "stripe" {
		t.Fatalf("expected valid stripe sig, got %+v", stripeRes)
	}

	// Svix / Standard Webhooks
	rawKey := []byte("svix-raw-secret-bytes")
	svixSecret := "whsec_" + base64.StdEncoding.EncodeToString(rawKey)
	mac := hmac.New(sha256.New, rawKey)
	_, _ = mac.Write([]byte("msg_1.1700000000." + string(body)))
	svixSig := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	svixRes := VerifySignature(map[string][]string{
		"Svix-Id":        {"msg_1"},
		"Svix-Timestamp": {"1700000000"},
		"Svix-Signature": {svixSig},
	}, body, svixSecret, "auto")
	if svixRes == nil || !svixRes.Valid || svixRes.Scheme != "svix" {
		t.Fatalf("expected valid svix sig, got %+v", svixRes)
	}

	// Bad signature produces Valid=false (diagnostic only)
	badRes := VerifySignature(map[string][]string{"X-Hub-Signature-256": {"sha256=deadbeef"}}, body, secret, "github")
	if badRes == nil || badRes.Valid {
		t.Fatalf("expected invalid sig, got %+v", badRes)
	}

	// Test live transparent forwarding + loop protection
	var receivedForwardPath string
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedForwardPath = r.URL.RequestURI()
		w.Header().Set("X-Downstream", "yes")
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"forwarded":"ok"}`))
	}))
	defer targetSrv.Close()

	svc := startTestService(t, t.TempDir(), nil)
	if _, err := svc.Inspect(context.Background(), "save_rule", map[string]any{
		"name":         "Forward To Local App",
		"enabled":      true,
		"path_pattern": "/proxy",
		"match_type":   "prefix",
		"forward_url":  targetSrv.URL,
	}); err != nil {
		t.Fatalf("save forward rule: %v", err)
	}

	resp, err := http.Post("http://"+svc.Addr()+"/proxy/events?a=1", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("forward request failed: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 202 || string(respBody) != `{"forwarded":"ok"}` || receivedForwardPath != "/proxy/events?a=1" {
		t.Fatalf("unexpected forward result: status=%d body=%q path=%q", resp.StatusCode, string(respBody), receivedForwardPath)
	}
}

func TestWebhookPersistenceAndEviction(t *testing.T) {
	dir := t.TempDir()
	svc := startTestService(t, dir, map[string]any{
		"max_requests": 10,
		"persist":      true,
	})

	if _, err := svc.Inspect(context.Background(), "save_rule", map[string]any{
		"name":         "Persisted Rule",
		"enabled":      true,
		"path_pattern": "/keep",
		"status_code":  202,
		"body":         `{"persisted":true}`,
	}); err != nil {
		t.Fatalf("save rule: %v", err)
	}

	// Send 12 requests; max_requests=10 should evict oldest 2.
	for i := 0; i < 12; i++ {
		payload, _ := json.Marshal(map[string]any{"seq": i})
		r, err := http.Post("http://"+svc.Addr()+"/keep", "application/json", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("post %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}

	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}

	// Restart against same DataDir and verify requests + rules survived.
	svc2 := startTestService(t, dir, map[string]any{
		"max_requests": 10,
		"persist":      true,
	})
	listRes, err := svc2.Inspect(context.Background(), "requests", map[string]any{"limit": 50})
	if err != nil {
		t.Fatalf("list after restart: %v", err)
	}
	reqs := listRes.(map[string]any)["requests"].([]RequestSummary)
	if len(reqs) != 10 {
		t.Fatalf("expected 10 persisted requests after eviction, got %d", len(reqs))
	}
	if !strings.Contains(reqs[0].BodyPreview, `"seq":11`) {
		t.Fatalf("expected newest request seq=11 first, got %q", reqs[0].BodyPreview)
	}

	rulesRes, err := svc2.Inspect(context.Background(), "rules", nil)
	if err != nil {
		t.Fatalf("rules after restart: %v", err)
	}
	rules := rulesRes.(map[string]any)["rules"].([]Rule)
	if len(rules) != 1 || rules[0].Name != "Persisted Rule" {
		t.Fatalf("expected persisted rule after restart, got %+v", rules)
	}
}

func TestWebhookTargetsMappingAutoForwardAndReplayLast(t *testing.T) {
	dir := t.TempDir()
	var receivedPaths []string
	var receivedTargetHeader string
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedPaths = append(receivedPaths, r.URL.RequestURI())
		receivedTargetHeader = r.Header.Get("X-Midbox-Target")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(202)
		_, _ = w.Write([]byte(`{"downstream":"ok"}`))
	}))
	defer downstream.Close()

	svc := startTestService(t, dir, map[string]any{"persist": true})

	// 1. Save a mapped target with strip + rewrite + auto_forward + fixed header
	saveRes, err := svc.Inspect(context.Background(), "save_target", map[string]any{
		"name":           "Billing API",
		"base_url":       downstream.URL,
		"path_prefix":    "/hooks/stripe",
		"strip_prefix":   "/hooks/stripe",
		"rewrite_prefix": "/api/v1/webhooks",
		"headers":        map[string]any{"X-Midbox-Target": "billing"},
		"is_default":     true,
		"auto_forward":   true,
	})
	if err != nil {
		t.Fatalf("save_target: %v", err)
	}
	savedTarget := saveRes.(map[string]any)["target"].(Target)

	// 2. Incoming request auto-forwards to rewritten path and records matched target
	resp, err := http.Post("http://"+svc.Addr()+"/hooks/stripe/events?env=dev", "application/json", strings.NewReader(`{"evt":"paid"}`))
	if err != nil {
		t.Fatalf("post stripe event: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 202 || string(b) != `{"downstream":"ok"}` {
		t.Fatalf("expected auto-forward 202 response, got status=%d body=%q", resp.StatusCode, string(b))
	}
	if len(receivedPaths) != 1 || receivedPaths[0] != "/api/v1/webhooks/events?env=dev" || receivedTargetHeader != "billing" {
		t.Fatalf("unexpected auto-forward delivery: paths=%v hdr=%q", receivedPaths, receivedTargetHeader)
	}

	// 3. Replay "last" with no target_url resolves mapped target automatically
	repRes, err := svc.Inspect(context.Background(), "replay", map[string]any{"id": "last"})
	if err != nil {
		t.Fatalf("replay last: %v", err)
	}
	rep := repRes.(map[string]any)["replay"].(ReplayRecord)
	if rep.StatusCode != 202 || rep.TargetID != savedTarget.ID || rep.TargetName != "Billing API" {
		t.Fatalf("unexpected auto-resolved replay: %+v", rep)
	}
	if len(receivedPaths) != 2 || receivedPaths[1] != "/api/v1/webhooks/events?env=dev" {
		t.Fatalf("expected second delivery to rewritten path, got %v", receivedPaths)
	}

	// 4. Restart and confirm targets.json persisted including last_status
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	svc2 := startTestService(t, dir, map[string]any{"persist": true})
	tRes, err := svc2.Inspect(context.Background(), "targets", nil)
	if err != nil {
		t.Fatalf("targets after restart: %v", err)
	}
	targets := tRes.(map[string]any)["targets"].([]Target)
	if len(targets) != 1 || targets[0].Name != "Billing API" || targets[0].LastStatus != 202 || !targets[0].IsDefault {
		t.Fatalf("expected persisted target with last_status=202, got %+v", targets)
	}
}
