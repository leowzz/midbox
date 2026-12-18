package webhook

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func BenchmarkRuleMatch(b *testing.B) {
	rule := NormalizeRule(Rule{
		Name:        "Stripe Wildcard",
		Enabled:     true,
		Method:      "POST",
		PathPattern: "/hooks/stripe/*/events",
		MatchType:   "wildcard",
		StatusCode:  200,
	})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !MatchRule(rule, "POST", "/hooks/stripe/v2/events") {
			b.Fatal("expected rule match")
		}
	}
}

func BenchmarkVerifySignatureStripe(b *testing.B) {
	body := []byte(`{"id":"evt_bench_01","type":"payment_intent.succeeded","data":{"object":{"amount":4900,"currency":"usd"}}}`)
	secret := "whsec_bench_secret"
	ts := "1734500000"
	sig := "t=" + ts + ",v1=" + computeHMACHex([]byte(secret), []byte(ts+"."+string(body)))
	headers := map[string][]string{"Stripe-Signature": {sig}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := VerifySignature(headers, body, secret, "stripe")
		if res == nil || !res.Valid {
			b.Fatal("expected valid stripe signature")
		}
	}
}

func BenchmarkWebhookIngestMemory(b *testing.B) {
	store, err := newWebhookStore("", 1000, false, nil)
	if err != nil {
		b.Fatalf("new store: %v", err)
	}
	defer store.Close()

	h := newWebhookHandler(store, 4, DefaultResponseConfig{
		StatusCode:  http.StatusOK,
		ContentType: "application/json",
		Body:        `{"ok":true}`,
	}, nil)

	payload := []byte(`{"event":"order.paid","order_id":"ord_1001","amount":4900,"currency":"usd"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:9789/hooks/orders", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}

func BenchmarkWebhookHTTPCapture(b *testing.B) {
	svc := New().(*Service)
	tlsMgr, err := core.NewTLSManager("", "", "")
	if err != nil {
		b.Fatalf("new tls manager: %v", err)
	}
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    0,
		Options: map[string]any{
			"max_requests": 1000,
			"persist":      false,
		},
		TLSConfig: tlsMgr.ServerTLSConfig(),
	}); err != nil {
		b.Fatalf("start service: %v", err)
	}
	defer svc.Stop(context.Background())

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 16,
			TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 5 * time.Second,
	}
	defer client.CloseIdleConnections()

	targetURL := "http://" + svc.Addr() + "/hooks/orders"
	payload := []byte(`{"event":"order.paid","order_id":"ord_1001","amount":4900}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Post(targetURL, "application/json", bytes.NewReader(payload))
		if err != nil {
			b.Fatalf("post: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b.Fatalf("unexpected status %d", resp.StatusCode)
		}
	}
}
