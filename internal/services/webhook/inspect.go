package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

// Inspect implements core.Inspector for the MidBox Webhook Workbench and CLI.
func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	s.mu.Lock()
	running := s.running.Load()
	handler := s.handler
	store := s.store
	opts := s.opts
	maxRequests := s.maxRequests
	maxBodyMB := s.maxBodyMB
	defaultStatus := s.defaultStatus
	defaultBody := s.defaultBody
	defaultCT := s.defaultContentType
	persist := s.persist
	startedAt := s.startedAt
	boundAddr := ""
	if s.listener != nil {
		boundAddr = s.listener.Addr().String()
	}
	s.mu.Unlock()

	if !running || handler == nil || store == nil {
		return nil, fmt.Errorf("webhook service is not running")
	}

	switch action {
	case "requests":
		f := ListFilter{
			Query:      optString(params, "q", ""),
			Method:     optString(params, "method", ""),
			Path:       optString(params, "path", ""),
			StatusCode: optInt(params, "status", 0),
			RuleID:     optString(params, "rule_id", ""),
			Limit:      optInt(params, "limit", 50),
			Offset:     optInt(params, "offset", 0),
		}
		items, total, matched := store.ListRequests(f)
		return map[string]any{
			"requests": items,
			"total":    total,
			"matched":  matched,
			"limit":    f.Limit,
			"offset":   f.Offset,
		}, nil

	case "get":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		detail, _, err := store.GetRequest(id)
		if err != nil {
			return nil, err
		}
		return detail, nil

	case "wait":
		timeoutMs := clampInt(optInt(params, "timeout_ms", 10000), 100, 120000)
		waitCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
		defer cancel()
		req, err := store.Wait(waitCtx, WaitFilter{
			Query:   optString(params, "q", ""),
			Method:  optString(params, "method", ""),
			Path:    optString(params, "path", ""),
			SinceID: strings.TrimSpace(optString(params, "since_id", "")),
		})
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, fmt.Errorf("timed out after %dms waiting for matching webhook request", timeoutMs)
			}
			return nil, err
		}
		return req, nil

	case "delete":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		deleted, err := store.DeleteRequest(id)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "deleted", "id": id, "deleted": deleted}, nil

	case "clear":
		deleted, err := store.ClearRequests()
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "cleared", "deleted": deleted}, nil

	case "replay":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		targetURL := optString(params, "target_url", "")
		targetRef := optString(params, "target_id", "")
		if targetRef == "" {
			targetRef = optString(params, "target", "")
		}
		methodOverride := optString(params, "method", "")
		headersOverride := optStringMap(params, "headers")
		var bodyOverride *string
		if raw, exists := params["body"]; exists && raw != nil {
			if str, ok := raw.(string); ok {
				bodyOverride = &str
			}
		}
		rec, updated, err := handler.ReplayRequest(ctx, ReplayOptions{
			ID:              id,
			TargetIDOrName:  targetRef,
			TargetURL:       targetURL,
			MethodOverride:  methodOverride,
			HeaderOverrides: headersOverride,
			BodyOverride:    bodyOverride,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status":  "replayed",
			"replay":  rec,
			"request": updated,
		}, nil

	case "targets":
		list := store.ListTargets()
		return map[string]any{"targets": list, "total": len(list)}, nil

	case "save_target":
		tgt := parseTargetFromParams(params)
		saved, err := store.SaveTarget(tgt)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "saved", "target": saved}, nil

	case "delete_target":
		idOrName := strings.TrimSpace(optString(params, "id", ""))
		if idOrName == "" {
			idOrName = strings.TrimSpace(optString(params, "name", ""))
		}
		if idOrName == "" {
			return nil, fmt.Errorf("missing id")
		}
		deleted, err := store.DeleteTarget(idOrName)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "deleted", "id": idOrName, "deleted": deleted}, nil

	case "set_default_target":
		idOrName := strings.TrimSpace(optString(params, "id", ""))
		if idOrName == "" {
			idOrName = strings.TrimSpace(optString(params, "name", ""))
		}
		if idOrName == "" {
			return nil, fmt.Errorf("missing id")
		}
		saved, err := store.SetDefaultTarget(idOrName)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "updated", "target": saved}, nil

	case "send_test":
		return s.sendTestRequest(ctx, handler, boundAddr, opts, params)

	case "rules":
		rules := store.ListRules()
		return map[string]any{"rules": rules, "total": len(rules)}, nil

	case "save_rule":
		rule := parseRuleFromParams(params)
		saved, err := store.SaveRule(rule)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "saved", "rule": saved}, nil

	case "delete_rule":
		id := strings.TrimSpace(optString(params, "id", ""))
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		deleted, err := store.DeleteRule(id)
		if err != nil {
			return nil, err
		}
		handler.totalOps.Add(1)
		return map[string]any{"status": "deleted", "id": id, "deleted": deleted}, nil

	case "reset_rule":
		id := strings.TrimSpace(optString(params, "id", ""))
		reset, err := store.ResetRuleHits(id)
		if err != nil {
			return nil, err
		}
		return map[string]any{"status": "reset", "id": id, "reset_count": reset}, nil

	case "verify_signature":
		id := strings.TrimSpace(optString(params, "id", ""))
		secret := optString(params, "secret", "")
		scheme := optString(params, "scheme", "auto")
		if id == "" {
			return nil, fmt.Errorf("missing id")
		}
		if strings.TrimSpace(secret) == "" {
			return nil, fmt.Errorf("missing secret")
		}
		detail, rawBody, err := store.GetRequest(id)
		if err != nil {
			return nil, err
		}
		check := VerifySignature(detail.Headers, rawBody, secret, scheme)
		return map[string]any{"id": id, "signature": check}, nil

	case "seed_demo":
		ids, err := s.seedDemo(store, handler)
		if err != nil {
			return nil, err
		}
		return map[string]any{"status": "seeded", "count": len(ids), "ids": ids}, nil

	case "stats":
		totalReqs, totalRules, totalTargets, storageBytes := store.Stats()
		uptime := int64(0)
		if !startedAt.IsZero() {
			uptime = int64(time.Since(startedAt).Seconds())
		}
		return map[string]any{
			"total_requests":       totalReqs,
			"total_rules":          totalRules,
			"total_targets":        totalTargets,
			"storage_bytes":        storageBytes,
			"connections":          s.conns.Load(),
			"total_ops":            handler.totalOps.Load(),
			"ops_per_sec":          float64(s.opsPerSec.Load()) / 100.0,
			"error_count":          handler.errorCount.Load(),
			"requests_received":    handler.requestsReceived.Load(),
			"uptime_seconds":       uptime,
			"host":                 opts.Host,
			"port":                 opts.Port,
			"max_requests":         maxRequests,
			"max_body_mb":          maxBodyMB,
			"default_status":       defaultStatus,
			"default_content_type": defaultCT,
			"default_body":         defaultBody,
			"persist":              persist,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported webhook inspect action %q", action)
	}
}

func (s *Service) sendTestRequest(ctx context.Context, h *webhookHandler, boundAddr string, opts core.StartOptions, params map[string]any) (any, error) {
	method := strings.ToUpper(strings.TrimSpace(optString(params, "method", http.MethodPost)))
	if method == "" {
		method = http.MethodPost
	}
	reqPath := strings.TrimSpace(optString(params, "path", "/hooks/test"))
	if reqPath == "" {
		reqPath = "/hooks/test"
	}
	if !strings.HasPrefix(reqPath, "/") {
		reqPath = "/" + reqPath
	}
	ct := strings.TrimSpace(optString(params, "content_type", "application/json"))
	body := optString(params, "body", `{"event":"test.ping","source":"midbox-console"}`)
	headers := optStringMap(params, "headers")

	hostAddr := boundAddr
	if hostAddr == "" {
		hostAddr = net.JoinHostPort(opts.Host, strconv.Itoa(opts.Port))
	}
	if strings.HasPrefix(hostAddr, "0.0.0.0:") || strings.HasPrefix(hostAddr, "[::]:") {
		_, port, _ := net.SplitHostPort(hostAddr)
		hostAddr = net.JoinHostPort("127.0.0.1", port)
	}

	target := "http://" + hostAddr + reqPath
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewBufferString(body))
	if err != nil {
		return nil, err
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	respBytes, _, _ := readBoundedBody(resp.Body, maxStoredRespBytes)
	return map[string]any{
		"status":        "sent",
		"id":            resp.Header.Get("X-Midbox-Webhook-ID"),
		"status_code":   resp.StatusCode,
		"response_body": string(respBytes),
	}, nil
}

func parseRuleFromParams(params map[string]any) Rule {
	enabled := true
	if _, exists := params["enabled"]; exists {
		enabled = optBool(params, "enabled", true)
	}
	return Rule{
		ID:          strings.TrimSpace(optString(params, "id", "")),
		Name:        optString(params, "name", ""),
		Enabled:     enabled,
		Method:      optString(params, "method", "*"),
		PathPattern: optString(params, "path_pattern", "/"),
		MatchType:   optString(params, "match_type", "prefix"),
		StatusCode:  optInt(params, "status_code", 200),
		ContentType: optString(params, "content_type", "application/json"),
		Headers:     optStringMap(params, "headers"),
		Body:        optString(params, "body", `{"ok":true}`),
		DelayMs:     optInt(params, "delay_ms", 0),
		FailFirstN:  optInt(params, "fail_first_n", 0),
		FailStatus:  optInt(params, "fail_status", 500),
		FailBody:    optString(params, "fail_body", ""),
		EchoField:   optString(params, "echo_field", ""),
		TargetID:    optString(params, "target_id", ""),
		ForwardURL:  optString(params, "forward_url", ""),
		Secret:      optString(params, "secret", ""),
		SigScheme:   optString(params, "sig_scheme", ""),
	}
}

func parseTargetFromParams(params map[string]any) Target {
	return Target{
		ID:            strings.TrimSpace(optString(params, "id", "")),
		Name:          optString(params, "name", ""),
		BaseURL:       optString(params, "base_url", ""),
		PathPrefix:    optString(params, "path_prefix", ""),
		StripPrefix:   optString(params, "strip_prefix", ""),
		RewritePrefix: optString(params, "rewrite_prefix", ""),
		Headers:       optStringMap(params, "headers"),
		IsDefault:     optBool(params, "is_default", false),
		AutoForward:   optBool(params, "auto_forward", false),
	}
}

func (s *Service) seedDemo(store *webhookStore, handler *webhookHandler) ([]string, error) {
	now := time.Now().UTC()

	if len(store.ListTargets()) == 0 {
		_, _ = store.SaveTarget(Target{
			Name:          "Billing API",
			BaseURL:       "http://127.0.0.1:8081",
			PathPrefix:    "/hooks/stripe",
			StripPrefix:   "/hooks/stripe",
			RewritePrefix: "/api/v1/webhooks/stripe",
			Headers:       map[string]string{"X-Midbox-Target": "billing-api"},
			IsDefault:     true,
		})
		_, _ = store.SaveTarget(Target{
			Name:          "GitHub Bot",
			BaseURL:       "http://127.0.0.1:8082",
			PathPrefix:    "/hooks/github",
			StripPrefix:   "/hooks/github",
			RewritePrefix: "/callbacks/github",
		})
	}

	if len(store.ListRules()) == 0 {
		_, _ = store.SaveRule(Rule{
			Name:        "Stripe Payment Events",
			Enabled:     true,
			Method:      "POST",
			PathPattern: "/hooks/stripe",
			MatchType:   "prefix",
			StatusCode:  200,
			ContentType: "application/json",
			Body:        `{"received":true}`,
			Secret:      "whsec_midbox_demo",
			SigScheme:   "stripe",
		})
		_, _ = store.SaveRule(Rule{
			Name:        "Challenge Verification Echo",
			Enabled:     true,
			Method:      "POST",
			PathPattern: "/hooks/challenge",
			MatchType:   "exact",
			StatusCode:  200,
			ContentType: "application/json",
			EchoField:   "challenge",
		})
	}

	stripeBody := []byte(`{"id":"evt_3QMidBox891","type":"payment_intent.succeeded","data":{"object":{"id":"pi_90812","amount":4900,"currency":"usd","customer":"cus_acme_01"}}}`)
	stripeTS := strconv.FormatInt(now.Add(-4*time.Minute).Unix(), 10)
	stripeMAC := hmac.New(sha256.New, []byte("whsec_midbox_demo"))
	_, _ = stripeMAC.Write([]byte(stripeTS + "." + string(stripeBody)))
	stripeSig := fmt.Sprintf("t=%s,v1=%s", stripeTS, hex.EncodeToString(stripeMAC.Sum(nil)))

	ghBody := []byte(`{"ref":"refs/heads/main","repository":{"full_name":"acme/billing-api"},"pusher":{"name":"leo"},"commits":[{"id":"7a9c12e","message":"feat: add idempotent webhook retry"}]}`)
	ghMAC := hmac.New(sha256.New, []byte("gh_demo_secret"))
	_, _ = ghMAC.Write(ghBody)
	ghSig := "sha256=" + hex.EncodeToString(ghMAC.Sum(nil))

	challengeBody := []byte(`{"type":"url_verification","challenge":"mbx_challenge_94812","token":"dev-token"}`)
	alertBody := []byte(`{"status":"firing","alert":"CheckoutWebhookTimeout","service":"order-worker","attempt":2,"error":"upstream 503"}`)

	samples := []struct {
		detail RequestDetail
		raw    []byte
	}{
		{
			detail: RequestDetail{
				RequestSummary: RequestSummary{
					Method:      "POST",
					Path:        "/hooks/github/push",
					Host:        "127.0.0.1:9789",
					RemoteAddr:  "127.0.0.1:51204",
					ContentType: "application/json",
					StatusCode:  202,
					DurationMs:  2,
					ReceivedAt:  now.Add(-12 * time.Minute),
					Signature:   &SignatureCheck{Scheme: "github", Header: "X-Hub-Signature-256", Valid: true, Checked: true, Reason: "matched HMAC-SHA256"},
				},
				Headers: map[string][]string{
					"Content-Type":        {"application/json"},
					"X-GitHub-Event":      {"push"},
					"X-GitHub-Delivery":   {"8b2f0e1a-midbox-demo"},
					"X-Hub-Signature-256": {ghSig},
				},
				ResponseHeaders: map[string][]string{"Content-Type": {"application/json"}},
				ResponseBody:    `{"accepted":true}`,
			},
			raw: ghBody,
		},
		{
			detail: RequestDetail{
				RequestSummary: RequestSummary{
					Method:      "POST",
					Path:        "/hooks/challenge",
					Host:        "127.0.0.1:9789",
					RemoteAddr:  "127.0.0.1:51218",
					ContentType: "application/json",
					StatusCode:  200,
					DurationMs:  1,
					RuleName:    "Challenge Verification Echo",
					ReceivedAt:  now.Add(-8 * time.Minute),
				},
				Headers:         map[string][]string{"Content-Type": {"application/json"}, "User-Agent": {"Lark-Event-Bot/1.0"}},
				ResponseHeaders: map[string][]string{"Content-Type": {"application/json"}},
				ResponseBody:    `{"challenge":"mbx_challenge_94812"}`,
			},
			raw: challengeBody,
		},
		{
			detail: RequestDetail{
				RequestSummary: RequestSummary{
					Method:      "POST",
					Path:        "/hooks/stripe/events",
					Host:        "127.0.0.1:9789",
					RemoteAddr:  "127.0.0.1:51241",
					ContentType: "application/json",
					StatusCode:  200,
					DurationMs:  3,
					RuleName:    "Stripe Payment Events",
					ReceivedAt:  now.Add(-4 * time.Minute),
					Signature:   &SignatureCheck{Scheme: "stripe", Header: "Stripe-Signature", Valid: true, Checked: true, Reason: "matched Stripe v1 signature"},
				},
				Headers: map[string][]string{
					"Content-Type":     {"application/json"},
					"Stripe-Signature": {stripeSig},
					"User-Agent":       {"Stripe/1.0"},
				},
				ResponseHeaders: map[string][]string{"Content-Type": {"application/json"}},
				ResponseBody:    `{"received":true}`,
			},
			raw: stripeBody,
		},
		{
			detail: RequestDetail{
				RequestSummary: RequestSummary{
					Method:      "POST",
					Path:        "/hooks/alerts/retry-test",
					RawQuery:    "env=dev&attempt=2",
					Host:        "127.0.0.1:9789",
					RemoteAddr:  "127.0.0.1:51299",
					ContentType: "application/json",
					StatusCode:  500,
					DurationMs:  120,
					ReceivedAt:  now.Add(-1 * time.Minute),
				},
				Query:           map[string][]string{"env": {"dev"}, "attempt": {"2"}},
				Headers:         map[string][]string{"Content-Type": {"application/json"}, "X-Request-Id": {"req-retry-002"}},
				ResponseHeaders: map[string][]string{"Content-Type": {"application/json"}},
				ResponseBody:    `{"ok":false,"injected_failure":true,"attempt":2,"fail_first_n":2}`,
			},
			raw: alertBody,
		},
	}

	ids := make([]string, 0, len(samples))
	for _, sample := range samples {
		stored, err := store.AddRequest(sample.detail, sample.raw)
		if err != nil {
			return ids, err
		}
		ids = append(ids, stored.ID)
		handler.totalOps.Add(1)
		handler.requestsReceived.Add(1)
	}
	return ids, nil
}
