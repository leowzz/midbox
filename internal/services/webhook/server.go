package webhook

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	forwardHopHeader = "X-Midbox-Webhook-Hop"
	maxForwardHops   = 3
)

type connCtxKey struct{}

func withRequestConn(ctx context.Context, c net.Conn) context.Context {
	return context.WithValue(ctx, connCtxKey{}, c)
}

func isRequestTLS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	if c, ok := r.Context().Value(connCtxKey{}).(net.Conn); ok {
		return core.IsTLSConn(c)
	}
	return false
}

type webhookHandler struct {
	store       *webhookStore
	maxBodySize int64
	defaultResp DefaultResponseConfig
	httpClient  *http.Client
	logger      *core.ServiceLogger

	totalOps         atomic.Int64
	requestsReceived atomic.Int64
	errorCount       atomic.Int64
}

func newWebhookHandler(store *webhookStore, maxBodyMB int, defaultResp DefaultResponseConfig, logger *core.ServiceLogger) *webhookHandler {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // Dev-only local replay/forwarding
	}
	return &webhookHandler{
		store:       store,
		maxBodySize: int64(clampInt(maxBodyMB, 1, 64)) * 1024 * 1024,
		defaultResp: defaultResp,
		httpClient: &http.Client{
			Timeout:   15 * time.Second,
			Transport: tr,
		},
		logger: logger,
	}
}

func (h *webhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	h.totalOps.Add(1)
	h.requestsReceived.Add(1)

	rawBody, truncated, readErr := readBoundedBody(r.Body, h.maxBodySize)
	if r.Body != nil {
		_ = r.Body.Close()
	}
	if readErr != nil {
		h.errorCount.Add(1)
		http.Error(w, "failed to read request body: "+readErr.Error(), http.StatusBadRequest)
		return
	}

	reqHeaders := cloneStringSliceMap(r.Header)
	reqQuery := cloneStringSliceMap(r.URL.Query())
	reqPath := r.URL.Path
	if reqPath == "" {
		reqPath = "/"
	}

	rule, hitNum := h.store.MatchAndConsumeRule(r.Method, reqPath)
	mappedTarget, hasMappedTarget := h.store.MatchTargetByPath(reqPath)

	// Optional artificial delay (honors request cancellation / service shutdown).
	if rule != nil && rule.DelayMs > 0 {
		timer := time.NewTimer(time.Duration(rule.DelayMs) * time.Millisecond)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
	}

	// Optional observational signature check (never blocks acceptance).
	var sigCheck *SignatureCheck
	if rule != nil && rule.Secret != "" {
		sigCheck = VerifySignature(reqHeaders, rawBody, rule.Secret, rule.SigScheme)
	}

	// Resolve response via rule (Rule takes precedence over Target.AutoForward) or target auto-forward or default.
	statusCode := h.defaultResp.StatusCode
	contentType := h.defaultResp.ContentType
	respBody := h.defaultResp.Body
	respHeaders := http.Header{}
	var forwardedTo string
	var forwardStatus int
	var forwardErr string

	execForward := func(targetURL string, extraHeaders map[string]string, trackTargetID string) {
		forwardedTo = targetURL
		fStatus, fHdrs, fBody, fErr := h.forwardRequestToURL(r.Context(), r, rawBody, targetURL, extraHeaders)
		if fErr != nil {
			forwardErr = fErr.Error()
			h.errorCount.Add(1)
			statusCode = http.StatusBadGateway
			contentType = "application/json"
			respBody = fmt.Sprintf(`{"ok":false,"error":%q}`, forwardErr)
			if trackTargetID != "" {
				h.store.RecordTargetDelivery(trackTargetID, 0, forwardErr)
			}
		} else {
			forwardStatus = fStatus
			statusCode = fStatus
			copyResponseHeaders(respHeaders, fHdrs)
			contentType = respHeaders.Get("Content-Type")
			respBody = fBody
			if trackTargetID != "" {
				h.store.RecordTargetDelivery(trackTargetID, fStatus, "")
			}
		}
	}

	if rule != nil {
		var ruleTarget Target
		var hasRuleTarget bool
		if rule.TargetID != "" {
			ruleTarget, hasRuleTarget = h.store.FindTarget(rule.TargetID)
		}
		if hasRuleTarget {
			if destURL, err := BuildTargetURL(ruleTarget, reqPath, r.URL.RawQuery); err == nil {
				execForward(destURL, ruleTarget.Headers, ruleTarget.ID)
			} else {
				forwardErr = err.Error()
				statusCode = http.StatusBadGateway
				contentType = "application/json"
				respBody = fmt.Sprintf(`{"ok":false,"error":%q}`, forwardErr)
			}
		} else if rule.ForwardURL != "" {
			if destURL, err := resolveForwardURL(rule.ForwardURL, r.URL); err == nil {
				execForward(destURL, nil, "")
			} else {
				forwardErr = err.Error()
				statusCode = http.StatusBadGateway
				contentType = "application/json"
				respBody = fmt.Sprintf(`{"ok":false,"error":%q}`, forwardErr)
			}
		} else {
			for k, v := range rule.Headers {
				respHeaders.Set(k, v)
			}
			if rule.FailFirstN > 0 && hitNum <= int64(rule.FailFirstN) {
				statusCode = rule.FailStatus
				if statusCode < 100 || statusCode > 599 {
					statusCode = http.StatusInternalServerError
				}
				contentType = rule.ContentType
				if rule.FailBody != "" {
					respBody = rule.FailBody
				} else {
					respBody = fmt.Sprintf(`{"ok":false,"injected_failure":true,"attempt":%d,"fail_first_n":%d}`, hitNum, rule.FailFirstN)
				}
			} else if echoBody, echoCT, echoed := ExtractEchoResponse(rule.EchoField, r.URL.Query(), rawBody); echoed {
				statusCode = rule.StatusCode
				contentType = echoCT
				respBody = echoBody
			} else {
				statusCode = rule.StatusCode
				contentType = rule.ContentType
				respBody = rule.Body
			}
		}
	} else if hasMappedTarget && mappedTarget.AutoForward {
		if destURL, err := BuildTargetURL(mappedTarget, reqPath, r.URL.RawQuery); err == nil {
			execForward(destURL, mappedTarget.Headers, mappedTarget.ID)
		}
	}

	if contentType != "" && respHeaders.Get("Content-Type") == "" {
		respHeaders.Set("Content-Type", contentType)
	}
	if respHeaders.Get("X-Midbox-Webhook") == "" {
		respHeaders.Set("X-Midbox-Webhook", "caught")
	}

	durationMs := time.Since(start).Milliseconds()

	detail := RequestDetail{
		RequestSummary: RequestSummary{
			Method:        r.Method,
			Path:          reqPath,
			RawQuery:      r.URL.RawQuery,
			Host:          r.Host,
			RemoteAddr:    r.RemoteAddr,
			ContentType:   r.Header.Get("Content-Type"),
			BodyTruncated: truncated,
			TLS:           isRequestTLS(r),
			StatusCode:    statusCode,
			DurationMs:    durationMs,
			ForwardedTo:   forwardedTo,
			ForwardStatus: forwardStatus,
			ForwardError:  forwardErr,
			Signature:     sigCheck,
			ReceivedAt:    time.Now().UTC(),
		},
		Query:           reqQuery,
		Headers:         reqHeaders,
		ResponseHeaders: cloneStringSliceMap(respHeaders),
		ResponseBody:    truncateString(respBody, maxStoredRespBytes),
	}
	if rule != nil {
		detail.RuleID = rule.ID
		detail.RuleName = rule.Name
	}
	if hasMappedTarget {
		detail.MatchedTargetID = mappedTarget.ID
		detail.MatchedTargetName = mappedTarget.Name
	}

	stored, err := h.store.AddRequest(detail, rawBody)
	if err != nil {
		h.errorCount.Add(1)
		if h.logger != nil {
			h.logger.Warn("webhook.store", "failed to persist webhook request", map[string]any{"error": err.Error()})
		}
	} else {
		respHeaders.Set("X-Midbox-Webhook-ID", stored.ID)
	}

	if statusCode >= 500 {
		h.errorCount.Add(1)
	}

	for k, vals := range respHeaders {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(statusCode)
	if r.Method != http.MethodHead && respBody != "" {
		_, _ = io.WriteString(w, respBody)
	}
}

func (h *webhookHandler) forwardRequestToURL(ctx context.Context, orig *http.Request, rawBody []byte, targetURL string, extraHeaders map[string]string) (int, http.Header, string, error) {
	hops := 0
	if hopVal := orig.Header.Get(forwardHopHeader); hopVal != "" {
		_, _ = fmt.Sscanf(hopVal, "%d", &hops)
	}
	if hops >= maxForwardHops {
		return 0, nil, "", fmt.Errorf("forwarding loop detected (%d hops)", hops)
	}

	req, err := http.NewRequestWithContext(ctx, orig.Method, targetURL, bytes.NewReader(rawBody))
	if err != nil {
		return 0, nil, "", err
	}
	copyRequestHeaders(req.Header, orig.Header)
	for k, v := range extraHeaders {
		if tk := strings.TrimSpace(k); tk != "" {
			req.Header.Set(tk, v)
		}
	}
	req.Header.Set(forwardHopHeader, fmt.Sprintf("%d", hops+1))

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer resp.Body.Close()

	bodyBytes, _, err := readBoundedBody(resp.Body, maxStoredRespBytes)
	if err != nil {
		return 0, nil, "", err
	}
	return resp.StatusCode, resp.Header, string(bodyBytes), nil
}

// ReplayOptions controls how a captured request is replayed.
type ReplayOptions struct {
	ID              string
	TargetIDOrName  string
	TargetURL       string
	MethodOverride  string
	HeaderOverrides map[string]string
	BodyOverride    *string
}

// ReplayRequest replays a captured webhook to an explicit URL, a named/ID Target,
// or the automatically resolved destination for that request.
func (h *webhookHandler) ReplayRequest(ctx context.Context, ro ReplayOptions) (ReplayRecord, RequestDetail, error) {
	reqID := strings.TrimSpace(ro.ID)
	if strings.EqualFold(reqID, "last") || strings.EqualFold(reqID, "latest") {
		reqID = h.store.LatestRequestID()
		if reqID == "" {
			return ReplayRecord{}, RequestDetail{}, fmt.Errorf("no captured webhook requests to replay")
		}
	}
	detail, rawBody, err := h.store.GetRequest(reqID)
	if err != nil {
		return ReplayRecord{}, RequestDetail{}, err
	}

	targetURL := strings.TrimSpace(ro.TargetURL)
	var targetID, targetName string
	var targetHeaders map[string]string

	if targetURL == "" && strings.TrimSpace(ro.TargetIDOrName) != "" {
		tgt, ok := h.store.FindTarget(ro.TargetIDOrName)
		if !ok {
			return ReplayRecord{}, RequestDetail{}, fmt.Errorf("target %q not found", ro.TargetIDOrName)
		}
		built, err := BuildTargetURL(tgt, detail.Path, detail.RawQuery)
		if err != nil {
			return ReplayRecord{}, RequestDetail{}, err
		}
		targetURL = built
		targetID = tgt.ID
		targetName = tgt.Name
		targetHeaders = tgt.Headers
	} else if targetURL == "" {
		resolved := h.store.ResolveTargetForRequest(detail)
		if resolved == nil || resolved.URL == "" {
			return ReplayRecord{}, RequestDetail{}, fmt.Errorf("no target_url provided and no matching or default target configured")
		}
		targetURL = resolved.URL
		targetID = resolved.TargetID
		targetName = resolved.TargetName
		if targetID != "" {
			if tgt, ok := h.store.FindTarget(targetID); ok {
				targetHeaders = tgt.Headers
			}
		}
	} else if strings.TrimSpace(ro.TargetIDOrName) != "" {
		if tgt, ok := h.store.FindTarget(ro.TargetIDOrName); ok {
			targetID = tgt.ID
			targetName = tgt.Name
			targetHeaders = tgt.Headers
		}
	}

	if _, err := url.ParseRequestURI(targetURL); err != nil {
		return ReplayRecord{}, RequestDetail{}, fmt.Errorf("invalid target_url: %w", err)
	}

	method := strings.ToUpper(strings.TrimSpace(ro.MethodOverride))
	if method == "" {
		method = detail.Method
	}
	payload := rawBody
	if ro.BodyOverride != nil {
		payload = []byte(*ro.BodyOverride)
	}

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bytes.NewReader(payload))
	if err != nil {
		return ReplayRecord{}, RequestDetail{}, err
	}
	copyRequestHeaders(req.Header, http.Header(detail.Headers))
	for k, v := range targetHeaders {
		if tk := strings.TrimSpace(k); tk != "" {
			req.Header.Set(tk, v)
		}
	}
	for k, v := range ro.HeaderOverrides {
		if tk := strings.TrimSpace(k); tk != "" {
			req.Header.Set(tk, v)
		}
	}
	req.Header.Set("X-Midbox-Webhook-Replayed-From", reqID)

	rec := ReplayRecord{
		TargetID:   targetID,
		TargetName: targetName,
		TargetURL:  targetURL,
		Method:     method,
		ReplayedAt: time.Now().UTC(),
	}

	resp, doErr := h.httpClient.Do(req)
	rec.DurationMs = time.Since(start).Milliseconds()
	if doErr != nil {
		rec.Error = doErr.Error()
		h.errorCount.Add(1)
	} else {
		defer resp.Body.Close()
		rec.StatusCode = resp.StatusCode
		rec.ResponseHeaders = cloneStringSliceMap(resp.Header)
		respBytes, _, _ := readBoundedBody(resp.Body, maxStoredRespBytes)
		rec.ResponseBody = string(respBytes)
	}

	if targetID != "" {
		h.store.RecordTargetDelivery(targetID, rec.StatusCode, rec.Error)
	}

	h.totalOps.Add(1)
	updated, err := h.store.AppendReplay(reqID, rec)
	if err != nil {
		return rec, RequestDetail{}, err
	}
	return rec, updated, nil
}

func resolveForwardURL(targetBase string, origURL *url.URL) (string, error) {
	u, err := url.Parse(strings.TrimSpace(targetBase))
	if err != nil {
		return "", fmt.Errorf("invalid forward_url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("forward_url must use http or https scheme")
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = origURL.Path
	}
	if u.RawQuery == "" && origURL.RawQuery != "" {
		u.RawQuery = origURL.RawQuery
	}
	return u.String(), nil
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, bool, error) {
	if r == nil {
		return nil, false, nil
	}
	lr := io.LimitReader(r, limit+1)
	data, err := io.ReadAll(lr)
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return data[:limit], true, nil
	}
	return data, false, nil
}

func copyRequestHeaders(dst, src http.Header) {
	for k, vals := range src {
		if isHopByHopHeader(k) || strings.EqualFold(k, "Host") || strings.EqualFold(k, "Content-Length") {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		if isHopByHopHeader(k) || strings.EqualFold(k, "Content-Length") {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isHopByHopHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

func truncateString(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return s[:maxBytes]
}
