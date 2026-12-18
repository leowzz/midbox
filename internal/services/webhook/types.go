package webhook

import (
	"strconv"
	"strings"
	"time"
)

// SignatureCheck records diagnostic verification of a webhook signature header.
// Verification is strictly observational: MidBox never rejects incoming webhooks.
type SignatureCheck struct {
	Scheme  string `json:"scheme"`            // hmac-sha256 | github | stripe | svix | auto
	Header  string `json:"header,omitempty"`  // Matched header name
	Valid   bool   `json:"valid"`             // Whether computed signature matched
	Reason  string `json:"reason,omitempty"`  // Human-readable diagnostic note
	Checked bool   `json:"checked,omitempty"` // True when verification was actually executed
}

// ReplayRecord tracks an outbound replay execution for a captured webhook request.
type ReplayRecord struct {
	ID              string              `json:"id"`
	TargetID        string              `json:"target_id,omitempty"`
	TargetName      string              `json:"target_name,omitempty"`
	TargetURL       string              `json:"target_url"`
	Method          string              `json:"method"`
	StatusCode      int                 `json:"status_code"`
	DurationMs      int64               `json:"duration_ms"`
	ResponseHeaders map[string][]string `json:"response_headers,omitempty"`
	ResponseBody    string              `json:"response_body,omitempty"`
	Error           string              `json:"error,omitempty"`
	ReplayedAt      time.Time           `json:"replayed_at"`
}

// Target represents a persisted local/intranet destination service and optional path mapping.
type Target struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	BaseURL       string            `json:"base_url"`
	PathPrefix    string            `json:"path_prefix,omitempty"`
	StripPrefix   string            `json:"strip_prefix,omitempty"`
	RewritePrefix string            `json:"rewrite_prefix,omitempty"`
	Headers       map[string]string `json:"headers,omitempty"`
	IsDefault     bool              `json:"is_default,omitempty"`
	AutoForward   bool              `json:"auto_forward,omitempty"`
	LastUsedAt    *time.Time        `json:"last_used_at,omitempty"`
	LastStatus    int               `json:"last_status,omitempty"`
	LastError     string            `json:"last_error,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

// ResolvedTarget is the computed default replay destination for a captured request.
type ResolvedTarget struct {
	TargetID   string `json:"target_id,omitempty"`
	TargetName string `json:"target_name,omitempty"`
	URL        string `json:"url"`
	Reason     string `json:"reason"` // mapped | last_replay | default | recent
}

// RequestSummary is the compact list item stored in index.jsonl and returned by list queries.
type RequestSummary struct {
	ID                string          `json:"id"`
	Method            string          `json:"method"`
	Path              string          `json:"path"`
	RawQuery          string          `json:"raw_query,omitempty"`
	Host              string          `json:"host,omitempty"`
	RemoteAddr        string          `json:"remote_addr,omitempty"`
	ContentType       string          `json:"content_type,omitempty"`
	BodySize          int64           `json:"body_size"`
	BodyTruncated     bool            `json:"body_truncated,omitempty"`
	BodyPreview       string          `json:"body_preview,omitempty"`
	TLS               bool            `json:"tls,omitempty"`
	StatusCode        int             `json:"status_code"`
	DurationMs        int64           `json:"duration_ms"`
	RuleID            string          `json:"rule_id,omitempty"`
	RuleName          string          `json:"rule_name,omitempty"`
	MatchedTargetID   string          `json:"matched_target_id,omitempty"`
	MatchedTargetName string          `json:"matched_target_name,omitempty"`
	ForwardedTo       string          `json:"forwarded_to,omitempty"`
	ForwardStatus     int             `json:"forward_status,omitempty"`
	ForwardError      string          `json:"forward_error,omitempty"`
	Signature         *SignatureCheck `json:"signature,omitempty"`
	ReplayCount       int             `json:"replay_count,omitempty"`
	ReceivedAt        time.Time       `json:"received_at"`
}

// RequestDetail extends RequestSummary with full headers, query params, bodies, and replay history.
type RequestDetail struct {
	RequestSummary
	Query           map[string][]string `json:"query,omitempty"`
	Headers         map[string][]string `json:"headers,omitempty"`
	BodyText        string              `json:"body_text,omitempty"`
	BodyJSON        string              `json:"body_json,omitempty"`
	BodyBase64      string              `json:"body_base64,omitempty"`
	IsBinary        bool                `json:"is_binary,omitempty"`
	ResponseHeaders map[string][]string `json:"response_headers,omitempty"`
	ResponseBody    string              `json:"response_body,omitempty"`
	Replays         []ReplayRecord      `json:"replays,omitempty"`
	ResolvedTarget  *ResolvedTarget     `json:"resolved_target,omitempty"`
}

// Rule configures custom response, fault injection, challenge echo, forwarding, or signature diagnostics.
type Rule struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Enabled     bool              `json:"enabled"`
	Method      string            `json:"method,omitempty"`       // Empty or "*" matches any method
	PathPattern string            `json:"path_pattern"`           // e.g. "/stripe/*", "/hooks/order"
	MatchType   string            `json:"match_type,omitempty"`   // prefix | exact | wildcard (default: prefix)
	StatusCode  int               `json:"status_code"`            // Default 200
	ContentType string            `json:"content_type,omitempty"` // Default application/json
	Headers     map[string]string `json:"headers,omitempty"`
	Body        string            `json:"body,omitempty"`
	DelayMs     int               `json:"delay_ms,omitempty"`     // Artificial response latency (0-30000 ms)
	FailFirstN  int               `json:"fail_first_n,omitempty"` // Return FailStatus for first N hits
	FailStatus  int               `json:"fail_status,omitempty"`  // Status code while failing (default 500)
	FailBody    string            `json:"fail_body,omitempty"`    // Response body while failing
	EchoField   string            `json:"echo_field,omitempty"`   // Echo query param or JSON field (e.g. "challenge")
	TargetID    string            `json:"target_id,omitempty"`    // Optional saved Target ID for forwarding
	ForwardURL  string            `json:"forward_url,omitempty"`  // Optional live transparent forwarding target
	Secret      string            `json:"secret,omitempty"`       // Optional secret for diagnostic signature check
	SigScheme   string            `json:"sig_scheme,omitempty"`   // auto | hmac-sha256 | github | stripe | svix
	Hits        int64             `json:"hits"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
}

// ListFilter filters captured webhook requests.
type ListFilter struct {
	Query      string
	Method     string
	Path       string
	StatusCode int
	RuleID     string
	Limit      int
	Offset     int
}

// WaitFilter specifies criteria for blocking until a matching webhook request arrives.
type WaitFilter struct {
	Query   string
	Method  string
	Path    string
	SinceID string
}

// DefaultResponseConfig holds fallback response settings when no rule matches.
type DefaultResponseConfig struct {
	StatusCode  int
	ContentType string
	Body        string
}

func clampInt(val, minVal, maxVal int) int {
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func optString(m map[string]any, key, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if str, ok := v.(string); ok {
			return str
		}
	}
	return def
}

func optBool(m map[string]any, key string, def bool) bool {
	if m == nil {
		return def
	}
	if v, ok := m[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return def
}

func optInt(m map[string]any, key string, def int) int {
	if m == nil {
		return def
	}
	v, ok := m[key]
	if !ok {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case uint64:
		return int(n)
	case float64:
		return int(n)
	case string:
		if parsed, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
			return parsed
		}
	}
	return def
}

func optStringMap(m map[string]any, key string) map[string]string {
	if m == nil {
		return nil
	}
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	out := map[string]string{}
	switch typed := raw.(type) {
	case map[string]string:
		for k, v := range typed {
			if tk := strings.TrimSpace(k); tk != "" {
				out[tk] = v
			}
		}
	case map[string]any:
		for k, v := range typed {
			if tk := strings.TrimSpace(k); tk != "" && v != nil {
				if s, ok := v.(string); ok {
					out[tk] = s
				}
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneStringSliceMap(in map[string][]string) map[string][]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]string, len(in))
	for k, vals := range in {
		cp := make([]string, len(vals))
		copy(cp, vals)
		out[k] = cp
	}
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
