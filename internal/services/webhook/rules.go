package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
)

// NormalizeRule fills default values and sanitizes user-provided rule fields.
func NormalizeRule(r Rule) Rule {
	r.Name = strings.TrimSpace(r.Name)
	r.Method = strings.ToUpper(strings.TrimSpace(r.Method))
	if r.Method == "ANY" || r.Method == "ALL" {
		r.Method = "*"
	}
	r.PathPattern = strings.TrimSpace(r.PathPattern)
	if r.PathPattern == "" {
		r.PathPattern = "/"
	} else if !strings.HasPrefix(r.PathPattern, "/") {
		r.PathPattern = "/" + r.PathPattern
	}

	switch strings.ToLower(strings.TrimSpace(r.MatchType)) {
	case "exact":
		r.MatchType = "exact"
	case "wildcard":
		r.MatchType = "wildcard"
	default:
		if strings.ContainsAny(r.PathPattern, "*?") {
			r.MatchType = "wildcard"
		} else {
			r.MatchType = "prefix"
		}
	}

	if r.StatusCode < 100 || r.StatusCode > 599 {
		r.StatusCode = http.StatusOK
	}
	r.ContentType = strings.TrimSpace(r.ContentType)
	if r.ContentType == "" {
		r.ContentType = "application/json"
	}
	r.DelayMs = clampInt(r.DelayMs, 0, 30000)
	if r.FailFirstN < 0 {
		r.FailFirstN = 0
	}
	if r.FailFirstN > 0 && (r.FailStatus < 100 || r.FailStatus > 599) {
		r.FailStatus = http.StatusInternalServerError
	}
	r.EchoField = strings.TrimSpace(r.EchoField)
	r.TargetID = strings.TrimSpace(r.TargetID)
	r.ForwardURL = strings.TrimSpace(r.ForwardURL)
	r.SigScheme = strings.ToLower(strings.TrimSpace(r.SigScheme))
	if r.SigScheme == "" && r.Secret != "" {
		r.SigScheme = "auto"
	}
	if r.Name == "" {
		methodLabel := r.Method
		if methodLabel == "" || methodLabel == "*" {
			methodLabel = "ANY"
		}
		r.Name = fmt.Sprintf("%s %s", methodLabel, r.PathPattern)
	}
	return r
}

// MatchRule reports whether an incoming HTTP method and path satisfy the rule.
func MatchRule(r Rule, method, reqPath string) bool {
	if !r.Enabled {
		return false
	}
	if r.Method != "" && r.Method != "*" && !strings.EqualFold(r.Method, method) {
		return false
	}
	return matchPathPattern(r.MatchType, r.PathPattern, reqPath)
}

func matchPathPattern(matchType, pattern, reqPath string) bool {
	if pattern == "" || pattern == "/" && matchType == "prefix" {
		return true
	}
	switch matchType {
	case "exact":
		return reqPath == pattern
	case "wildcard":
		return wildcardMatch(pattern, reqPath)
	default: // prefix
		if reqPath == pattern {
			return true
		}
		if strings.HasSuffix(pattern, "/") {
			return strings.HasPrefix(reqPath, pattern)
		}
		return strings.HasPrefix(reqPath, pattern+"/")
	}
}

// wildcardMatch supports '*' (matching any sequence including '/') and '?' (single char).
func wildcardMatch(pattern, s string) bool {
	if !strings.Contains(pattern, "*") {
		ok, err := path.Match(pattern, s)
		return err == nil && ok
	}
	px, sx := 0, 0
	starIdx, matchIdx := -1, 0
	for sx < len(s) {
		if px < len(pattern) && (pattern[px] == '?' || pattern[px] == s[sx]) {
			px++
			sx++
		} else if px < len(pattern) && pattern[px] == '*' {
			starIdx = px
			matchIdx = sx
			px++
		} else if starIdx != -1 {
			px = starIdx + 1
			matchIdx++
			sx = matchIdx
		} else {
			return false
		}
	}
	for px < len(pattern) && pattern[px] == '*' {
		px++
	}
	return px == len(pattern)
}

// ExtractEchoResponse builds a challenge/echo response when EchoField is configured.
// It checks query parameters first, then top-level or dot-separated JSON body fields.
func ExtractEchoResponse(field string, query url.Values, rawBody []byte) (string, string, bool) {
	field = strings.TrimSpace(field)
	if field == "" {
		return "", "", false
	}
	if vals, ok := query[field]; ok && len(vals) > 0 {
		return vals[0], "text/plain; charset=utf-8", true
	}
	if len(rawBody) == 0 {
		return "", "", false
	}
	var obj map[string]any
	if err := json.Unmarshal(rawBody, &obj); err != nil {
		return "", "", false
	}
	val, found := lookupJSONField(obj, field)
	if !found {
		return "", "", false
	}
	out, err := json.Marshal(map[string]any{field: val})
	if err != nil {
		return "", "", false
	}
	return string(out), "application/json", true
}

func lookupJSONField(obj map[string]any, dotted string) (any, bool) {
	parts := strings.Split(dotted, ".")
	var cur any = obj
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := m[p]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// VerifySignature runs observational signature verification against common webhook schemes.
// Supported schemes: auto, hmac-sha256, github, stripe, svix.
func VerifySignature(headers map[string][]string, rawBody []byte, secret, scheme string) *SignatureCheck {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return nil
	}
	scheme = strings.ToLower(strings.TrimSpace(scheme))
	if scheme == "" {
		scheme = "auto"
	}

	if scheme == "auto" {
		switch {
		case getHeaderCI(headers, "Stripe-Signature") != "":
			scheme = "stripe"
		case getHeaderCI(headers, "X-Hub-Signature-256") != "":
			scheme = "github"
		case getHeaderCI(headers, "Svix-Signature") != "" || getHeaderCI(headers, "Webhook-Signature") != "":
			scheme = "svix"
		default:
			scheme = "hmac-sha256"
		}
	}

	switch scheme {
	case "github":
		return verifyGitHubSig(headers, rawBody, secret)
	case "stripe":
		return verifyStripeSig(headers, rawBody, secret)
	case "svix":
		return verifySvixSig(headers, rawBody, secret)
	default:
		return verifyGenericHMAC(headers, rawBody, secret)
	}
}

func verifyGitHubSig(headers map[string][]string, rawBody []byte, secret string) *SignatureCheck {
	hdr := getHeaderCI(headers, "X-Hub-Signature-256")
	res := &SignatureCheck{Scheme: "github", Header: "X-Hub-Signature-256", Checked: true}
	if hdr == "" {
		res.Reason = "missing X-Hub-Signature-256 header"
		return res
	}
	expected := "sha256=" + computeHMACHex([]byte(secret), rawBody)
	if hmac.Equal([]byte(strings.ToLower(strings.TrimSpace(hdr))), []byte(expected)) {
		res.Valid = true
		res.Reason = "matched HMAC-SHA256"
	} else {
		res.Reason = "digest mismatch"
	}
	return res
}

func verifyStripeSig(headers map[string][]string, rawBody []byte, secret string) *SignatureCheck {
	hdr := getHeaderCI(headers, "Stripe-Signature")
	res := &SignatureCheck{Scheme: "stripe", Header: "Stripe-Signature", Checked: true}
	if hdr == "" {
		res.Reason = "missing Stripe-Signature header"
		return res
	}
	var ts string
	var v1Sigs []string
	for _, part := range strings.Split(hdr, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			ts = kv[1]
		case "v1":
			v1Sigs = append(v1Sigs, strings.ToLower(kv[1]))
		}
	}
	if ts == "" || len(v1Sigs) == 0 {
		res.Reason = "missing t or v1 token in Stripe-Signature"
		return res
	}
	payload := make([]byte, 0, len(ts)+1+len(rawBody))
	payload = append(payload, ts...)
	payload = append(payload, '.')
	payload = append(payload, rawBody...)
	expected := computeHMACHex([]byte(secret), payload)
	for _, candidate := range v1Sigs {
		if hmac.Equal([]byte(candidate), []byte(expected)) {
			res.Valid = true
			res.Reason = "matched Stripe v1 signature"
			return res
		}
	}
	res.Reason = "Stripe v1 digest mismatch"
	return res
}

func verifySvixSig(headers map[string][]string, rawBody []byte, secret string) *SignatureCheck {
	sigHdrName := "Svix-Signature"
	sigHdr := getHeaderCI(headers, "Svix-Signature")
	idHdr := getHeaderCI(headers, "Svix-Id")
	tsHdr := getHeaderCI(headers, "Svix-Timestamp")
	if sigHdr == "" {
		sigHdrName = "Webhook-Signature"
		sigHdr = getHeaderCI(headers, "Webhook-Signature")
		idHdr = getHeaderCI(headers, "Webhook-Id")
		tsHdr = getHeaderCI(headers, "Webhook-Timestamp")
	}
	res := &SignatureCheck{Scheme: "svix", Header: sigHdrName, Checked: true}
	if sigHdr == "" || idHdr == "" || tsHdr == "" {
		res.Reason = "missing svix/standard-webhooks id, timestamp, or signature headers"
		return res
	}
	keyBytes := []byte(secret)
	if strings.HasPrefix(secret, "whsec_") {
		if decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_")); err == nil {
			keyBytes = decoded
		}
	}
	signed := make([]byte, 0, len(idHdr)+len(tsHdr)+2+len(rawBody))
	signed = append(signed, idHdr...)
	signed = append(signed, '.')
	signed = append(signed, tsHdr...)
	signed = append(signed, '.')
	signed = append(signed, rawBody...)

	mac := hmac.New(sha256.New, keyBytes)
	_, _ = mac.Write(signed)
	expected := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	for _, token := range strings.Fields(sigHdr) {
		parts := strings.SplitN(token, ",", 2)
		if len(parts) == 2 && parts[0] == "v1" && hmac.Equal([]byte(parts[1]), []byte(expected)) {
			res.Valid = true
			res.Reason = "matched Standard Webhooks / Svix v1 signature"
			return res
		}
	}
	res.Reason = "Svix v1 signature mismatch"
	return res
}

func verifyGenericHMAC(headers map[string][]string, rawBody []byte, secret string) *SignatureCheck {
	candidates := []string{
		"X-Webhook-Signature",
		"X-Signature-256",
		"X-Signature",
		"X-Hub-Signature-256",
		"X-Hmac-Signature",
	}
	var hdrName, hdrVal string
	for _, name := range candidates {
		if v := getHeaderCI(headers, name); v != "" {
			hdrName = name
			hdrVal = v
			break
		}
	}
	res := &SignatureCheck{Scheme: "hmac-sha256", Header: hdrName, Checked: true}
	if hdrVal == "" {
		res.Reason = "no signature header found (tried X-Webhook-Signature, X-Signature-256, X-Signature)"
		return res
	}
	raw := strings.TrimSpace(hdrVal)
	rawLower := strings.ToLower(raw)
	rawNoPrefix := strings.TrimPrefix(rawLower, "sha256=")
	expectedHex := computeHMACHex([]byte(secret), rawBody)

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(rawBody)
	expectedB64 := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	if hmac.Equal([]byte(rawNoPrefix), []byte(expectedHex)) || hmac.Equal([]byte(raw), []byte(expectedB64)) {
		res.Valid = true
		res.Reason = "matched HMAC-SHA256"
		return res
	}
	res.Reason = "HMAC-SHA256 digest mismatch"
	return res
}

func computeHMACHex(secret, payload []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func getHeaderCI(headers map[string][]string, name string) string {
	for k, vals := range headers {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}
