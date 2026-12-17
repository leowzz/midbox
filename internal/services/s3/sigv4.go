package s3

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	sigV4Algorithm         = "AWS4-HMAC-SHA256"
	sigV4Service           = "s3"
	sigV4Terminator        = "aws4_request"
	sigV4TimeFormat        = "20060102T150405Z"
	sigV4DateFormat        = "20060102"
	unsignedPayload        = "UNSIGNED-PAYLOAD"
	streamingPayload       = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingPayloadTrail  = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	streamingUnsignedTrail = "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	emptySHA256            = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

var (
	errAccessDenied        = errors.New("access denied")
	errSignatureMismatch   = errors.New("signature does not match")
	errInvalidAuthHeader   = errors.New("malformed authorization header")
	errPresignedExpired    = errors.New("presigned request expired")
	errPayloadHashMismatch = errors.New("x-amz-content-sha256 mismatch")
)

// verifySigV4 checks either Authorization header SigV4 or query-string presigned SigV4.
// Returns (expectedPayloadSHA256, error). If expectedPayloadSHA256 is non-empty (64 hex chars),
// the caller should verify the streamed body matches that SHA256 digest.
func verifySigV4(r *http.Request, accessKey, secretKey, defaultRegion string, now time.Time) (string, error) {
	q := r.URL.Query()
	if q.Get("X-Amz-Algorithm") != "" {
		if err := verifyPresignedSigV4(r, q, accessKey, secretKey, now); err != nil {
			return "", err
		}
		return "", nil
	}
	authHeader := r.Header.Get("Authorization")
	if authHeader != "" {
		return verifyHeaderSigV4(r, authHeader, accessKey, secretKey, defaultRegion)
	}
	return "", errAccessDenied
}

func verifyHeaderSigV4(r *http.Request, authHeader, accessKey, secretKey, defaultRegion string) (string, error) {
	if !strings.HasPrefix(authHeader, sigV4Algorithm+" ") {
		return "", errInvalidAuthHeader
	}
	rest := strings.TrimSpace(strings.TrimPrefix(authHeader, sigV4Algorithm))
	parts := strings.Split(rest, ",")

	var credential, signedHeadersRaw, providedSig string
	for _, p := range parts {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "Credential":
			credential = kv[1]
		case "SignedHeaders":
			signedHeadersRaw = kv[1]
		case "Signature":
			providedSig = strings.ToLower(kv[1])
		}
	}
	if credential == "" || signedHeadersRaw == "" || providedSig == "" {
		return "", errInvalidAuthHeader
	}

	credParts := strings.Split(credential, "/")
	if len(credParts) != 5 || credParts[3] != sigV4Service || credParts[4] != sigV4Terminator {
		return "", errInvalidAuthHeader
	}
	reqAccessKey, dateStamp, region := credParts[0], credParts[1], credParts[2]
	if reqAccessKey != accessKey {
		return "", errAccessDenied
	}
	if region == "" {
		region = defaultRegion
	}

	amzDate := r.Header.Get("X-Amz-Date")
	if amzDate == "" {
		if d := r.Header.Get("Date"); d != "" {
			if parsed, err := http.ParseTime(d); err == nil {
				amzDate = parsed.UTC().Format(sigV4TimeFormat)
			}
		}
	}
	if amzDate == "" || len(amzDate) < 8 || amzDate[:8] != dateStamp {
		return "", errInvalidAuthHeader
	}

	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = emptySHA256
	}

	signedHeaders := strings.Split(signedHeadersRaw, ";")
	canonicalReq := buildCanonicalRequest(r, signedHeaders, payloadHash, false)
	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	stringToSign := buildStringToSign(amzDate, scope, canonicalReq)
	expectedSig := computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, stringToSign)

	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return "", errSignatureMismatch
	}

	if isHexSHA256(payloadHash) && r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodDelete {
		return strings.ToLower(payloadHash), nil
	}
	return "", nil
}

func verifyPresignedSigV4(r *http.Request, q url.Values, accessKey, secretKey string, now time.Time) error {
	if q.Get("X-Amz-Algorithm") != sigV4Algorithm {
		return errInvalidAuthHeader
	}
	credential := q.Get("X-Amz-Credential")
	amzDate := q.Get("X-Amz-Date")
	expiresRaw := q.Get("X-Amz-Expires")
	signedHeadersRaw := q.Get("X-Amz-SignedHeaders")
	providedSig := strings.ToLower(q.Get("X-Amz-Signature"))

	if credential == "" || amzDate == "" || expiresRaw == "" || signedHeadersRaw == "" || providedSig == "" {
		return errInvalidAuthHeader
	}

	credParts := strings.Split(credential, "/")
	if len(credParts) != 5 || credParts[3] != sigV4Service || credParts[4] != sigV4Terminator {
		return errInvalidAuthHeader
	}
	reqAccessKey, dateStamp, region := credParts[0], credParts[1], credParts[2]
	if reqAccessKey != accessKey {
		return errAccessDenied
	}

	reqTime, err := time.Parse(sigV4TimeFormat, amzDate)
	if err != nil {
		return errInvalidAuthHeader
	}
	expiresSec, err := strconv.ParseInt(expiresRaw, 10, 64)
	if err != nil || expiresSec < 0 || expiresSec > 604800 {
		return errInvalidAuthHeader
	}
	if now.UTC().After(reqTime.Add(time.Duration(expiresSec) * time.Second)) {
		return errPresignedExpired
	}

	signedHeaders := strings.Split(signedHeadersRaw, ";")
	canonicalReq := buildCanonicalRequest(r, signedHeaders, unsignedPayload, true)
	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	stringToSign := buildStringToSign(amzDate, scope, canonicalReq)
	expectedSig := computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, stringToSign)

	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return errSignatureMismatch
	}
	return nil
}

// GeneratePresignedURL builds a working SigV4 presigned URL for path-style S3 access.
func GeneratePresignedURL(scheme, host, method, bucket, key, accessKey, secretKey, region string, expires time.Duration, now time.Time) string {
	if scheme == "" {
		scheme = "http"
	}
	if method == "" {
		method = http.MethodGet
	}
	if region == "" {
		region = "us-east-1"
	}
	expiresSec := int64(expires.Seconds())
	if expiresSec <= 0 {
		expiresSec = 3600
	}
	if expiresSec > 604800 {
		expiresSec = 604800
	}

	utc := now.UTC()
	amzDate := utc.Format(sigV4TimeFormat)
	dateStamp := utc.Format(sigV4DateFormat)
	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	credential := fmt.Sprintf("%s/%s", accessKey, scope)

	rawPath := "/" + bucket
	if key != "" {
		rawPath += "/" + key
	}
	canonicalURI := awsEncodePath(rawPath)

	queryPairs := [][2]string{
		{"X-Amz-Algorithm", sigV4Algorithm},
		{"X-Amz-Credential", credential},
		{"X-Amz-Date", amzDate},
		{"X-Amz-Expires", strconv.FormatInt(expiresSec, 10)},
		{"X-Amz-SignedHeaders", "host"},
	}
	sort.Slice(queryPairs, func(i, j int) bool {
		if queryPairs[i][0] == queryPairs[j][0] {
			return queryPairs[i][1] < queryPairs[j][1]
		}
		return queryPairs[i][0] < queryPairs[j][0]
	})

	var qParts []string
	for _, p := range queryPairs {
		qParts = append(qParts, awsEncodeQueryComponent(p[0])+"="+awsEncodeQueryComponent(p[1]))
	}
	canonicalQuery := strings.Join(qParts, "&")
	canonicalHeaders := "host:" + strings.TrimSpace(host) + "\n"
	canonicalReq := strings.Join([]string{
		strings.ToUpper(method),
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		"host",
		unsignedPayload,
	}, "\n")

	stringToSign := buildStringToSign(amzDate, scope, canonicalReq)
	sig := computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, stringToSign)

	return fmt.Sprintf("%s://%s%s?%s&X-Amz-Signature=%s", scheme, host, canonicalURI, canonicalQuery, sig)
}

// SignRequestHeader signs an outbound *http.Request with AWS SigV4 Authorization header (useful for tests & helpers).
func SignRequestHeader(r *http.Request, accessKey, secretKey, region string, payloadHash string, now time.Time) {
	if region == "" {
		region = "us-east-1"
	}
	if payloadHash == "" {
		payloadHash = emptySHA256
	}
	utc := now.UTC()
	amzDate := utc.Format(sigV4TimeFormat)
	dateStamp := utc.Format(sigV4DateFormat)
	r.Header.Set("X-Amz-Date", amzDate)
	r.Header.Set("X-Amz-Content-Sha256", payloadHash)

	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	sort.Strings(signedHeaders)

	canonicalReq := buildCanonicalRequest(r, signedHeaders, payloadHash, false)
	scope := fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	stringToSign := buildStringToSign(amzDate, scope, canonicalReq)
	sig := computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, stringToSign)

	auth := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, accessKey, scope, strings.Join(signedHeaders, ";"), sig)
	r.Header.Set("Authorization", auth)
}

func buildCanonicalRequest(r *http.Request, signedHeaders []string, payloadHash string, excludeSignatureParam bool) string {
	canonicalURI := canonicalRequestURI(r)
	canonicalQuery := canonicalQueryString(r.URL.RawQuery, excludeSignatureParam)

	var headerBuf strings.Builder
	cleanedHeaders := make([]string, 0, len(signedHeaders))
	for _, h := range signedHeaders {
		lh := strings.ToLower(strings.TrimSpace(h))
		if lh == "" {
			continue
		}
		cleanedHeaders = append(cleanedHeaders, lh)
		var val string
		if lh == "host" {
			val = strings.TrimSpace(r.Host)
			if val == "" {
				val = strings.TrimSpace(r.URL.Host)
			}
		} else if lh == "content-length" {
			vals := r.Header.Values(lh)
			if len(vals) > 0 {
				trimmed := make([]string, len(vals))
				for i, v := range vals {
					trimmed[i] = collapseSpaces(strings.TrimSpace(v))
				}
				val = strings.Join(trimmed, ",")
			} else if r.ContentLength >= 0 {
				val = strconv.FormatInt(r.ContentLength, 10)
			}
		} else {
			vals := r.Header.Values(lh)
			trimmed := make([]string, len(vals))
			for i, v := range vals {
				trimmed[i] = collapseSpaces(strings.TrimSpace(v))
			}
			val = strings.Join(trimmed, ",")
		}
		headerBuf.WriteString(lh)
		headerBuf.WriteByte(':')
		headerBuf.WriteString(val)
		headerBuf.WriteByte('\n')
	}

	return strings.Join([]string{
		r.Method,
		canonicalURI,
		canonicalQuery,
		headerBuf.String(),
		strings.Join(cleanedHeaders, ";"),
		payloadHash,
	}, "\n")
}

func canonicalRequestURI(r *http.Request) string {
	if r.URL.RawPath != "" {
		return normalizeAWSRawPath(r.URL.RawPath)
	}
	path := r.URL.Path
	if path == "" {
		return "/"
	}
	return awsEncodePath(path)
}

func normalizeAWSRawPath(raw string) string {
	if raw == "" {
		return "/"
	}
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '%' && i+2 < len(raw) && isHexDigit(raw[i+1]) && isHexDigit(raw[i+2]) {
			b.WriteByte('%')
			b.WriteByte(toUpperHex(raw[i+1]))
			b.WriteByte(toUpperHex(raw[i+2]))
			i += 2
			continue
		}
		if c == '/' || isAWSUnreserved(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func toUpperHex(c byte) byte {
	if c >= 'a' && c <= 'f' {
		return c - 'a' + 'A'
	}
	return c
}

func canonicalQueryString(rawQuery string, excludeSig bool) string {
	if rawQuery == "" {
		return ""
	}
	parts := strings.Split(rawQuery, "&")
	pairs := make([][2]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		var k, v string
		if eq := strings.IndexByte(p, '='); eq >= 0 {
			k, v = p[:eq], p[eq+1:]
		} else {
			k, v = p, ""
		}
		dk, err := url.QueryUnescape(k)
		if err != nil {
			dk = k
		}
		if excludeSig && dk == "X-Amz-Signature" {
			continue
		}
		dv, err := url.QueryUnescape(v)
		if err != nil {
			dv = v
		}
		pairs = append(pairs, [2]string{awsEncodeQueryComponent(dk), awsEncodeQueryComponent(dv)})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i][0] == pairs[j][0] {
			return pairs[i][1] < pairs[j][1]
		}
		return pairs[i][0] < pairs[j][0]
	})
	encoded := make([]string, len(pairs))
	for i, p := range pairs {
		encoded[i] = p[0] + "=" + p[1]
	}
	return strings.Join(encoded, "&")
}

func buildStringToSign(amzDate, scope, canonicalReq string) string {
	sum := sha256.Sum256([]byte(canonicalReq))
	return strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		hex.EncodeToString(sum[:]),
	}, "\n")
}

func computeSigV4Signature(secretKey, dateStamp, region, service, stringToSign string) string {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, sigV4Terminator)
	return hex.EncodeToString(hmacSHA256(kSigning, stringToSign))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func awsEncodePath(path string) string {
	var b strings.Builder
	b.Grow(len(path))
	for i := 0; i < len(path); i++ {
		c := path[i]
		if c == '/' || isAWSUnreserved(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func awsEncodeQueryComponent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isAWSUnreserved(c) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func isAWSUnreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

func collapseSpaces(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSpace := false
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
		} else {
			b.WriteByte(s[i])
			inSpace = false
		}
	}
	return b.String()
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isAWSChunked(r *http.Request) bool {
	sha := r.Header.Get("X-Amz-Content-Sha256")
	if sha == streamingPayload || sha == streamingPayloadTrail || sha == streamingUnsignedTrail {
		return true
	}
	ce := strings.ToLower(r.Header.Get("Content-Encoding"))
	return strings.Contains(ce, "aws-chunked")
}

// awsChunkedReader decodes AWS S3 streaming chunked payloads
// (STREAMING-AWS4-HMAC-SHA256-PAYLOAD / aws-chunked) on the fly without buffering the full object.
type awsChunkedReader struct {
	br        *bufio.Reader
	remaining int64
	done      bool
	err       error
	trailers  http.Header
}

func newAWSChunkedReader(r io.Reader) *awsChunkedReader {
	return &awsChunkedReader{
		br:       bufio.NewReaderSize(r, 32*1024),
		trailers: make(http.Header),
	}
}

func (cr *awsChunkedReader) Trailers() http.Header {
	return cr.trailers
}

func (cr *awsChunkedReader) Read(p []byte) (int, error) {
	if cr.err != nil {
		return 0, cr.err
	}
	if cr.done {
		return 0, io.EOF
	}
	for cr.remaining == 0 {
		line, err := cr.br.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			cr.err = err
			return 0, err
		}
		line = strings.TrimRight(line, "\r\n")
		if semi := strings.IndexByte(line, ';'); semi >= 0 {
			line = line[:semi]
		}
		size, err := strconv.ParseInt(strings.TrimSpace(line), 16, 64)
		if err != nil || size < 0 {
			cr.err = fmt.Errorf("invalid aws-chunked size %q", line)
			return 0, cr.err
		}
		if size == 0 {
			// Consume optional trailer headers until blank line or EOF.
			for {
				tr, err := cr.br.ReadString('\n')
				if err != nil {
					if errors.Is(err, io.EOF) {
						trimmed := strings.TrimRight(tr, "\r\n")
						if colon := strings.IndexByte(trimmed, ':'); colon > 0 {
							cr.trailers.Add(strings.TrimSpace(trimmed[:colon]), strings.TrimSpace(trimmed[colon+1:]))
						}
						break
					}
					cr.err = err
					return 0, err
				}
				trimmed := strings.TrimRight(tr, "\r\n")
				if trimmed == "" {
					break
				}
				if colon := strings.IndexByte(trimmed, ':'); colon > 0 {
					cr.trailers.Add(strings.TrimSpace(trimmed[:colon]), strings.TrimSpace(trimmed[colon+1:]))
				}
			}
			cr.done = true
			return 0, io.EOF
		}
		cr.remaining = size
	}

	toRead := int64(len(p))
	if toRead > cr.remaining {
		toRead = cr.remaining
	}
	n, err := cr.br.Read(p[:toRead])
	cr.remaining -= int64(n)
	if errors.Is(err, io.EOF) && cr.remaining > 0 {
		cr.err = io.ErrUnexpectedEOF
		return n, io.ErrUnexpectedEOF
	}
	if cr.remaining == 0 {
		// Consume trailing \r\n after chunk data.
		if err2 := cr.consumeCRLF(); err2 != nil {
			if errors.Is(err2, io.EOF) {
				err2 = io.ErrUnexpectedEOF
			}
			if err == nil || errors.Is(err, io.EOF) {
				cr.err = err2
				return n, err2
			}
		}
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			// Still need the terminating 0-size chunk before EOF.
			return n, nil
		}
		cr.err = err
	}
	return n, err
}

func (cr *awsChunkedReader) consumeCRLF() error {
	b1, err := cr.br.ReadByte()
	if err != nil {
		return err
	}
	if b1 == '\r' {
		b2, err := cr.br.ReadByte()
		if err != nil {
			return err
		}
		if b2 != '\n' {
			return fmt.Errorf("malformed aws-chunked delimiter")
		}
		return nil
	}
	if b1 == '\n' {
		return nil
	}
	return fmt.Errorf("malformed aws-chunked delimiter")
}

type postPolicyDoc struct {
	Expiration string            `json:"expiration"`
	Conditions []json.RawMessage `json:"conditions"`
}

type postPolicyError struct {
	Status  int
	Code    string
	Message string
}

func (e *postPolicyError) Error() string {
	return e.Code + ": " + e.Message
}

// verifyPostPolicyAndSigV4 validates S3 browser POST Base64 JSON Policy and AWS4-HMAC-SHA256 signature.
// fields keys must be lowercase form field names.
func verifyPostPolicyAndSigV4(fields map[string]string, bucket, finalKey, contentType string, fileSize int64, accessKey, secretKey string, now time.Time) *postPolicyError {
	policyB64 := strings.TrimSpace(fields["policy"])
	providedSig := strings.ToLower(strings.TrimSpace(fields["x-amz-signature"]))
	algorithm := strings.TrimSpace(fields["x-amz-algorithm"])
	credential := strings.TrimSpace(fields["x-amz-credential"])
	amzDate := strings.TrimSpace(fields["x-amz-date"])

	if policyB64 == "" || providedSig == "" {
		return &postPolicyError{
			Status:  http.StatusForbidden,
			Code:    "AccessDenied",
			Message: "Access Denied. Missing Policy or X-Amz-Signature.",
		}
	}
	if algorithm != sigV4Algorithm {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidArgument",
			Message: "Unsupported X-Amz-Algorithm for POST upload.",
		}
	}
	credParts := strings.Split(credential, "/")
	if len(credParts) != 5 || credParts[3] != sigV4Service || credParts[4] != sigV4Terminator {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidArgument",
			Message: "Malformed X-Amz-Credential.",
		}
	}
	reqAccessKey, dateStamp, region := credParts[0], credParts[1], credParts[2]
	if reqAccessKey != accessKey {
		return &postPolicyError{
			Status:  http.StatusForbidden,
			Code:    "AccessDenied",
			Message: "Invalid access key in X-Amz-Credential.",
		}
	}
	if len(amzDate) < 8 || amzDate[:8] != dateStamp {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidArgument",
			Message: "X-Amz-Date does not match credential date scope.",
		}
	}

	// Verify HMAC-SHA256 signature where StringToSign is the Base64-encoded policy itself.
	expectedSig := computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, policyB64)
	if !hmac.Equal([]byte(expectedSig), []byte(providedSig)) {
		return &postPolicyError{
			Status:  http.StatusForbidden,
			Code:    "SignatureDoesNotMatch",
			Message: "The request signature we calculated does not match the signature you provided.",
		}
	}

	policyJSON, err := base64.StdEncoding.DecodeString(policyB64)
	if err != nil {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidPolicyDocument",
			Message: "Invalid base64 encoding in Policy.",
		}
	}
	var doc postPolicyDoc
	if err := json.Unmarshal(policyJSON, &doc); err != nil {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidPolicyDocument",
			Message: "Invalid JSON in Policy document.",
		}
	}
	if doc.Expiration == "" {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidPolicyDocument",
			Message: "Policy missing expiration field.",
		}
	}
	expTime, err := time.Parse(time.RFC3339Nano, doc.Expiration)
	if err != nil {
		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidPolicyDocument",
			Message: "Invalid expiration timestamp in Policy.",
		}
	}
	if now.UTC().After(expTime.UTC()) {
		return &postPolicyError{
			Status:  http.StatusForbidden,
			Code:    "AccessDenied",
			Message: "Invalid according to Policy: Policy expired.",
		}
	}

	resolveField := func(name string) string {
		n := strings.ToLower(strings.TrimPrefix(name, "$"))
		switch n {
		case "bucket":
			return bucket
		case "key":
			return finalKey
		case "content-type":
			return contentType
		default:
			return fields[n]
		}
	}

	for _, rawCond := range doc.Conditions {
		trimmed := strings.TrimSpace(string(rawCond))
		if trimmed == "" {
			continue
		}
		if trimmed[0] == '{' {
			var obj map[string]string
			if err := json.Unmarshal(rawCond, &obj); err != nil || len(obj) != 1 {
				return &postPolicyError{
					Status:  http.StatusBadRequest,
					Code:    "InvalidPolicyDocument",
					Message: "Invalid object condition in Policy.",
				}
			}
			for k, want := range obj {
				got := resolveField(k)
				if got != want {
					return &postPolicyError{
						Status:  http.StatusForbidden,
						Code:    "AccessDenied",
						Message: fmt.Sprintf("Invalid according to Policy: Policy Condition failed: [%q, %q, %q]", "eq", "$"+strings.ToLower(k), want),
					}
				}
			}
			continue
		}

		if trimmed[0] == '[' {
			var arr []json.RawMessage
			if err := json.Unmarshal(rawCond, &arr); err != nil || len(arr) != 3 {
				return &postPolicyError{
					Status:  http.StatusBadRequest,
					Code:    "InvalidPolicyDocument",
					Message: "Invalid array condition in Policy.",
				}
			}
			var op string
			if err := json.Unmarshal(arr[0], &op); err != nil {
				return &postPolicyError{
					Status:  http.StatusBadRequest,
					Code:    "InvalidPolicyDocument",
					Message: "Invalid condition operator in Policy.",
				}
			}
			switch strings.ToLower(op) {
			case "eq", "starts-with":
				var field, expected string
				if err := json.Unmarshal(arr[1], &field); err != nil || !strings.HasPrefix(field, "$") {
					return &postPolicyError{
						Status:  http.StatusBadRequest,
						Code:    "InvalidPolicyDocument",
						Message: "Invalid condition field reference in Policy.",
					}
				}
				if err := json.Unmarshal(arr[2], &expected); err != nil {
					return &postPolicyError{
						Status:  http.StatusBadRequest,
						Code:    "InvalidPolicyDocument",
						Message: "Invalid condition value in Policy.",
					}
				}
				got := resolveField(field)
				if strings.ToLower(op) == "eq" {
					if got != expected {
						return &postPolicyError{
							Status:  http.StatusForbidden,
							Code:    "AccessDenied",
							Message: fmt.Sprintf("Invalid according to Policy: Policy Condition failed: [%q, %q, %q]", op, field, expected),
						}
					}
				} else {
					if !strings.HasPrefix(got, expected) {
						return &postPolicyError{
							Status:  http.StatusForbidden,
							Code:    "AccessDenied",
							Message: fmt.Sprintf("Invalid according to Policy: Policy Condition failed: [%q, %q, %q]", op, field, expected),
						}
					}
				}
			case "content-length-range":
				minBytes, ok1 := parsePolicyInt64(arr[1])
				maxBytes, ok2 := parsePolicyInt64(arr[2])
				if !ok1 || !ok2 || minBytes < 0 || maxBytes < minBytes {
					return &postPolicyError{
						Status:  http.StatusBadRequest,
						Code:    "InvalidPolicyDocument",
						Message: "Invalid content-length-range in Policy.",
					}
				}
				if fileSize < minBytes {
					return &postPolicyError{
						Status:  http.StatusBadRequest,
						Code:    "EntityTooSmall",
						Message: "Your proposed upload is smaller than the minimum allowed size.",
					}
				}
				if fileSize > maxBytes {
					return &postPolicyError{
						Status:  http.StatusBadRequest,
						Code:    "EntityTooLarge",
						Message: "Your proposed upload exceeds the maximum allowed size.",
					}
				}
			default:
				return &postPolicyError{
					Status:  http.StatusBadRequest,
					Code:    "InvalidPolicyDocument",
					Message: fmt.Sprintf("Unsupported Policy condition %q.", op),
				}
			}
			continue
		}

		return &postPolicyError{
			Status:  http.StatusBadRequest,
			Code:    "InvalidPolicyDocument",
			Message: "Malformed condition entry in Policy.",
		}
	}
	return nil
}

func parsePolicyInt64(raw json.RawMessage) (int64, bool) {
	var n int64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, true
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
			return v, true
		}
	}
	return 0, false
}

// SignPostPolicy encodes a JSON policy document in Base64 and computes its SigV4 POST signature.
func SignPostPolicy(policyJSON []byte, secretKey, region string, now time.Time) (policyB64, amzDate, credentialScope, signature string) {
	if region == "" {
		region = "us-east-1"
	}
	utc := now.UTC()
	amzDate = utc.Format(sigV4TimeFormat)
	dateStamp := utc.Format(sigV4DateFormat)
	credentialScope = fmt.Sprintf("%s/%s/%s/%s", dateStamp, region, sigV4Service, sigV4Terminator)
	policyB64 = base64.StdEncoding.EncodeToString(policyJSON)
	signature = computeSigV4Signature(secretKey, dateStamp, region, sigV4Service, policyB64)
	return policyB64, amzDate, credentialScope, signature
}
