package s3

import (
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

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
