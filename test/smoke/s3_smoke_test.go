package smoke

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"
)

func s3Req(t *testing.T, client *http.Client, method, rawURL string, body io.Reader, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, rawURL, body)
	if err != nil {
		t.Fatalf("s3 new req %s %s: %v", method, rawURL, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("s3 do %s %s: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("s3 read %s %s: %v", method, rawURL, err)
	}
	return resp, data
}

// signS3Header independently signs an HTTP request using AWS Signature Version 4.
func signS3Header(req *http.Request, accessKey, secretKey, region string, payload []byte, now time.Time) {
	utc := now.UTC()
	amzDate := utc.Format("20060102T150405Z")
	dateStamp := utc.Format("20060102")
	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	// Canonical query
	q := req.URL.Query()
	var keys []string
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var qParts []string
	for _, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		for _, v := range vals {
			qParts = append(qParts, url.QueryEscape(k)+"="+url.QueryEscape(v))
		}
	}
	canonicalQuery := strings.ReplaceAll(strings.Join(qParts, "&"), "+", "%20")

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n", host, payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalReq := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	crHash := sha256.Sum256([]byte(canonicalReq))
	stringToSign := fmt.Sprintf("AWS4-HMAC-SHA256\n%s\n%s\n%s", amzDate, scope, hex.EncodeToString(crHash[:]))

	hmacSHA := func(key []byte, msg string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(msg))
		return m.Sum(nil)
	}
	kDate := hmacSHA([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA(kDate, region)
	kService := hmacSHA(kRegion, "s3")
	kSigning := hmacSHA(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s", accessKey, scope, signedHeaders, sig))
}

func TestSmokeS3(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "s3", map[string]any{
		"access_key":   "smokeak",
		"secret_key":   "smokesecret",
		"region":       "us-east-1",
		"require_auth": false,
	})
	base := "http://" + addr
	client := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)

	t.Run("protocol/buckets_objects_range_copy_list_batchdelete", func(t *testing.T) {
		// Bucket PUT / HEAD / GET / DELETE
		resp, _ := s3Req(t, client, http.MethodPut, base+"/smoke-bkt", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT bucket status=%d", resp.StatusCode)
		}
		resp, _ = s3Req(t, client, http.MethodHead, base+"/smoke-bkt", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HEAD bucket status=%d", resp.StatusCode)
		}
		resp, data := s3Req(t, client, http.MethodGet, base+"/", nil, nil)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "<Name>smoke-bkt</Name>") {
			t.Fatalf("GET / buckets unexpected: %d %s", resp.StatusCode, data)
		}

		// Create & delete a disposable bucket
		resp, _ = s3Req(t, client, http.MethodPut, base+"/temp-bkt", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT temp-bkt status=%d", resp.StatusCode)
		}
		resp, _ = s3Req(t, client, http.MethodDelete, base+"/temp-bkt", nil, nil)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE temp-bkt status=%d", resp.StatusCode)
		}

		// PutObject / HeadObject / GetObject / Range 206 / If-None-Match 304
		payload := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		sum := md5.Sum([]byte(payload))
		wantETag := `"` + hex.EncodeToString(sum[:]) + `"`

		resp, _ = s3Req(t, client, http.MethodPut, base+"/smoke-bkt/docs/a.txt", strings.NewReader(payload), map[string]string{
			"Content-Type":     "text/plain",
			"x-amz-meta-owner": "smoke",
		})
		if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") != wantETag {
			t.Fatalf("PutObject unexpected: status=%d etag=%s", resp.StatusCode, resp.Header.Get("ETag"))
		}

		resp, _ = s3Req(t, client, http.MethodHead, base+"/smoke-bkt/docs/a.txt", nil, nil)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-meta-owner") != "smoke" {
			t.Fatalf("HeadObject unexpected: status=%d headers=%v", resp.StatusCode, resp.Header)
		}

		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/docs/a.txt", nil, nil)
		if resp.StatusCode != http.StatusOK || string(data) != payload {
			t.Fatalf("GetObject unexpected: status=%d body=%q", resp.StatusCode, data)
		}

		// Range 206
		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/docs/a.txt", nil, map[string]string{
			"Range": "bytes=0-9",
		})
		if resp.StatusCode != http.StatusPartialContent || string(data) != "0123456789" {
			t.Fatalf("Range 206 unexpected: status=%d body=%q", resp.StatusCode, data)
		}

		// If-None-Match 304
		resp, _ = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/docs/a.txt", nil, map[string]string{
			"If-None-Match": wantETag,
		})
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("If-None-Match expected 304, got %d", resp.StatusCode)
		}

		// CopyObject
		resp, data = s3Req(t, client, http.MethodPut, base+"/smoke-bkt/docs/copy.txt", nil, map[string]string{
			"X-Amz-Copy-Source": "/smoke-bkt/docs/a.txt",
		})
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), hex.EncodeToString(sum[:])) {
			t.Fatalf("CopyObject unexpected: %d %s", resp.StatusCode, data)
		}

		// Additional keys for ListObjectsV2 prefix + delimiter & DeleteObjects
		for _, item := range []struct {
			key  string
			body string
		}{
			{"docs/sub/b.txt", "b"},
			{"docs/tmp1.txt", "t1"},
			{"docs/tmp2.txt", "t2"},
		} {
			resp, _ = s3Req(t, client, http.MethodPut, base+"/smoke-bkt/"+item.key, strings.NewReader(item.body), nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("PUT %s status=%d", item.key, resp.StatusCode)
			}
		}

		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt?list-type=2&prefix=docs/&delimiter=/", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("ListObjectsV2 status=%d", resp.StatusCode)
		}
		var listV2 struct {
			Contents       []struct{ Key string }    `xml:"Contents"`
			CommonPrefixes []struct{ Prefix string } `xml:"CommonPrefixes"`
		}
		if err := xml.Unmarshal(data, &listV2); err != nil {
			t.Fatalf("unmarshal ListObjectsV2: %v", err)
		}
		if len(listV2.CommonPrefixes) != 1 || listV2.CommonPrefixes[0].Prefix != "docs/sub/" || len(listV2.Contents) != 4 {
			t.Fatalf("ListObjectsV2 mismatch: prefixes=%+v contents=%+v", listV2.CommonPrefixes, listV2.Contents)
		}

		// DeleteObject single
		resp, _ = s3Req(t, client, http.MethodDelete, base+"/smoke-bkt/docs/copy.txt", nil, nil)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("DeleteObject status=%d", resp.StatusCode)
		}

		// Batch DeleteObjects
		delXML := `<Delete><Object><Key>docs/tmp1.txt</Key></Object><Object><Key>docs/tmp2.txt</Key></Object></Delete>`
		resp, data = s3Req(t, client, http.MethodPost, base+"/smoke-bkt?delete", strings.NewReader(delXML), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("DeleteObjects status=%d %s", resp.StatusCode, data)
		}
		var delRes struct {
			Deleted []struct{ Key string } `xml:"Deleted"`
		}
		if err := xml.Unmarshal(data, &delRes); err != nil || len(delRes.Deleted) != 2 {
			t.Fatalf("DeleteObjects result unexpected: err=%v res=%+v", err, delRes)
		}
	})

	t.Run("protocol/multipart_upload", func(t *testing.T) {
		resp, data := s3Req(t, client, http.MethodPost, base+"/smoke-bkt/mp/archive.bin?uploads", nil, map[string]string{
			"Content-Type":     "application/octet-stream",
			"x-amz-meta-codec": "zstd",
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("InitiateMultipartUpload status=%d %s", resp.StatusCode, data)
		}
		var initRes struct {
			UploadID string `xml:"UploadId"`
		}
		if err := xml.Unmarshal(data, &initRes); err != nil || initRes.UploadID == "" {
			t.Fatalf("unmarshal uploadId: err=%v body=%s", err, data)
		}

		parts := [][]byte{
			bytes.Repeat([]byte("A"), 32*1024),
			bytes.Repeat([]byte("B"), 32*1024),
			bytes.Repeat([]byte("C"), 16*1024),
		}
		var partTags []string
		compHash := md5.New()
		for i, p := range parts {
			u := fmt.Sprintf("%s/smoke-bkt/mp/archive.bin?partNumber=%d&uploadId=%s", base, i+1, initRes.UploadID)
			resp, _ := s3Req(t, client, http.MethodPut, u, bytes.NewReader(p), nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("UploadPart %d status=%d", i+1, resp.StatusCode)
			}
			partTags = append(partTags, resp.Header.Get("ETag"))
			rawSum := md5.Sum(p)
			compHash.Write(rawSum[:])
		}
		wantComposite := fmt.Sprintf(`"%s-3"`, hex.EncodeToString(compHash.Sum(nil)))

		completeXML := fmt.Sprintf(`<CompleteMultipartUpload>
			<Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part>
			<Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part>
			<Part><PartNumber>3</PartNumber><ETag>%s</ETag></Part>
		</CompleteMultipartUpload>`, partTags[0], partTags[1], partTags[2])
		resp, data = s3Req(t, client, http.MethodPost, fmt.Sprintf("%s/smoke-bkt/mp/archive.bin?uploadId=%s", base, initRes.UploadID), strings.NewReader(completeXML), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CompleteMultipartUpload status=%d %s", resp.StatusCode, data)
		}
		var compRes struct {
			ETag string `xml:"ETag"`
		}
		if err := xml.Unmarshal(data, &compRes); err != nil || compRes.ETag != wantComposite {
			t.Fatalf("composite ETag mismatch: got %q want %q (err=%v)", compRes.ETag, wantComposite, err)
		}

		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/mp/archive.bin", nil, nil)
		if resp.StatusCode != http.StatusOK || len(data) != 80*1024 || resp.Header.Get("x-amz-meta-codec") != "zstd" {
			t.Fatalf("completed multipart GET mismatch: status=%d len=%d meta=%q", resp.StatusCode, len(data), resp.Header.Get("x-amz-meta-codec"))
		}
	})

	t.Run("protocol/checksums_tagging_conditionals_multirange_post_versioning", func(t *testing.T) {
		// 1) CRC32 & SHA256 additional checksums (valid + mismatch 400 BadDigest).
		ckBody := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
		crcH := crc32.NewIEEE()
		_, _ = crcH.Write(ckBody)
		crcB64 := base64.StdEncoding.EncodeToString(crcH.Sum(nil))
		shaSum := sha256.Sum256(ckBody)
		shaB64 := base64.StdEncoding.EncodeToString(shaSum[:])

		resp, data := s3Req(t, client, http.MethodPut, base+"/smoke-bkt/ck/bad.txt", bytes.NewReader(ckBody), map[string]string{
			"x-amz-checksum-crc32": base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 0}),
		})
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(data), "BadDigest") {
			t.Fatalf("bad CRC32 expected 400 BadDigest, got %d: %s", resp.StatusCode, data)
		}

		resp, _ = s3Req(t, client, http.MethodPut, base+"/smoke-bkt/ck/good.txt", bytes.NewReader(ckBody), map[string]string{
			"Content-Type":          "text/plain",
			"x-amz-checksum-crc32":  crcB64,
			"x-amz-checksum-sha256": shaB64,
			"x-amz-tagging":         "env=smoke&tier=v2",
		})
		if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-checksum-crc32") != crcB64 || resp.Header.Get("x-amz-checksum-sha256") != shaB64 {
			t.Fatalf("PUT checksums mismatch: status=%d headers=%v", resp.StatusCode, resp.Header)
		}

		// 2) Object Tagging (x-amz-tagging-count, GET/PUT/DELETE ?tagging).
		resp, _ = s3Req(t, client, http.MethodHead, base+"/smoke-bkt/ck/good.txt", nil, nil)
		if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-tagging-count") != "2" || resp.Header.Get("x-amz-checksum-sha256") != shaB64 {
			t.Fatalf("HEAD checksum/tagging mismatch: status=%d headers=%v", resp.StatusCode, resp.Header)
		}
		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/ck/good.txt?tagging", nil, nil)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "<Key>env</Key><Value>smoke</Value>") {
			t.Fatalf("GET ?tagging mismatch: status=%d body=%s", resp.StatusCode, data)
		}
		resp, _ = s3Req(t, client, http.MethodPut, base+"/smoke-bkt/ck/good.txt?tagging", strings.NewReader(`<Tagging><TagSet><Tag><Key>stage</Key><Value>qa</Value></Tag></TagSet></Tagging>`), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT ?tagging status=%d", resp.StatusCode)
		}
		resp, _ = s3Req(t, client, http.MethodDelete, base+"/smoke-bkt/ck/good.txt?tagging", nil, nil)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE ?tagging status=%d", resp.StatusCode)
		}

		// 3) If-Modified-Since (304) + Multi-Range (206 multipart/byteranges).
		headResp, _ := s3Req(t, client, http.MethodHead, base+"/smoke-bkt/ck/good.txt", nil, nil)
		lastMod := headResp.Header.Get("Last-Modified")
		resp, _ = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/ck/good.txt", nil, map[string]string{
			"If-Modified-Since": lastMod,
		})
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("If-Modified-Since expected 304, got %d", resp.StatusCode)
		}
		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/ck/good.txt", nil, map[string]string{
			"Range": "bytes=0-3, 10-15",
		})
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("multi-range expected 206, got %d: %s", resp.StatusCode, data)
		}
		mt, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		if err != nil || mt != "multipart/byteranges" || params["boundary"] == "" {
			t.Fatalf("multi-range Content-Type invalid: %q", resp.Header.Get("Content-Type"))
		}
		mr := multipart.NewReader(bytes.NewReader(data), params["boundary"])
		p1, err := mr.NextPart()
		if err != nil {
			t.Fatalf("multi-range part 1: %v", err)
		}
		b1, _ := io.ReadAll(p1)
		p1.Close()
		p2, err := mr.NextPart()
		if err != nil {
			t.Fatalf("multi-range part 2: %v", err)
		}
		b2, _ := io.ReadAll(p2)
		p2.Close()
		if string(b1) != "0123" || string(b2) != "abcdef" {
			t.Fatalf("multi-range parts mismatch: %q %q", b1, b2)
		}

		// 4) Presigned Browser POST upload with Base64 Policy + SigV4 signature.
		now := time.Now().UTC()
		dateStamp := now.Format("20060102")
		amzDate := now.Format("20060102T150405Z")
		scope := fmt.Sprintf("%s/us-east-1/s3/aws4_request", dateStamp)
		policyJSON, _ := json.Marshal(map[string]any{
			"expiration": now.Add(15 * time.Minute).Format(time.RFC3339),
			"conditions": []any{
				map[string]string{"bucket": "smoke-bkt"},
				[]string{"starts-with", "$key", "browser/"},
				[]string{"eq", "$success_action_status", "201"},
				[]any{"content-length-range", 1, 1024},
			},
		})
		policyB64 := base64.StdEncoding.EncodeToString(policyJSON)
		hmacSHA := func(key []byte, msg string) []byte {
			m := hmac.New(sha256.New, key)
			m.Write([]byte(msg))
			return m.Sum(nil)
		}
		kDate := hmacSHA([]byte("AWS4smokesecret"), dateStamp)
		kRegion := hmacSHA(kDate, "us-east-1")
		kService := hmacSHA(kRegion, "s3")
		kSigning := hmacSHA(kService, "aws4_request")
		postSig := hex.EncodeToString(hmacSHA(kSigning, policyB64))

		var formBuf bytes.Buffer
		mw := multipart.NewWriter(&formBuf)
		for k, v := range map[string]string{
			"key":                   "browser/${filename}",
			"Content-Type":          "text/plain",
			"success_action_status": "201",
			"x-amz-meta-via":        "post-policy",
			"Policy":                policyB64,
			"X-Amz-Algorithm":       "AWS4-HMAC-SHA256",
			"X-Amz-Credential":      "smokeak/" + scope,
			"X-Amz-Date":            amzDate,
			"X-Amz-Signature":       postSig,
		} {
			_ = mw.WriteField(k, v)
		}
		fh := make(textproto.MIMEHeader)
		fh.Set("Content-Disposition", `form-data; name="file"; filename="upload.txt"`)
		fh.Set("Content-Type", "text/plain")
		pw, _ := mw.CreatePart(fh)
		_, _ = pw.Write([]byte("hello-browser-post"))
		_ = mw.Close()

		resp, data = s3Req(t, client, http.MethodPost, base+"/smoke-bkt", &formBuf, map[string]string{
			"Content-Type": mw.FormDataContentType(),
		})
		if resp.StatusCode != http.StatusCreated || !strings.Contains(string(data), "<Key>browser/upload.txt</Key>") {
			t.Fatalf("Browser POST failed: status=%d body=%s", resp.StatusCode, data)
		}
		resp, data = s3Req(t, client, http.MethodGet, base+"/smoke-bkt/browser/upload.txt", nil, nil)
		if resp.StatusCode != http.StatusOK || string(data) != "hello-browser-post" || resp.Header.Get("x-amz-meta-via") != "post-policy" {
			t.Fatalf("Browser POST GET mismatch: status=%d body=%q meta=%q", resp.StatusCode, data, resp.Header.Get("x-amz-meta-via"))
		}

		// 5) Object Versioning (PUT ?versioning, multi-version Put/Get, DeleteMarker, ListObjectVersions).
		resp, _ = s3Req(t, client, http.MethodPut, base+"/ver-smoke", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT ver-smoke bucket status=%d", resp.StatusCode)
		}
		resp, _ = s3Req(t, client, http.MethodPut, base+"/ver-smoke?versioning", strings.NewReader(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT ?versioning status=%d", resp.StatusCode)
		}
		r1, _ := s3Req(t, client, http.MethodPut, base+"/ver-smoke/notes.txt", strings.NewReader("v1-body"), nil)
		v1 := r1.Header.Get("x-amz-version-id")
		r2, _ := s3Req(t, client, http.MethodPut, base+"/ver-smoke/notes.txt", strings.NewReader("v2-body"), nil)
		v2 := r2.Header.Get("x-amz-version-id")
		if v1 == "" || v2 == "" || v1 == v2 {
			t.Fatalf("expected distinct version IDs, got v1=%q v2=%q", v1, v2)
		}
		delResp, _ := s3Req(t, client, http.MethodDelete, base+"/ver-smoke/notes.txt", nil, nil)
		dmVer := delResp.Header.Get("x-amz-version-id")
		if delResp.StatusCode != http.StatusNoContent || delResp.Header.Get("x-amz-delete-marker") != "true" || dmVer == "" {
			t.Fatalf("expected DeleteMarker, status=%d headers=%v", delResp.StatusCode, delResp.Header)
		}
		resp, _ = s3Req(t, client, http.MethodGet, base+"/ver-smoke/notes.txt", nil, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("deleted versioned key expected 404, got %d", resp.StatusCode)
		}
		resp, data = s3Req(t, client, http.MethodGet, base+"/ver-smoke/notes.txt?versionId="+v1, nil, nil)
		if resp.StatusCode != http.StatusOK || string(data) != "v1-body" {
			t.Fatalf("GET ?versionId=%s mismatch: status=%d body=%q", v1, resp.StatusCode, data)
		}
		resp, data = s3Req(t, client, http.MethodGet, base+"/ver-smoke?versions", nil, nil)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "<DeleteMarker>") || !strings.Contains(string(data), "<VersionId>"+v1+"</VersionId>") || !strings.Contains(string(data), "<VersionId>"+v2+"</VersionId>") {
			t.Fatalf("GET ?versions unexpected: status=%d body=%s", resp.StatusCode, data)
		}
	})

	t.Run("protocol/sigv4_and_presigned", func(t *testing.T) {
		// Enable strict SigV4 auth via Console config API (automatically restarts service).
		addr = env.updateServiceConfig(t, "s3", map[string]any{
			"access_key":   "smokeak",
			"secret_key":   "smokesecret",
			"region":       "us-east-1",
			"require_auth": true,
		})
		base = "http://" + addr

		// Unsigned request rejected with 403
		resp, _ := s3Req(t, client, http.MethodGet, base+"/", nil, nil)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("unsigned GET expected 403, got %d", resp.StatusCode)
		}

		// SigV4 Header signed PutObject succeeds
		body := []byte(`{"signed":true}`)
		req, err := http.NewRequest(http.MethodPut, base+"/smoke-bkt/secure/item.json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("new signed PutObject req: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-amz-meta-auth", "sigv4")
		signS3Header(req, "smokeak", "smokesecret", "us-east-1", body, time.Now())
		putResp, err := client.Do(req)
		if err != nil {
			t.Fatalf("signed PutObject err: %v", err)
		}
		putResp.Body.Close()
		if putResp.StatusCode != http.StatusOK {
			t.Fatalf("signed PutObject status=%d", putResp.StatusCode)
		}

		// Presigned GET URL generated by Inspector works with require_auth=true
		presign := env.inspect(t, "s3", "presign", map[string]any{
			"bucket":          "smoke-bkt",
			"key":             "secure/item.json",
			"method":          "GET",
			"expires_seconds": 300,
		})
		presignedURL := presign["url"].(string)
		resp, data := s3Req(t, client, http.MethodGet, presignedURL, nil, nil)
		if resp.StatusCode != http.StatusOK || string(data) != string(body) {
			t.Fatalf("presigned GET unexpected: status=%d body=%q", resp.StatusCode, data)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "s3", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["objects"].(float64)) < 5 {
			t.Fatalf("s3 seed_demo unexpected: %+v", seed)
		}

		buckets := env.inspect(t, "s3", "buckets", nil)
		if int(buckets["total"].(float64)) < 3 {
			t.Fatalf("s3 buckets unexpected: %+v", buckets)
		}

		putRes := env.inspect(t, "s3", "put_object", map[string]any{
			"bucket":       "smoke-bkt",
			"key":          "insp/note.txt",
			"content_type": "text/plain",
			"body":         "from-inspector",
		})
		if putRes["key"] != "insp/note.txt" {
			t.Fatalf("s3 put_object unexpected: %+v", putRes)
		}

		listRes := env.inspect(t, "s3", "list_objects", map[string]any{
			"bucket":    "smoke-bkt",
			"prefix":    "insp/",
			"delimiter": "/",
		})
		if int(listRes["total_objects"].(float64)) != 1 {
			t.Fatalf("s3 list_objects unexpected: %+v", listRes)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		addr = env.restartService(t, "s3")
		base = "http://" + addr

		// Fetch object via signed GET after restart and confirm both blob and metadata survived
		req, err := http.NewRequest(http.MethodGet, base+"/smoke-bkt/secure/item.json", nil)
		if err != nil {
			t.Fatalf("new post-restart signed GET req: %v", err)
		}
		signS3Header(req, "smokeak", "smokesecret", "us-east-1", nil, time.Now())
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("post-restart signed GET: %v", err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("read post-restart signed GET body: %v", err)
		}
		if resp.StatusCode != http.StatusOK || string(data) != `{"signed":true}` || resp.Header.Get("x-amz-meta-auth") != "sigv4" {
			t.Fatalf("blob/metadata lost after restart: status=%d body=%q meta=%q", resp.StatusCode, data, resp.Header.Get("x-amz-meta-auth"))
		}
	})
}
