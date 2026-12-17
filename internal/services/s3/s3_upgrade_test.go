package s3

import (
	"bytes"
	"context"
	"crypto/sha1"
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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func b64CRC32(data []byte) string {
	h := crc32.NewIEEE()
	_, _ = h.Write(data)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func b64CRC32C(data []byte) string {
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	_, _ = h.Write(data)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func b64SHA1(data []byte) string {
	sum := sha1.Sum(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func b64SHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

func TestAdditionalChecksumsAndPersistence(t *testing.T) {
	dataDir := t.TempDir()
	svc, baseURL := startTestService(t, dataDir, nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/ckbkt", nil, nil)
	payload := []byte("modern aws-sdk-go-v2 additional checksum payload")

	cases := []struct {
		name      string
		key       string
		header    string
		goodVal   string
		badVal    string
		respCheck string
	}{
		{"CRC32", "crc32.txt", "x-amz-checksum-crc32", b64CRC32(payload), b64CRC32([]byte("wrong")), "x-amz-checksum-crc32"},
		{"CRC32C", "crc32c.txt", "x-amz-checksum-crc32c", b64CRC32C(payload), b64CRC32C([]byte("wrong")), "x-amz-checksum-crc32c"},
		{"SHA1", "sha1.txt", "x-amz-checksum-sha1", b64SHA1(payload), b64SHA1([]byte("wrong")), "x-amz-checksum-sha1"},
		{"SHA256", "sha256.txt", "x-amz-checksum-sha256", b64SHA256(payload), b64SHA256([]byte("wrong")), "x-amz-checksum-sha256"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Mismatch -> 400 BadDigest and object must not be committed.
			resp, body := doReq(t, client, http.MethodPut, baseURL+"/ckbkt/bad-"+tc.key, bytes.NewReader(payload), map[string]string{
				tc.header: tc.badVal,
			})
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "BadDigest") {
				t.Fatalf("expected 400 BadDigest for %s, got %d: %s", tc.name, resp.StatusCode, body)
			}
			headBad, _ := doReq(t, client, http.MethodHead, baseURL+"/ckbkt/bad-"+tc.key, nil, nil)
			if headBad.StatusCode != http.StatusNotFound {
				t.Fatalf("bad checksum object should not exist, got %d", headBad.StatusCode)
			}

			// Valid checksum -> 200 OK and echoed on PUT, HEAD, GET.
			resp, _ = doReq(t, client, http.MethodPut, baseURL+"/ckbkt/"+tc.key, bytes.NewReader(payload), map[string]string{
				tc.header: tc.goodVal,
			})
			if resp.StatusCode != http.StatusOK || resp.Header.Get(tc.respCheck) != tc.goodVal {
				t.Fatalf("PUT %s mismatch: status=%d hdr=%q want=%q", tc.name, resp.StatusCode, resp.Header.Get(tc.respCheck), tc.goodVal)
			}

			headResp, _ := doReq(t, client, http.MethodHead, baseURL+"/ckbkt/"+tc.key, nil, nil)
			if headResp.StatusCode != http.StatusOK || headResp.Header.Get(tc.respCheck) != tc.goodVal {
				t.Fatalf("HEAD %s checksum missing: status=%d hdr=%q", tc.name, headResp.StatusCode, headResp.Header.Get(tc.respCheck))
			}

			getResp, gotBody := doReq(t, client, http.MethodGet, baseURL+"/ckbkt/"+tc.key, nil, nil)
			if getResp.StatusCode != http.StatusOK || !bytes.Equal(gotBody, payload) || getResp.Header.Get(tc.respCheck) != tc.goodVal {
				t.Fatalf("GET %s checksum missing: status=%d hdr=%q", tc.name, getResp.StatusCode, getResp.Header.Get(tc.respCheck))
			}
		})
	}

	// x-amz-sdk-checksum-algorithm auto-computation without client-supplied digest.
	resp, _ := doReq(t, client, http.MethodPut, baseURL+"/ckbkt/alg.txt", bytes.NewReader(payload), map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC32C",
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-checksum-crc32c") != b64CRC32C(payload) {
		t.Fatalf("sdk-checksum-algorithm failed: status=%d hdr=%q", resp.StatusCode, resp.Header.Get("x-amz-checksum-crc32c"))
	}

	// AWS chunked streaming trailer checksum (valid + mismatch).
	chunkedValid := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(payload), payload, b64CRC32(payload))
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/ckbkt/trailer.txt", strings.NewReader(chunkedValid), map[string]string{
		"X-Amz-Content-Sha256": streamingUnsignedTrail,
		"Content-Encoding":     "aws-chunked",
		"X-Amz-Trailer":        "x-amz-checksum-crc32",
	})
	if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-checksum-crc32") != b64CRC32(payload) {
		t.Fatalf("chunked trailer checksum failed: status=%d hdr=%q", resp.StatusCode, resp.Header.Get("x-amz-checksum-crc32"))
	}

	chunkedBad := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(payload), payload, b64CRC32([]byte("bad")))
	resp, body := doReq(t, client, http.MethodPut, baseURL+"/ckbkt/trailer-bad.txt", strings.NewReader(chunkedBad), map[string]string{
		"X-Amz-Content-Sha256": streamingUnsignedTrail,
		"Content-Encoding":     "aws-chunked",
		"X-Amz-Trailer":        "x-amz-checksum-crc32",
	})
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "BadDigest") {
		t.Fatalf("expected 400 BadDigest for bad trailer, got %d: %s", resp.StatusCode, body)
	}

	// UploadPart checksum verification + mismatch + CompleteMultipartUpload checksum.
	resp, initData := doReq(t, client, http.MethodPost, baseURL+"/ckbkt/mp.bin?uploads", nil, map[string]string{
		"x-amz-checksum-algorithm": "SHA256",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("init mp: %d %s", resp.StatusCode, initData)
	}
	var initRes xmlInitiateMultipartUploadResult
	_ = xml.Unmarshal(initData, &initRes)

	part1 := []byte("part-one-data")
	badPartResp, badPartBody := doReq(t, client, http.MethodPut,
		fmt.Sprintf("%s/ckbkt/mp.bin?partNumber=1&uploadId=%s", baseURL, initRes.UploadID),
		bytes.NewReader(part1),
		map[string]string{"x-amz-checksum-crc32": b64CRC32([]byte("nope"))},
	)
	if badPartResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(badPartBody), "BadDigest") {
		t.Fatalf("UploadPart bad checksum expected 400 BadDigest, got %d: %s", badPartResp.StatusCode, badPartBody)
	}

	goodPartResp, _ := doReq(t, client, http.MethodPut,
		fmt.Sprintf("%s/ckbkt/mp.bin?partNumber=1&uploadId=%s", baseURL, initRes.UploadID),
		bytes.NewReader(part1),
		map[string]string{"x-amz-checksum-crc32": b64CRC32(part1)},
	)
	if goodPartResp.StatusCode != http.StatusOK || goodPartResp.Header.Get("x-amz-checksum-crc32") != b64CRC32(part1) || goodPartResp.Header.Get("x-amz-checksum-sha256") != b64SHA256(part1) {
		t.Fatalf("UploadPart valid checksum mismatch: status=%d headers=%v", goodPartResp.StatusCode, goodPartResp.Header)
	}

	compXML := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, goodPartResp.Header.Get("ETag"))
	compResp, _ := doReq(t, client, http.MethodPost,
		fmt.Sprintf("%s/ckbkt/mp.bin?uploadId=%s", baseURL, initRes.UploadID),
		strings.NewReader(compXML), nil,
	)
	if compResp.StatusCode != http.StatusOK || compResp.Header.Get("x-amz-checksum-sha256") != b64SHA256(part1) {
		t.Fatalf("CompleteMultipartUpload checksum mismatch: status=%d hdr=%q", compResp.StatusCode, compResp.Header.Get("x-amz-checksum-sha256"))
	}

	// Restart service and verify persisted checksums survive.
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	_, baseURL2 := startTestService(t, dataDir, nil)
	headAfter, _ := doReq(t, client, http.MethodHead, baseURL2+"/ckbkt/sha256.txt", nil, nil)
	if headAfter.StatusCode != http.StatusOK || headAfter.Header.Get("x-amz-checksum-sha256") != b64SHA256(payload) {
		t.Fatalf("checksum lost after restart: status=%d hdr=%q", headAfter.StatusCode, headAfter.Header.Get("x-amz-checksum-sha256"))
	}
}

func TestObjectTaggingAndPersistence(t *testing.T) {
	dataDir := t.TempDir()
	svc, baseURL := startTestService(t, dataDir, nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/tagbkt", nil, nil)

	// PutObject with x-amz-tagging header.
	resp, _ := doReq(t, client, http.MethodPut, baseURL+"/tagbkt/item.txt", strings.NewReader("tagged"), map[string]string{
		"x-amz-tagging": "env=prod&team=core+infra",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put with tagging: %d", resp.StatusCode)
	}

	// HEAD & GET echo x-amz-tagging-count.
	headResp, _ := doReq(t, client, http.MethodHead, baseURL+"/tagbkt/item.txt", nil, nil)
	if headResp.Header.Get("x-amz-tagging-count") != "2" {
		t.Fatalf("HEAD tagging count expected 2, got %q", headResp.Header.Get("x-amz-tagging-count"))
	}
	getResp, _ := doReq(t, client, http.MethodGet, baseURL+"/tagbkt/item.txt", nil, nil)
	if getResp.Header.Get("x-amz-tagging-count") != "2" {
		t.Fatalf("GET tagging count expected 2, got %q", getResp.Header.Get("x-amz-tagging-count"))
	}

	// GET ?tagging XML.
	tagResp, tagBody := doReq(t, client, http.MethodGet, baseURL+"/tagbkt/item.txt?tagging", nil, nil)
	if tagResp.StatusCode != http.StatusOK {
		t.Fatalf("GET tagging: %d %s", tagResp.StatusCode, tagBody)
	}
	var parsed xmlTagging
	if err := xml.Unmarshal(tagBody, &parsed); err != nil {
		t.Fatalf("unmarshal tagging: %v", err)
	}
	if len(parsed.TagSet.Tags) != 2 || parsed.TagSet.Tags[0].Key != "env" || parsed.TagSet.Tags[0].Value != "prod" || parsed.TagSet.Tags[1].Key != "team" || parsed.TagSet.Tags[1].Value != "core infra" {
		t.Fatalf("unexpected tags: %+v", parsed.TagSet.Tags)
	}

	// CopyObject default (COPY) keeps tags.
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/tagbkt/copy-keep.txt", nil, map[string]string{
		"X-Amz-Copy-Source": "/tagbkt/item.txt",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("copy keep tags: %d", resp.StatusCode)
	}
	headKeep, _ := doReq(t, client, http.MethodHead, baseURL+"/tagbkt/copy-keep.txt", nil, nil)
	if headKeep.Header.Get("x-amz-tagging-count") != "2" {
		t.Fatalf("copied tags expected count 2, got %q", headKeep.Header.Get("x-amz-tagging-count"))
	}

	// CopyObject REPLACE replaces tags.
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/tagbkt/copy-replace.txt", nil, map[string]string{
		"X-Amz-Copy-Source":       "/tagbkt/item.txt",
		"X-Amz-Tagging-Directive": "REPLACE",
		"x-amz-tagging":           "tier=gold",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("copy replace tags: %d", resp.StatusCode)
	}
	_, repBody := doReq(t, client, http.MethodGet, baseURL+"/tagbkt/copy-replace.txt?tagging", nil, nil)
	var repTags xmlTagging
	_ = xml.Unmarshal(repBody, &repTags)
	if len(repTags.TagSet.Tags) != 1 || repTags.TagSet.Tags[0].Key != "tier" || repTags.TagSet.Tags[0].Value != "gold" {
		t.Fatalf("replaced tags mismatch: %+v", repTags.TagSet.Tags)
	}

	// PUT ?tagging replaces existing tags.
	putXML := `<Tagging><TagSet><Tag><Key>owner</Key><Value>alice</Value></Tag></TagSet></Tagging>`
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/tagbkt/item.txt?tagging", strings.NewReader(putXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT tagging: %d", resp.StatusCode)
	}

	// Duplicate key -> 400 InvalidTag.
	dupXML := `<Tagging><TagSet><Tag><Key>k</Key><Value>1</Value></Tag><Tag><Key>k</Key><Value>2</Value></Tag></TagSet></Tagging>`
	resp, body := doReq(t, client, http.MethodPut, baseURL+"/tagbkt/item.txt?tagging", strings.NewReader(dupXML), nil)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "InvalidTag") {
		t.Fatalf("duplicate tag expected 400 InvalidTag, got %d: %s", resp.StatusCode, body)
	}

	// Restart service and verify PUT ?tagging persisted.
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	_, baseURL2 := startTestService(t, dataDir, nil)
	_, afterBody := doReq(t, client, http.MethodGet, baseURL2+"/tagbkt/item.txt?tagging", nil, nil)
	var afterTags xmlTagging
	_ = xml.Unmarshal(afterBody, &afterTags)
	if len(afterTags.TagSet.Tags) != 1 || afterTags.TagSet.Tags[0].Key != "owner" || afterTags.TagSet.Tags[0].Value != "alice" {
		t.Fatalf("tags lost after restart: %+v", afterTags.TagSet.Tags)
	}

	// DELETE ?tagging removes all tags.
	delResp, _ := doReq(t, client, http.MethodDelete, baseURL2+"/tagbkt/item.txt?tagging", nil, nil)
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE tagging expected 204, got %d", delResp.StatusCode)
	}
	headCleared, _ := doReq(t, client, http.MethodHead, baseURL2+"/tagbkt/item.txt", nil, nil)
	if headCleared.Header.Get("x-amz-tagging-count") != "" {
		t.Fatalf("expected empty tagging count after delete, got %q", headCleared.Header.Get("x-amz-tagging-count"))
	}
}

func TestConditionalHeadersAndMultiRange(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/condbkt", nil, nil)
	payload := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	putResp, _ := doReq(t, client, http.MethodPut, baseURL+"/condbkt/data.txt", strings.NewReader(payload), map[string]string{
		"Content-Type": "text/plain",
	})
	etag := putResp.Header.Get("ETag")

	headResp, _ := doReq(t, client, http.MethodHead, baseURL+"/condbkt/data.txt", nil, nil)
	lastModStr := headResp.Header.Get("Last-Modified")
	lastMod, err := http.ParseTime(lastModStr)
	if err != nil {
		t.Fatalf("parse Last-Modified %q: %v", lastModStr, err)
	}
	pastStr := lastMod.Add(-10 * time.Second).UTC().Format(http.TimeFormat)
	futureStr := lastMod.Add(10 * time.Second).UTC().Format(http.TimeFormat)

	// If-Modified-Since == Last-Modified -> 304; future -> 304; past -> 200.
	for _, ts := range []string{lastModStr, futureStr} {
		r, _ := doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Modified-Since": ts})
		if r.StatusCode != http.StatusNotModified {
			t.Fatalf("If-Modified-Since %s expected 304, got %d", ts, r.StatusCode)
		}
		rh, _ := doReq(t, client, http.MethodHead, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Modified-Since": ts})
		if rh.StatusCode != http.StatusNotModified {
			t.Fatalf("HEAD If-Modified-Since %s expected 304, got %d", ts, rh.StatusCode)
		}
	}
	r, body := doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Modified-Since": pastStr})
	if r.StatusCode != http.StatusOK || string(body) != payload {
		t.Fatalf("If-Modified-Since past expected 200, got %d", r.StatusCode)
	}

	// If-Unmodified-Since: past -> 412; equal/future -> 200.
	r, _ = doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Unmodified-Since": pastStr})
	if r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("If-Unmodified-Since past expected 412, got %d", r.StatusCode)
	}
	r, _ = doReq(t, client, http.MethodHead, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Unmodified-Since": pastStr})
	if r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("HEAD If-Unmodified-Since past expected 412, got %d", r.StatusCode)
	}
	r, _ = doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{"If-Unmodified-Since": lastModStr})
	if r.StatusCode != http.StatusOK {
		t.Fatalf("If-Unmodified-Since equal expected 200, got %d", r.StatusCode)
	}

	// Precedence: If-Match (matching) overrides failing If-Unmodified-Since -> 200.
	r, _ = doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{
		"If-Match":            etag,
		"If-Unmodified-Since": pastStr,
	})
	if r.StatusCode != http.StatusOK {
		t.Fatalf("If-Match should override If-Unmodified-Since, got %d", r.StatusCode)
	}

	// Precedence: If-None-Match (non-matching) overrides If-Modified-Since -> 200.
	r, _ = doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{
		"If-None-Match":     `"different-etag"`,
		"If-Modified-Since": futureStr,
	})
	if r.StatusCode != http.StatusOK {
		t.Fatalf("If-None-Match should override If-Modified-Since, got %d", r.StatusCode)
	}

	// Multi-range GET: bytes=0-3, 10-15, -4 -> 206 multipart/byteranges.
	mrResp, mrBody := doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{
		"Range": "bytes=0-3, 10-15, -4",
	})
	if mrResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("multi-range expected 206, got %d: %s", mrResp.StatusCode, mrBody)
	}
	mediaType, params, err := mime.ParseMediaType(mrResp.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/byteranges" || params["boundary"] == "" {
		t.Fatalf("unexpected multi-range Content-Type: %q (err=%v)", mrResp.Header.Get("Content-Type"), err)
	}
	mr := multipart.NewReader(bytes.NewReader(mrBody), params["boundary"])
	type wantPart struct {
		cr   string
		body string
	}
	expectedParts := []wantPart{
		{fmt.Sprintf("bytes 0-3/%d", len(payload)), "0123"},
		{fmt.Sprintf("bytes 10-15/%d", len(payload)), "ABCDEF"},
		{fmt.Sprintf("bytes %d-%d/%d", len(payload)-4, len(payload)-1, len(payload)), "WXYZ"},
	}
	for i, wp := range expectedParts {
		part, err := mr.NextPart()
		if err != nil {
			t.Fatalf("part %d NextPart error: %v", i, err)
		}
		gotData, _ := io.ReadAll(part)
		part.Close()
		if part.Header.Get("Content-Range") != wp.cr || part.Header.Get("Content-Type") != "text/plain" || string(gotData) != wp.body {
			t.Fatalf("part %d mismatch: cr=%q ct=%q body=%q want=(%q, text/plain, %q)",
				i, part.Header.Get("Content-Range"), part.Header.Get("Content-Type"), gotData, wp.cr, wp.body)
		}
	}
	if _, err := mr.NextPart(); err != io.EOF {
		t.Fatalf("expected EOF after 3 range parts, got %v", err)
	}

	// Invalid multi-range -> 416.
	badMR, _ := doReq(t, client, http.MethodGet, baseURL+"/condbkt/data.txt", nil, map[string]string{
		"Range": "bytes=5-2, 0-3",
	})
	if badMR.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("invalid multi-range expected 416, got %d", badMR.StatusCode)
	}
}

func buildMultipartPost(t *testing.T, fields map[string]string, fileName, fileCT string, fileData []byte) (string, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatalf("WriteField %s: %v", k, err)
		}
	}
	if fileData != nil {
		h := make(textproto.MIMEHeader)
		h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename="%s"`, fileName))
		if fileCT != "" {
			h.Set("Content-Type", fileCT)
		}
		pw, err := mw.CreatePart(h)
		if err != nil {
			t.Fatalf("CreatePart: %v", err)
		}
		if _, err := pw.Write(fileData); err != nil {
			t.Fatalf("Write file part: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close multipart writer: %v", err)
	}
	return mw.FormDataContentType(), &buf
}

func TestPresignedBrowserPostUpload(t *testing.T) {
	// 1) Unsigned browser POST (require_auth=false) with ${filename} and 204/200/201 status codes.
	_, openURL := startTestService(t, "", map[string]any{
		"access_key":   "ak",
		"secret_key":   "sk",
		"region":       "us-east-1",
		"require_auth": false,
	})
	client := &http.Client{Timeout: 5 * time.Second}
	doReq(t, client, http.MethodPut, openURL+"/uploads", nil, nil)

	ct, body := buildMultipartPost(t, map[string]string{
		"key":              "user/${filename}",
		"Content-Type":     "text/plain",
		"x-amz-meta-agent": "browser",
	}, "hello.txt", "text/plain", []byte("browser-upload-204"))
	resp, _ := doReq(t, client, http.MethodPost, openURL+"/uploads", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("ETag") == "" {
		t.Fatalf("default POST expected 204, got %d", resp.StatusCode)
	}
	getResp, got := doReq(t, client, http.MethodGet, openURL+"/uploads/user/hello.txt", nil, nil)
	if getResp.StatusCode != http.StatusOK || string(got) != "browser-upload-204" || getResp.Header.Get("x-amz-meta-agent") != "browser" {
		t.Fatalf("uploaded object mismatch: status=%d body=%q meta=%q", getResp.StatusCode, got, getResp.Header.Get("x-amz-meta-agent"))
	}

	// success_action_status=200
	ct, body = buildMultipartPost(t, map[string]string{
		"key":                   "status200.txt",
		"success_action_status": "200",
	}, "a.txt", "", []byte("ok200"))
	resp, _ = doReq(t, client, http.MethodPost, openURL+"/uploads", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST success_action_status=200 expected 200, got %d", resp.StatusCode)
	}

	// Even when require_auth=false, supplying Policy+X-Amz-Signature MUST be verified.
	badPol, _ := json.Marshal(map[string]any{
		"expiration": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		"conditions": []any{map[string]string{"bucket": "uploads"}},
	})
	polB64, amzDate, scope, _ := SignPostPolicy(badPol, "sk", "us-east-1", time.Now())
	ct, body = buildMultipartPost(t, map[string]string{
		"key":              "bad-sig.txt",
		"Policy":           polB64,
		"X-Amz-Algorithm":  sigV4Algorithm,
		"X-Amz-Credential": "ak/" + scope,
		"X-Amz-Date":       amzDate,
		"X-Amz-Signature":  "0000000000000000000000000000000000000000000000000000000000000000",
	}, "bad.txt", "", []byte("nope"))
	resp, respBody := doReq(t, client, http.MethodPost, openURL+"/uploads", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(respBody), "SignatureDoesNotMatch") {
		t.Fatalf("expected 403 SignatureDoesNotMatch when Policy+bad sig sent, got %d: %s", resp.StatusCode, respBody)
	}

	// 2) Strict require_auth=true browser POST with full Policy conditions + 201 XML response.
	_, authURL := startTestService(t, "", map[string]any{
		"access_key":   "postak",
		"secret_key":   "postsecret",
		"region":       "us-east-1",
		"require_auth": true,
	})
	// Create bucket with signed PUT.
	mkReq, _ := http.NewRequest(http.MethodPut, authURL+"/strict", nil)
	SignRequestHeader(mkReq, "postak", "postsecret", "us-east-1", emptySHA256, time.Now())
	mkResp, err := client.Do(mkReq)
	if err != nil || mkResp.StatusCode != http.StatusOK {
		t.Fatalf("create strict bucket failed: err=%v resp=%v", err, mkResp)
	}
	mkResp.Body.Close()

	// Unsigned POST rejected with 403.
	ct, body = buildMultipartPost(t, map[string]string{"key": "noauth.txt"}, "a.txt", "", []byte("x"))
	resp, _ = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unsigned POST under require_auth=true expected 403, got %d", resp.StatusCode)
	}

	// Valid signed POST with bucket, eq, starts-with, content-length-range, ${filename}, and 201 XML.
	now := time.Now().UTC()
	policyDoc, _ := json.Marshal(map[string]any{
		"expiration": now.Add(10 * time.Minute).Format(time.RFC3339),
		"conditions": []any{
			map[string]string{"bucket": "strict"},
			[]string{"starts-with", "$key", "avatars/"},
			[]string{"eq", "$Content-Type", "image/png"},
			[]string{"eq", "$success_action_status", "201"},
			[]any{"content-length-range", 4, 64},
		},
	})
	polB64, amzDate, scope, sig := SignPostPolicy(policyDoc, "postsecret", "us-east-1", now)

	fileBytes := []byte("PNG-IMAGE-DATA-12345")
	ct, body = buildMultipartPost(t, map[string]string{
		"key":                   "avatars/${filename}",
		"Content-Type":          "image/png",
		"success_action_status": "201",
		"x-amz-meta-user":       "leo",
		"Policy":                polB64,
		"X-Amz-Algorithm":       sigV4Algorithm,
		"X-Amz-Credential":      "postak/" + scope,
		"X-Amz-Date":            amzDate,
		"X-Amz-Signature":       sig,
	}, "pic.png", "image/png", fileBytes)
	resp, respBody = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("valid signed POST expected 201, got %d: %s", resp.StatusCode, respBody)
	}
	var postRes xmlPostResponse
	if err := xml.Unmarshal(respBody, &postRes); err != nil {
		t.Fatalf("unmarshal PostResponse: %v body=%s", err, respBody)
	}
	if postRes.Bucket != "strict" || postRes.Key != "avatars/pic.png" || postRes.ETag == "" {
		t.Fatalf("unexpected PostResponse: %+v", postRes)
	}

	// Violation: content-length-range too large -> 400 EntityTooLarge.
	ct, body = buildMultipartPost(t, map[string]string{
		"key":                   "avatars/${filename}",
		"Content-Type":          "image/png",
		"success_action_status": "201",
		"Policy":                polB64,
		"X-Amz-Algorithm":       sigV4Algorithm,
		"X-Amz-Credential":      "postak/" + scope,
		"X-Amz-Date":            amzDate,
		"X-Amz-Signature":       sig,
	}, "big.png", "image/png", bytes.Repeat([]byte("A"), 100))
	resp, respBody = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(respBody), "EntityTooLarge") {
		t.Fatalf("expected 400 EntityTooLarge, got %d: %s", resp.StatusCode, respBody)
	}

	// Violation: content-length-range too small -> 400 EntityTooSmall.
	ct, body = buildMultipartPost(t, map[string]string{
		"key":                   "avatars/${filename}",
		"Content-Type":          "image/png",
		"success_action_status": "201",
		"Policy":                polB64,
		"X-Amz-Algorithm":       sigV4Algorithm,
		"X-Amz-Credential":      "postak/" + scope,
		"X-Amz-Date":            amzDate,
		"X-Amz-Signature":       sig,
	}, "tiny.png", "image/png", []byte("ab"))
	resp, respBody = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(respBody), "EntityTooSmall") {
		t.Fatalf("expected 400 EntityTooSmall, got %d: %s", resp.StatusCode, respBody)
	}

	// Violation: starts-with prefix mismatch -> 403 AccessDenied.
	ct, body = buildMultipartPost(t, map[string]string{
		"key":                   "other/${filename}",
		"Content-Type":          "image/png",
		"success_action_status": "201",
		"Policy":                polB64,
		"X-Amz-Algorithm":       sigV4Algorithm,
		"X-Amz-Credential":      "postak/" + scope,
		"X-Amz-Date":            amzDate,
		"X-Amz-Signature":       sig,
	}, "pic.png", "image/png", fileBytes)
	resp, respBody = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(respBody), "AccessDenied") {
		t.Fatalf("expected 403 AccessDenied for prefix mismatch, got %d: %s", resp.StatusCode, respBody)
	}

	// Violation: expired policy -> 403 AccessDenied.
	expPol, _ := json.Marshal(map[string]any{
		"expiration": now.Add(-1 * time.Minute).Format(time.RFC3339),
		"conditions": []any{map[string]string{"bucket": "strict"}},
	})
	expB64, expDate, expScope, expSig := SignPostPolicy(expPol, "postsecret", "us-east-1", now)
	ct, body = buildMultipartPost(t, map[string]string{
		"key":              "avatars/exp.png",
		"Policy":           expB64,
		"X-Amz-Algorithm":  sigV4Algorithm,
		"X-Amz-Credential": "postak/" + expScope,
		"X-Amz-Date":       expDate,
		"X-Amz-Signature":  expSig,
	}, "exp.png", "", fileBytes)
	resp, respBody = doReq(t, client, http.MethodPost, authURL+"/strict", body, map[string]string{"Content-Type": ct})
	if resp.StatusCode != http.StatusForbidden || !strings.Contains(string(respBody), "Policy expired") {
		t.Fatalf("expected 403 Policy expired, got %d: %s", resp.StatusCode, respBody)
	}
}

func TestObjectVersioningLifecycleCompactionAndRestart(t *testing.T) {
	dataDir := t.TempDir()
	svc, baseURL := startTestService(t, dataDir, nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/verbkt", nil, nil)

	// Unversioned bucket: GET ?versioning has empty Status; PUT omits x-amz-version-id.
	resp, data := doReq(t, client, http.MethodGet, baseURL+"/verbkt?versioning", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET versioning: %d", resp.StatusCode)
	}
	var vcfg xmlVersioningConfiguration
	_ = xml.Unmarshal(data, &vcfg)
	if vcfg.Status != "" {
		t.Fatalf("expected empty versioning status initially, got %q", vcfg.Status)
	}
	putUnver, _ := doReq(t, client, http.MethodPut, baseURL+"/verbkt/pre.txt", strings.NewReader("v0"), nil)
	if putUnver.Header.Get("x-amz-version-id") != "" {
		t.Fatalf("unversioned bucket should not return x-amz-version-id, got %q", putUnver.Header.Get("x-amz-version-id"))
	}

	// Enable versioning.
	enableXML := `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/verbkt?versioning", strings.NewReader(enableXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT versioning Enabled: %d", resp.StatusCode)
	}
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/verbkt?versioning", nil, nil)
	_ = xml.Unmarshal(data, &vcfg)
	if vcfg.Status != "Enabled" {
		t.Fatalf("expected Enabled, got %q", vcfg.Status)
	}

	// Put v1 and v2 for the same key.
	r1, _ := doReq(t, client, http.MethodPut, baseURL+"/verbkt/docs/doc.txt", strings.NewReader("version-one"), map[string]string{
		"x-amz-tagging":        "rev=1",
		"x-amz-checksum-crc32": b64CRC32([]byte("version-one")),
	})
	v1 := r1.Header.Get("x-amz-version-id")
	if r1.StatusCode != http.StatusOK || v1 == "" || v1 == "null" {
		t.Fatalf("PUT v1 failed: status=%d ver=%q", r1.StatusCode, v1)
	}

	// Verify disk blob filename matches blobs/<bucket>/<sha256(key)>__v_<versionId>.
	keySum := sha256.Sum256([]byte("docs/doc.txt"))
	v1BlobPath := filepath.Join(dataDir, "blobs", "verbkt", hex.EncodeToString(keySum[:])+"__v_"+v1)
	if _, err := os.Stat(v1BlobPath); err != nil {
		t.Fatalf("expected versioned blob at %s: %v", v1BlobPath, err)
	}

	r2, _ := doReq(t, client, http.MethodPut, baseURL+"/verbkt/docs/doc.txt", strings.NewReader("version-two"), map[string]string{
		"x-amz-tagging": "rev=2",
	})
	v2 := r2.Header.Get("x-amz-version-id")
	if r2.StatusCode != http.StatusOK || v2 == "" || v2 == v1 {
		t.Fatalf("PUT v2 failed: status=%d v2=%q v1=%q", r2.StatusCode, v2, v1)
	}

	// Latest GET returns v2; explicit ?versionId=v1 returns v1!
	gLatest, bLatest := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt", nil, nil)
	if string(bLatest) != "version-two" || gLatest.Header.Get("x-amz-version-id") != v2 {
		t.Fatalf("latest GET mismatch: body=%q ver=%q", bLatest, gLatest.Header.Get("x-amz-version-id"))
	}
	gV1, bV1 := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt?versionId="+v1, nil, nil)
	if gV1.StatusCode != http.StatusOK || string(bV1) != "version-one" || gV1.Header.Get("x-amz-version-id") != v1 || gV1.Header.Get("x-amz-checksum-crc32") != b64CRC32([]byte("version-one")) {
		t.Fatalf("v1 GET mismatch: status=%d body=%q ver=%q", gV1.StatusCode, bV1, gV1.Header.Get("x-amz-version-id"))
	}

	// Per-version tagging check.
	_, tagV1Body := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt?tagging&versionId="+v1, nil, nil)
	if !strings.Contains(string(tagV1Body), "<Value>1</Value>") {
		t.Fatalf("v1 tags mismatch: %s", tagV1Body)
	}

	// CopyObject from specific source versionId=v1 creates v3 with v1's content.
	copyResp, _ := doReq(t, client, http.MethodPut, baseURL+"/verbkt/docs/copied.txt", nil, map[string]string{
		"X-Amz-Copy-Source": "/verbkt/docs/doc.txt?versionId=" + v1,
	})
	if copyResp.StatusCode != http.StatusOK || copyResp.Header.Get("x-amz-version-id") == "" || copyResp.Header.Get("x-amz-copy-source-version-id") != v1 {
		t.Fatalf("CopyObject versioned failed: status=%d headers=%v", copyResp.StatusCode, copyResp.Header)
	}
	_, copiedData := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/copied.txt", nil, nil)
	if string(copiedData) != "version-one" {
		t.Fatalf("copied from v1 body mismatch: %q", copiedData)
	}

	// DELETE without versionId creates a DeleteMarker.
	delResp, _ := doReq(t, client, http.MethodDelete, baseURL+"/verbkt/docs/doc.txt", nil, nil)
	dmVer := delResp.Header.Get("x-amz-version-id")
	if delResp.StatusCode != http.StatusNoContent || delResp.Header.Get("x-amz-delete-marker") != "true" || dmVer == "" {
		t.Fatalf("DELETE expected DeleteMarker: status=%d headers=%v", delResp.StatusCode, delResp.Header)
	}

	// Subsequent GET without versionId returns 404 with x-amz-delete-marker: true.
	gDel, _ := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt", nil, nil)
	if gDel.StatusCode != http.StatusNotFound || gDel.Header.Get("x-amz-delete-marker") != "true" {
		t.Fatalf("GET deleted key expected 404 + delete-marker, got %d headers=%v", gDel.StatusCode, gDel.Header)
	}
	// GET with DeleteMarker's versionId returns 405 MethodNotAllowed.
	gDM, _ := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt?versionId="+dmVer, nil, nil)
	if gDM.StatusCode != http.StatusMethodNotAllowed || gDM.Header.Get("x-amz-delete-marker") != "true" {
		t.Fatalf("GET DeleteMarker version expected 405, got %d headers=%v", gDM.StatusCode, gDM.Header)
	}
	// Prior version v1 is still accessible!
	gV1AfterDel, bV1AfterDel := doReq(t, client, http.MethodGet, baseURL+"/verbkt/docs/doc.txt?versionId="+v1, nil, nil)
	if gV1AfterDel.StatusCode != http.StatusOK || string(bV1AfterDel) != "version-one" {
		t.Fatalf("v1 should remain readable after delete marker: status=%d body=%q", gV1AfterDel.StatusCode, bV1AfterDel)
	}

	// GET ?versions with prefix & delimiter.
	lvResp, lvBody := doReq(t, client, http.MethodGet, baseURL+"/verbkt?versions&prefix=docs/", nil, nil)
	if lvResp.StatusCode != http.StatusOK {
		t.Fatalf("ListObjectVersions failed: %d %s", lvResp.StatusCode, lvBody)
	}
	var lv xmlListVersionsResult
	if err := xml.Unmarshal(lvBody, &lv); err != nil {
		t.Fatalf("unmarshal ListVersionsResult: %v", err)
	}
	if len(lv.DeleteMarkers) != 1 || lv.DeleteMarkers[0].VersionID != dmVer || !lv.DeleteMarkers[0].IsLatest {
		t.Fatalf("expected 1 latest DeleteMarker, got %+v", lv.DeleteMarkers)
	}
	if len(lv.Versions) != 3 { // copied.txt + doc.txt v2 + doc.txt v1
		t.Fatalf("expected 3 versions under docs/, got %d: %+v", len(lv.Versions), lv.Versions)
	}

	// Delimiter grouping on ?versions.
	lvDelimResp, lvDelimBody := doReq(t, client, http.MethodGet, baseURL+"/verbkt?versions&delimiter=/", nil, nil)
	if lvDelimResp.StatusCode != http.StatusOK {
		t.Fatalf("ListObjectVersions delimiter failed: %d", lvDelimResp.StatusCode)
	}
	var lvDelim xmlListVersionsResult
	_ = xml.Unmarshal(lvDelimBody, &lvDelim)
	if len(lvDelim.CommonPrefixes) != 1 || lvDelim.CommonPrefixes[0].Prefix != "docs/" || len(lvDelim.Versions) != 1 || lvDelim.Versions[0].VersionID != "null" {
		t.Fatalf("unexpected delimiter ListVersionsResult: prefixes=%+v versions=%+v", lvDelim.CommonPrefixes, lvDelim.Versions)
	}

	// Pagination with max-keys=2 across ?versions.
	_, page1Body := doReq(t, client, http.MethodGet, baseURL+"/verbkt?versions&prefix=docs/&max-keys=2", nil, nil)
	var page1 xmlListVersionsResult
	_ = xml.Unmarshal(page1Body, &page1)
	if !page1.IsTruncated || page1.NextKeyMarker == "" || page1.NextVersionIDMarker == "" {
		t.Fatalf("expected truncated page1, got %+v", page1)
	}
	_, page2Body := doReq(t, client, http.MethodGet, fmt.Sprintf("%s/verbkt?versions&prefix=docs/&max-keys=2&key-marker=%s&version-id-marker=%s", baseURL, page1.NextKeyMarker, page1.NextVersionIDMarker), nil, nil)
	var page2 xmlListVersionsResult
	_ = xml.Unmarshal(page2Body, &page2)
	totalPaged := len(page1.Versions) + len(page1.DeleteMarkers) + len(page2.Versions) + len(page2.DeleteMarkers)
	if totalPaged != 4 || page2.IsTruncated {
		t.Fatalf("paginated ListObjectVersions mismatch: total=%d p1=%+v p2=%+v", totalPaged, page1, page2)
	}

	// Force journal compaction and restart to verify full version history persistence!
	svc.runMu.RLock()
	bs := svc.rt.store.buckets["verbkt"]
	bs.mu.Lock()
	svc.rt.store.compactJournalLocked(bs)
	bs.mu.Unlock()
	svc.runMu.RUnlock()

	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	_, baseURL2 := startTestService(t, dataDir, nil)

	// After restart: versioning config, delete marker, and old versions are intact.
	_, vcfgAfter := doReq(t, client, http.MethodGet, baseURL2+"/verbkt?versioning", nil, nil)
	if !strings.Contains(string(vcfgAfter), "<Status>Enabled</Status>") {
		t.Fatalf("versioning config lost after restart: %s", vcfgAfter)
	}
	gDelAfter, _ := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt", nil, nil)
	if gDelAfter.StatusCode != http.StatusNotFound || gDelAfter.Header.Get("x-amz-delete-marker") != "true" {
		t.Fatalf("delete marker lost after restart: status=%d headers=%v", gDelAfter.StatusCode, gDelAfter.Header)
	}
	gV1After, bV1After := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt?versionId="+v1, nil, nil)
	if gV1After.StatusCode != http.StatusOK || string(bV1After) != "version-one" {
		t.Fatalf("v1 lost after restart: status=%d body=%q", gV1After.StatusCode, bV1After)
	}

	// Permanently DELETE the DeleteMarker -> restores v2 as latest!
	delDM, _ := doReq(t, client, http.MethodDelete, baseURL2+"/verbkt/docs/doc.txt?versionId="+dmVer, nil, nil)
	if delDM.StatusCode != http.StatusNoContent || delDM.Header.Get("x-amz-delete-marker") != "true" || delDM.Header.Get("x-amz-version-id") != dmVer {
		t.Fatalf("delete DeleteMarker failed: status=%d headers=%v", delDM.StatusCode, delDM.Header)
	}
	gRestored, bRestored := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt", nil, nil)
	if gRestored.StatusCode != http.StatusOK || string(bRestored) != "version-two" || gRestored.Header.Get("x-amz-version-id") != v2 {
		t.Fatalf("restored latest mismatch: status=%d body=%q ver=%q", gRestored.StatusCode, bRestored, gRestored.Header.Get("x-amz-version-id"))
	}

	// Permanently DELETE v1 -> removes version and deletes its disk blob.
	delV1, _ := doReq(t, client, http.MethodDelete, baseURL2+"/verbkt/docs/doc.txt?versionId="+v1, nil, nil)
	if delV1.StatusCode != http.StatusNoContent || delV1.Header.Get("x-amz-version-id") != v1 {
		t.Fatalf("delete v1 failed: status=%d", delV1.StatusCode)
	}
	if _, err := os.Stat(v1BlobPath); !os.IsNotExist(err) {
		t.Fatalf("expected v1 blob file to be removed, stat err=%v", err)
	}
	gGone, _ := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt?versionId="+v1, nil, nil)
	if gGone.StatusCode != http.StatusNotFound {
		t.Fatalf("deleted v1 expected 404, got %d", gGone.StatusCode)
	}

	// Suspend versioning -> new put gets unversioned ("null") while keeping v2 accessible.
	suspendXML := `<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>`
	resp, _ = doReq(t, client, http.MethodPut, baseURL2+"/verbkt?versioning", strings.NewReader(suspendXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT versioning Suspended: %d", resp.StatusCode)
	}
	rSusp, _ := doReq(t, client, http.MethodPut, baseURL2+"/verbkt/docs/doc.txt", strings.NewReader("suspended-latest"), nil)
	if rSusp.StatusCode != http.StatusOK || rSusp.Header.Get("x-amz-version-id") != "" {
		t.Fatalf("Suspended PUT mismatch: status=%d ver=%q", rSusp.StatusCode, rSusp.Header.Get("x-amz-version-id"))
	}
	_, bSusp := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt", nil, nil)
	_, bV2Still := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/docs/doc.txt?versionId="+v2, nil, nil)
	if string(bSusp) != "suspended-latest" || string(bV2Still) != "version-two" {
		t.Fatalf("Suspended versioning read mismatch: latest=%q v2=%q", bSusp, bV2Still)
	}

	// Concurrency stress under -race: parallel puts, gets, tag updates, and version listing.
	doReq(t, client, http.MethodPut, baseURL2+"/verbkt?versioning", strings.NewReader(enableXML), nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				payload := fmt.Sprintf("w%d-iter%d", id, j)
				pr, _ := doReq(t, client, http.MethodPut, baseURL2+"/verbkt/race.txt", strings.NewReader(payload), map[string]string{
					"x-amz-checksum-crc32": b64CRC32([]byte(payload)),
					"x-amz-tagging":        fmt.Sprintf("w=%d", id),
				})
				if pr.StatusCode != http.StatusOK {
					t.Errorf("concurrent put failed: %d", pr.StatusCode)
					return
				}
				ver := pr.Header.Get("x-amz-version-id")
				gr, gb := doReq(t, client, http.MethodGet, baseURL2+"/verbkt/race.txt?versionId="+ver, nil, nil)
				if gr.StatusCode != http.StatusOK || string(gb) != payload {
					t.Errorf("concurrent get %s failed: status=%d body=%q", ver, gr.StatusCode, gb)
				}
			}
		}(i)
	}
	wg.Wait()
}
