package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func startTestService(t *testing.T, dataDir string, extraOpts map[string]any) (*Service, string) {
	t.Helper()
	if dataDir == "" {
		dataDir = t.TempDir()
	}
	svc := New().(*Service)
	opts := core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: extraOpts,
	}
	if err := svc.Start(context.Background(), opts); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc, "http://" + svc.endpointHost()
}

func doReq(t *testing.T, client *http.Client, method, urlStr string, body io.Reader, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, urlStr, body)
	if err != nil {
		t.Fatalf("NewRequest %s %s: %v", method, urlStr, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do %s %s: %v", method, urlStr, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll %s %s: %v", method, urlStr, err)
	}
	return resp, data
}

func TestBucketCRUDLocationAndCORS(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}

	// Invalid bucket name
	resp, data := doReq(t, client, http.MethodPut, baseURL+"/Invalid_Bucket!", nil, nil)
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(data), "InvalidBucketName") {
		t.Fatalf("expected 400 InvalidBucketName, got %d: %s", resp.StatusCode, data)
	}

	// Create bucket
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/photos", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create bucket: got %d", resp.StatusCode)
	}

	// Duplicate bucket -> 409 BucketAlreadyOwnedByYou
	resp, data = doReq(t, client, http.MethodPut, baseURL+"/photos", nil, nil)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(data), "BucketAlreadyOwnedByYou") {
		t.Fatalf("expected 409 BucketAlreadyOwnedByYou, got %d: %s", resp.StatusCode, data)
	}

	// Head bucket
	resp, _ = doReq(t, client, http.MethodHead, baseURL+"/photos", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("head bucket: got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, client, http.MethodHead, baseURL+"/missing", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("head missing bucket: got %d", resp.StatusCode)
	}

	// ListAllMyBuckets
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list buckets: got %d", resp.StatusCode)
	}
	var listRes xmlListAllMyBucketsResult
	if err := xml.Unmarshal(data, &listRes); err != nil {
		t.Fatalf("unmarshal ListAllMyBucketsResult: %v", err)
	}
	if len(listRes.Buckets.Bucket) != 1 || listRes.Buckets.Bucket[0].Name != "photos" {
		t.Fatalf("unexpected buckets: %+v", listRes.Buckets.Bucket)
	}

	// GetBucketLocation
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/photos?location", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "us-east-1") {
		t.Fatalf("location: got %d %s", resp.StatusCode, data)
	}

	// Bucket CORS: GET before PUT -> 404
	resp, _ = doReq(t, client, http.MethodGet, baseURL+"/photos?cors", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 before CORS PUT, got %d", resp.StatusCode)
	}

	corsXML := `<CORSConfiguration><CORSRule><AllowedOrigin>https://app.local</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedHeader>*</AllowedHeader><MaxAgeSeconds>300</MaxAgeSeconds></CORSRule></CORSConfiguration>`
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/photos?cors", strings.NewReader(corsXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put cors: got %d", resp.StatusCode)
	}

	resp, data = doReq(t, client, http.MethodGet, baseURL+"/photos?cors", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "https://app.local") {
		t.Fatalf("get cors: got %d %s", resp.StatusCode, data)
	}

	resp, _ = doReq(t, client, http.MethodDelete, baseURL+"/photos?cors", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete cors: got %d", resp.StatusCode)
	}

	// Non-empty delete -> 409 BucketNotEmpty
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/photos/a.txt", strings.NewReader("hi"), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put object: got %d", resp.StatusCode)
	}
	resp, data = doReq(t, client, http.MethodDelete, baseURL+"/photos", nil, nil)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(data), "BucketNotEmpty") {
		t.Fatalf("expected 409 BucketNotEmpty, got %d: %s", resp.StatusCode, data)
	}

	// Delete object then delete bucket
	resp, _ = doReq(t, client, http.MethodDelete, baseURL+"/photos/a.txt", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete object: got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, client, http.MethodDelete, baseURL+"/photos", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete bucket: got %d", resp.StatusCode)
	}
}

func TestObjectCRUDRangeConditionalsCopyAndVirtualHost(t *testing.T) {
	svc, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/files", nil, nil)

	payload := "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	expectedSum := md5.Sum([]byte(payload))
	expectedETag := `"` + hex.EncodeToString(expectedSum[:]) + `"`

	// PutObject with Content-Type and custom x-amz-meta-*
	resp, _ := doReq(t, client, http.MethodPut, baseURL+"/files/docs/hello.txt", strings.NewReader(payload), map[string]string{
		"Content-Type":     "text/plain",
		"x-amz-meta-owner": "leo",
		"x-amz-meta-tier":  "gold",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("put object: %d", resp.StatusCode)
	}
	if resp.Header.Get("ETag") != expectedETag {
		t.Fatalf("etag mismatch: got %s want %s", resp.Header.Get("ETag"), expectedETag)
	}

	// HeadObject
	resp, _ = doReq(t, client, http.MethodHead, baseURL+"/files/docs/hello.txt", nil, nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("x-amz-meta-owner") != "leo" || resp.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("head object failed: status=%d headers=%v", resp.StatusCode, resp.Header)
	}

	// GetObject full + response overrides
	resp, data := doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt?response-content-type=application/octet-stream&response-content-disposition=attachment", nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != payload {
		t.Fatalf("get object failed: status=%d body=%q", resp.StatusCode, data)
	}
	if resp.Header.Get("Content-Type") != "application/octet-stream" || resp.Header.Get("Content-Disposition") != "attachment" {
		t.Fatalf("response overrides ignored: %v", resp.Header)
	}

	// Conditional: If-None-Match -> 304
	resp, _ = doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt", nil, map[string]string{
		"If-None-Match": expectedETag,
	})
	if resp.StatusCode != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", resp.StatusCode)
	}

	// Conditional: If-Match mismatch -> 412
	resp, _ = doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt", nil, map[string]string{
		"If-Match": `"deadbeef"`,
	})
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 PreconditionFailed, got %d", resp.StatusCode)
	}

	// Byte-Range: 0-9
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt", nil, map[string]string{
		"Range": "bytes=0-9",
	})
	if resp.StatusCode != http.StatusPartialContent || string(data) != "0123456789" {
		t.Fatalf("range 0-9: status=%d body=%q", resp.StatusCode, data)
	}
	if resp.Header.Get("Content-Range") != fmt.Sprintf("bytes 0-9/%d", len(payload)) {
		t.Fatalf("unexpected Content-Range: %s", resp.Header.Get("Content-Range"))
	}

	// Byte-Range suffix: -6
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt", nil, map[string]string{
		"Range": "bytes=-6",
	})
	if resp.StatusCode != http.StatusPartialContent || string(data) != "UVWXYZ" {
		t.Fatalf("range -6: status=%d body=%q", resp.StatusCode, data)
	}

	// Invalid range -> 416
	resp, _ = doReq(t, client, http.MethodGet, baseURL+"/files/docs/hello.txt", nil, map[string]string{
		"Range": "bytes=999-1005",
	})
	if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("expected 416 InvalidRange, got %d", resp.StatusCode)
	}

	// CopyObject (COPY metadata)
	resp, data = doReq(t, client, http.MethodPut, baseURL+"/files/docs/copy.txt", nil, map[string]string{
		"X-Amz-Copy-Source": "/files/docs/hello.txt",
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), hex.EncodeToString(expectedSum[:])) {
		t.Fatalf("copy object failed: status=%d body=%s", resp.StatusCode, data)
	}
	resp, _ = doReq(t, client, http.MethodHead, baseURL+"/files/docs/copy.txt", nil, nil)
	if resp.Header.Get("x-amz-meta-owner") != "leo" {
		t.Fatalf("copied metadata missing: %v", resp.Header)
	}

	// CopyObject (REPLACE metadata)
	resp, _ = doReq(t, client, http.MethodPut, baseURL+"/files/docs/copy2.txt", nil, map[string]string{
		"X-Amz-Copy-Source":        "/files/docs/hello.txt",
		"X-Amz-Metadata-Directive": "REPLACE",
		"Content-Type":             "text/markdown",
		"x-amz-meta-owner":         "alice",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("copy replace failed: %d", resp.StatusCode)
	}
	resp, _ = doReq(t, client, http.MethodHead, baseURL+"/files/docs/copy2.txt", nil, nil)
	if resp.Header.Get("x-amz-meta-owner") != "alice" || resp.Header.Get("Content-Type") != "text/markdown" {
		t.Fatalf("replaced metadata mismatch: %v", resp.Header)
	}

	// Virtual-hosted-style request via ServeHTTP
	vhReq := httptest.NewRequest(http.MethodGet, "http://files.localhost:9000/docs/hello.txt", nil)
	vhRec := httptest.NewRecorder()
	svc.ServeHTTP(vhRec, vhReq)
	if vhRec.Code != http.StatusOK || vhRec.Body.String() != payload {
		t.Fatalf("virtual-hosted GET failed: code=%d body=%q", vhRec.Code, vhRec.Body.String())
	}
}

func TestListObjectsV1V2AndBatchDelete(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/logs", nil, nil)
	keys := []string{
		"2026/01/a.log",
		"2026/01/b.log",
		"2026/02/c.log",
		"2026/index.json",
		"readme.md",
	}
	for _, k := range keys {
		resp, _ := doReq(t, client, http.MethodPut, baseURL+"/logs/"+k, strings.NewReader("data-"+k), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("put %s: %d", k, resp.StatusCode)
		}
	}

	// ListObjectsV2 with prefix & delimiter
	resp, data := doReq(t, client, http.MethodGet, baseURL+"/logs?list-type=2&prefix=2026/&delimiter=/", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list v2: %d", resp.StatusCode)
	}
	var v2 xmlListBucketResultV2
	if err := xml.Unmarshal(data, &v2); err != nil {
		t.Fatalf("unmarshal v2: %v", err)
	}
	if len(v2.CommonPrefixes) != 2 || v2.CommonPrefixes[0].Prefix != "2026/01/" || v2.CommonPrefixes[1].Prefix != "2026/02/" {
		t.Fatalf("unexpected common prefixes: %+v", v2.CommonPrefixes)
	}
	if len(v2.Contents) != 1 || v2.Contents[0].Key != "2026/index.json" {
		t.Fatalf("unexpected contents: %+v", v2.Contents)
	}

	// ListObjectsV2 pagination with max-keys=2
	var collected []string
	token := ""
	for {
		u := baseURL + "/logs?list-type=2&max-keys=2"
		if token != "" {
			u += "&continuation-token=" + token
		}
		resp, data := doReq(t, client, http.MethodGet, u, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("paginated list v2: %d", resp.StatusCode)
		}
		var page xmlListBucketResultV2
		if err := xml.Unmarshal(data, &page); err != nil {
			t.Fatalf("unmarshal page: %v", err)
		}
		for _, c := range page.Contents {
			collected = append(collected, c.Key)
		}
		if !page.IsTruncated {
			break
		}
		token = page.NextContinuationToken
		if token == "" {
			t.Fatal("truncated without NextContinuationToken")
		}
	}
	if len(collected) != len(keys) {
		t.Fatalf("paginated collected %d keys, want %d: %v", len(collected), len(keys), collected)
	}

	// ListObjectsV1 with marker
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/logs?marker=2026/01/b.log&max-keys=2", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list v1: %d", resp.StatusCode)
	}
	var v1 xmlListBucketResultV1
	if err := xml.Unmarshal(data, &v1); err != nil {
		t.Fatalf("unmarshal v1: %v", err)
	}
	if len(v1.Contents) != 2 || v1.Contents[0].Key != "2026/02/c.log" || !v1.IsTruncated {
		t.Fatalf("unexpected v1 page: %+v", v1)
	}

	// Batch DeleteObjects
	delBody := `<Delete><Object><Key>2026/01/a.log</Key></Object><Object><Key>2026/01/b.log</Key></Object></Delete>`
	resp, data = doReq(t, client, http.MethodPost, baseURL+"/logs?delete", strings.NewReader(delBody), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("batch delete: %d %s", resp.StatusCode, data)
	}
	var delRes xmlDeleteResult
	if err := xml.Unmarshal(data, &delRes); err != nil {
		t.Fatalf("unmarshal DeleteResult: %v", err)
	}
	if len(delRes.Deleted) != 2 {
		t.Fatalf("expected 2 deleted, got %+v", delRes.Deleted)
	}

	// Verify remaining count is 3
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/logs?list-type=2", nil, nil)
	var after xmlListBucketResultV2
	_ = xml.Unmarshal(data, &after)
	if len(after.Contents) != 3 {
		t.Fatalf("expected 3 remaining objects, got %d", len(after.Contents))
	}
}

func TestMultipartUploadEndToEndAndAbort(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}

	doReq(t, client, http.MethodPut, baseURL+"/uploads", nil, nil)

	// 1. Initiate multipart upload
	resp, data := doReq(t, client, http.MethodPost, baseURL+"/uploads/big/video.bin?uploads", nil, map[string]string{
		"Content-Type":     "application/octet-stream",
		"x-amz-meta-codec": "h264",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initiate multipart: %d %s", resp.StatusCode, data)
	}
	var initRes xmlInitiateMultipartUploadResult
	if err := xml.Unmarshal(data, &initRes); err != nil || initRes.UploadID == "" {
		t.Fatalf("unmarshal initiate: err=%v res=%+v", err, initRes)
	}
	uploadID := initRes.UploadID

	// 2. Upload 3 parts
	partPayloads := [][]byte{
		bytes.Repeat([]byte("A"), 128*1024),
		bytes.Repeat([]byte("B"), 128*1024),
		bytes.Repeat([]byte("C"), 64*1024),
	}
	var partETags []string
	compositeHash := md5.New()
	for i, p := range partPayloads {
		u := fmt.Sprintf("%s/uploads/big/video.bin?partNumber=%d&uploadId=%s", baseURL, i+1, uploadID)
		resp, _ := doReq(t, client, http.MethodPut, u, bytes.NewReader(p), nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("upload part %d: %d", i+1, resp.StatusCode)
		}
		etag := resp.Header.Get("ETag")
		partETags = append(partETags, etag)
		rawSum := md5.Sum(p)
		_, _ = compositeHash.Write(rawSum[:])
	}
	expectedCompositeETag := fmt.Sprintf(`"%s-3"`, hex.EncodeToString(compositeHash.Sum(nil)))

	// 3. ListMultipartUploads
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/uploads?uploads", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list multipart uploads: %d", resp.StatusCode)
	}
	var listUploads xmlListMultipartUploadsResult
	_ = xml.Unmarshal(data, &listUploads)
	if len(listUploads.Uploads) != 1 || listUploads.Uploads[0].UploadID != uploadID {
		t.Fatalf("unexpected uploads list: %+v", listUploads.Uploads)
	}

	// 4. ListParts
	resp, data = doReq(t, client, http.MethodGet, fmt.Sprintf("%s/uploads/big/video.bin?uploadId=%s", baseURL, uploadID), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list parts: %d", resp.StatusCode)
	}
	var listParts xmlListPartsResult
	_ = xml.Unmarshal(data, &listParts)
	if len(listParts.Parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(listParts.Parts))
	}

	// 5. CompleteMultipartUpload
	completeXML := fmt.Sprintf(`<CompleteMultipartUpload>
		<Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part>
		<Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part>
		<Part><PartNumber>3</PartNumber><ETag>%s</ETag></Part>
	</CompleteMultipartUpload>`, partETags[0], partETags[1], partETags[2])
	resp, data = doReq(t, client, http.MethodPost, fmt.Sprintf("%s/uploads/big/video.bin?uploadId=%s", baseURL, uploadID), strings.NewReader(completeXML), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("complete multipart: %d %s", resp.StatusCode, data)
	}
	var compRes xmlCompleteMultipartUploadResult
	if err := xml.Unmarshal(data, &compRes); err != nil {
		t.Fatalf("unmarshal complete: %v", err)
	}
	if compRes.ETag != expectedCompositeETag {
		t.Fatalf("composite ETag mismatch: got %s want %s", compRes.ETag, expectedCompositeETag)
	}

	// Verify assembled object content & metadata
	resp, data = doReq(t, client, http.MethodGet, baseURL+"/uploads/big/video.bin", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get completed object: %d", resp.StatusCode)
	}
	var expectedAll []byte
	for _, p := range partPayloads {
		expectedAll = append(expectedAll, p...)
	}
	if !bytes.Equal(data, expectedAll) {
		t.Fatalf("assembled payload mismatch: got %d bytes want %d bytes", len(data), len(expectedAll))
	}
	if resp.Header.Get("x-amz-meta-codec") != "h264" {
		t.Fatalf("multipart metadata missing: %v", resp.Header)
	}

	// 6. AbortMultipartUpload
	resp, data = doReq(t, client, http.MethodPost, baseURL+"/uploads/aborted.bin?uploads", nil, nil)
	var abortInit xmlInitiateMultipartUploadResult
	_ = xml.Unmarshal(data, &abortInit)
	resp, _ = doReq(t, client, http.MethodDelete, fmt.Sprintf("%s/uploads/aborted.bin?uploadId=%s", baseURL, abortInit.UploadID), nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("abort multipart: %d", resp.StatusCode)
	}
	resp, _ = doReq(t, client, http.MethodGet, fmt.Sprintf("%s/uploads/aborted.bin?uploadId=%s", baseURL, abortInit.UploadID), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 after abort, got %d", resp.StatusCode)
	}
}

func TestSigV4HeaderPresignedAndAWSChunked(t *testing.T) {
	svc, baseURL := startTestService(t, "", map[string]any{
		"access_key":   "ak_test",
		"secret_key":   "sk_test_secret",
		"region":       "us-west-2",
		"require_auth": true,
	})
	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Unsigned request rejected with 403
	resp, _ := doReq(t, client, http.MethodGet, baseURL+"/", nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for unsigned request, got %d", resp.StatusCode)
	}

	// 2. Signed CreateBucket succeeds
	req, _ := http.NewRequest(http.MethodPut, baseURL+"/secure", nil)
	SignRequestHeader(req, "ak_test", "sk_test_secret", "us-west-2", emptySHA256, time.Now())
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("signed create bucket: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("signed create bucket status: %d", resp.StatusCode)
	}

	// 3. Wrong secret rejected with 403 SignatureDoesNotMatch
	badReq, _ := http.NewRequest(http.MethodGet, baseURL+"/", nil)
	SignRequestHeader(badReq, "ak_test", "wrong_secret", "us-west-2", emptySHA256, time.Now())
	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("bad sig request: %v", err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden || !strings.Contains(string(badBody), "SignatureDoesNotMatch") {
		t.Fatalf("expected 403 SignatureDoesNotMatch, got %d: %s", badResp.StatusCode, badBody)
	}

	// 4. Signed PutObject with explicit payload SHA256
	content := []byte(`{"secure":true}`)
	sum := sha256.Sum256(content)
	putReq, _ := http.NewRequest(http.MethodPut, baseURL+"/secure/hello%20world.json", bytes.NewReader(content))
	putReq.Header.Set("Content-Type", "application/json")
	SignRequestHeader(putReq, "ak_test", "sk_test_secret", "us-west-2", hex.EncodeToString(sum[:]), time.Now())
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("signed put: %v", err)
	}
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("signed put status: %d", putResp.StatusCode)
	}

	// 5. Presigned GET URL works (even with space in key)
	presignedGet := GeneratePresignedURL("http", svc.endpointHost(), http.MethodGet, "secure", "hello world.json", "ak_test", "sk_test_secret", "us-west-2", 5*time.Minute, time.Now())
	resp, data := doReq(t, client, http.MethodGet, presignedGet, nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != string(content) {
		t.Fatalf("presigned GET failed: status=%d body=%q", resp.StatusCode, data)
	}

	// 6. Presigned PUT URL works
	presignedPut := GeneratePresignedURL("http", svc.endpointHost(), http.MethodPut, "secure", "uploaded-via-presign.txt", "ak_test", "sk_test_secret", "us-west-2", 5*time.Minute, time.Now())
	resp, _ = doReq(t, client, http.MethodPut, presignedPut, strings.NewReader("presigned-body"), map[string]string{
		"Content-Type": "text/plain",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("presigned PUT failed: %d", resp.StatusCode)
	}

	// 7. Expired presigned URL rejected with 403
	expiredURL := GeneratePresignedURL("http", svc.endpointHost(), http.MethodGet, "secure", "hello world.json", "ak_test", "sk_test_secret", "us-west-2", 10*time.Second, time.Now().Add(-2*time.Minute))
	resp, _ = doReq(t, client, http.MethodGet, expiredURL, nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for expired presigned URL, got %d", resp.StatusCode)
	}

	// 8. aws-chunked streaming payload decoding (STREAMING-AWS4-HMAC-SHA256-PAYLOAD + trailer)
	chunkedStream := "5;chunk-signature=deadbeef\r\nhello\r\n7;chunk-signature=cafebabe\r\n midbox\r\n0;chunk-signature=0000\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"
	chunkReq, _ := http.NewRequest(http.MethodPut, baseURL+"/secure/chunked.txt", strings.NewReader(chunkedStream))
	chunkReq.Header.Set("Content-Type", "text/plain")
	chunkReq.Header.Set("Content-Encoding", "aws-chunked")
	SignRequestHeader(chunkReq, "ak_test", "sk_test_secret", "us-west-2", streamingPayloadTrail, time.Now())
	chunkResp, err := client.Do(chunkReq)
	if err != nil {
		t.Fatalf("chunked put: %v", err)
	}
	chunkResp.Body.Close()
	if chunkResp.StatusCode != http.StatusOK {
		t.Fatalf("chunked put status: %d", chunkResp.StatusCode)
	}

	getChunkURL := GeneratePresignedURL("http", svc.endpointHost(), http.MethodGet, "secure", "chunked.txt", "ak_test", "sk_test_secret", "us-west-2", 5*time.Minute, time.Now())
	resp, data = doReq(t, client, http.MethodGet, getChunkURL, nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != "hello midbox" {
		t.Fatalf("aws-chunked decoded mismatch: status=%d body=%q", resp.StatusCode, data)
	}
}

func TestRestartPersistence(t *testing.T) {
	dir := t.TempDir()
	client := &http.Client{Timeout: 5 * time.Second}

	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), core.StartOptions{Project: "p", Host: "127.0.0.1", Port: 0, DataDir: dir}); err != nil {
		t.Fatalf("start 1: %v", err)
	}
	base1 := "http://" + svc1.endpointHost()

	doReq(t, client, http.MethodPut, base1+"/persist", nil, nil)
	doReq(t, client, http.MethodPut, base1+"/persist/nested/state.json", strings.NewReader(`{"ok":1}`), map[string]string{
		"Content-Type":       "application/json",
		"x-amz-meta-version": "v2",
	})
	doReq(t, client, http.MethodPut, base1+"/persist/to-delete.txt", strings.NewReader("bye"), nil)
	doReq(t, client, http.MethodDelete, base1+"/persist/to-delete.txt", nil, nil)
	corsXML := `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`
	doReq(t, client, http.MethodPut, base1+"/persist?cors", strings.NewReader(corsXML), nil)

	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatalf("stop 1: %v", err)
	}

	// Restart fresh Service instance on the same DataDir
	svc2, base2 := startTestService(t, dir, nil)
	_ = svc2

	resp, data := doReq(t, client, http.MethodGet, base2+"/persist/nested/state.json", nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != `{"ok":1}` {
		t.Fatalf("persisted object mismatch: status=%d body=%q", resp.StatusCode, data)
	}
	if resp.Header.Get("x-amz-meta-version") != "v2" {
		t.Fatalf("persisted user metadata lost: %v", resp.Header)
	}
	resp, _ = doReq(t, client, http.MethodGet, base2+"/persist/to-delete.txt", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("deleted object resurrected: %d", resp.StatusCode)
	}
	resp, data = doReq(t, client, http.MethodGet, base2+"/persist?cors", nil, nil)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(data), "AllowedOrigin") {
		t.Fatalf("persisted CORS lost: %d %s", resp.StatusCode, data)
	}
}

func TestInspectorActions(t *testing.T) {
	svc, _ := startTestService(t, "", nil)
	ctx := context.Background()

	// seed_demo
	if _, err := svc.Inspect(ctx, "seed_demo", nil); err != nil {
		t.Fatalf("seed_demo: %v", err)
	}

	// overview & buckets
	ovRaw, err := svc.Inspect(ctx, "overview", nil)
	if err != nil {
		t.Fatalf("overview: %v", err)
	}
	ov := ovRaw.(map[string]any)
	if ov["bucket_count"].(int) < 2 {
		t.Fatalf("expected >= 2 buckets, got %v", ov["bucket_count"])
	}

	// create_bucket
	if _, err := svc.Inspect(ctx, "create_bucket", map[string]any{"bucket": "workbench-test"}); err != nil {
		t.Fatalf("create_bucket: %v", err)
	}

	// put_object UTF-8 & base64
	if _, err := svc.Inspect(ctx, "put_object", map[string]any{
		"bucket":       "workbench-test",
		"key":          "folder/hello.json",
		"content_type": "application/json",
		"body":         `{"msg":"hi"}`,
		"metadata":     map[string]any{"source": "ui"},
	}); err != nil {
		t.Fatalf("put_object text: %v", err)
	}
	binPayload := []byte{0x00, 0x01, 0x02, 0xff, 0xfe}
	if _, err := svc.Inspect(ctx, "put_object", map[string]any{
		"bucket":      "workbench-test",
		"key":         "bin/raw.dat",
		"body_base64": base64.StdEncoding.EncodeToString(binPayload),
	}); err != nil {
		t.Fatalf("put_object base64: %v", err)
	}

	// list_objects with folder grouping
	listRaw, err := svc.Inspect(ctx, "list_objects", map[string]any{
		"bucket":    "workbench-test",
		"prefix":    "",
		"delimiter": "/",
	})
	if err != nil {
		t.Fatalf("list_objects: %v", err)
	}
	lr := listRaw.(map[string]any)
	if lr["total_folders"].(int) != 2 {
		t.Fatalf("expected 2 folders, got %v", lr["total_folders"])
	}

	// get_object JSON preview
	objRaw, err := svc.Inspect(ctx, "get_object", map[string]any{
		"bucket": "workbench-test",
		"key":    "folder/hello.json",
	})
	if err != nil {
		t.Fatalf("get_object: %v", err)
	}
	obj := objRaw.(map[string]any)
	if obj["preview_mode"] != "json" {
		t.Fatalf("expected json preview mode, got %v", obj["preview_mode"])
	}

	// presign and actually fetch it
	presignRaw, err := svc.Inspect(ctx, "presign", map[string]any{
		"bucket": "workbench-test",
		"key":    "folder/hello.json",
		"method": "GET",
	})
	if err != nil {
		t.Fatalf("presign: %v", err)
	}
	presignURL := presignRaw.(map[string]any)["url"].(string)
	resp, data := doReq(t, &http.Client{Timeout: 5 * time.Second}, http.MethodGet, presignURL, nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != `{"msg":"hi"}` {
		t.Fatalf("presign fetch failed: %d %q", resp.StatusCode, data)
	}

	// delete_object & delete_bucket(force: true)
	if _, err := svc.Inspect(ctx, "delete_object", map[string]any{
		"bucket": "workbench-test",
		"key":    "folder/hello.json",
	}); err != nil {
		t.Fatalf("delete_object: %v", err)
	}
	if _, err := svc.Inspect(ctx, "delete_bucket", map[string]any{
		"bucket": "workbench-test",
		"force":  true,
	}); err != nil {
		t.Fatalf("delete_bucket force: %v", err)
	}
}

func TestServiceLifecycleRace(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	ctx := context.Background()

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					_ = svc.Metrics()
					_, _ = svc.Inspect(ctx, "overview", nil)
					req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9000/", nil)
					rec := httptest.NewRecorder()
					svc.ServeHTTP(rec, req)
				}
			}
		}()
	}

	for cycle := 0; cycle < 4; cycle++ {
		if err := svc.Start(ctx, core.StartOptions{
			Project: "race",
			Host:    "127.0.0.1",
			Port:    0,
			DataDir: dir,
		}); err != nil {
			t.Fatalf("cycle %d start: %v", cycle, err)
		}
		_, _ = svc.Inspect(ctx, "create_bucket", map[string]any{"bucket": "race-bkt"})
		time.Sleep(10 * time.Millisecond)
		if err := svc.Stop(ctx); err != nil {
			t.Fatalf("cycle %d stop: %v", cycle, err)
		}
	}

	close(stopReaders)
	wg.Wait()
}

func TestDockerAndLANHostRouting(t *testing.T) {
	svc, _ := startTestService(t, "", nil)
	ctx := context.Background()
	if _, err := svc.Inspect(ctx, "create_bucket", map[string]any{"bucket": "mybucket"}); err != nil {
		t.Fatalf("create_bucket: %v", err)
	}
	if _, err := svc.Inspect(ctx, "put_object", map[string]any{
		"bucket": "mybucket",
		"key":    "a/b.txt",
		"body":   "docker-ok",
	}); err != nil {
		t.Fatalf("put_object: %v", err)
	}

	// host.docker.internal must NOT be hijacked as virtual-hosted bucket="host"
	dockerReq := httptest.NewRequest(http.MethodGet, "http://host.docker.internal:9000/mybucket/a/b.txt", nil)
	dockerRec := httptest.NewRecorder()
	svc.ServeHTTP(dockerRec, dockerReq)
	if dockerRec.Code != http.StatusOK || dockerRec.Body.String() != "docker-ok" {
		t.Fatalf("host.docker.internal path-style failed: code=%d body=%q", dockerRec.Code, dockerRec.Body.String())
	}

	// mac.local root must list buckets, not look up bucket="mac"
	lanReq := httptest.NewRequest(http.MethodGet, "http://mac.local:9000/", nil)
	lanRec := httptest.NewRecorder()
	svc.ServeHTTP(lanRec, lanReq)
	if lanRec.Code != http.StatusOK || !strings.Contains(lanRec.Body.String(), "<Name>mybucket</Name>") {
		t.Fatalf("mac.local list buckets failed: code=%d body=%q", lanRec.Code, lanRec.Body.String())
	}

	// Virtual-hosted .localhost continues to work
	vhReq := httptest.NewRequest(http.MethodGet, "http://mybucket.localhost:9000/a/b.txt", nil)
	vhRec := httptest.NewRecorder()
	svc.ServeHTTP(vhRec, vhReq)
	if vhRec.Code != http.StatusOK || vhRec.Body.String() != "docker-ok" {
		t.Fatalf("virtual-hosted .localhost failed: code=%d body=%q", vhRec.Code, vhRec.Body.String())
	}
}

func TestAWSChunkedPrematureEOFRejected(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}
	doReq(t, client, http.MethodPut, baseURL+"/chunktest", nil, nil)

	cases := []struct {
		name string
		body string
	}{
		{"missing_terminator", "5;chunk-signature=abc\r\nhello\r\n"},
		{"truncated_chunk_data", "10;chunk-signature=abc\r\nhello"},
		{"truncated_header", "5;chunk-sig"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPut, baseURL+"/chunktest/"+tc.name+".txt", strings.NewReader(tc.body))
			req.Header.Set("X-Amz-Content-Sha256", streamingPayload)
			req.Header.Set("Content-Encoding", "aws-chunked")
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "IncompleteBody") {
				t.Fatalf("expected 400 IncompleteBody for %s, got %d: %s", tc.name, resp.StatusCode, body)
			}
			// Ensure truncated object was NOT committed
			getResp, _ := doReq(t, client, http.MethodGet, baseURL+"/chunktest/"+tc.name+".txt", nil, nil)
			if getResp.StatusCode != http.StatusNotFound {
				t.Fatalf("corrupted blob was committed for %s: status %d", tc.name, getResp.StatusCode)
			}
		})
	}
}

func TestListObjectsMaxKeysZero(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}
	doReq(t, client, http.MethodPut, baseURL+"/zero", nil, nil)
	doReq(t, client, http.MethodPut, baseURL+"/zero/a.txt", strings.NewReader("a"), nil)
	doReq(t, client, http.MethodPut, baseURL+"/zero/b.txt", strings.NewReader("b"), nil)

	resp, data := doReq(t, client, http.MethodGet, baseURL+"/zero?list-type=2&max-keys=0", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list v2 max-keys=0: %d", resp.StatusCode)
	}
	var v2 xmlListBucketResultV2
	if err := xml.Unmarshal(data, &v2); err != nil {
		t.Fatalf("unmarshal v2: %v", err)
	}
	if len(v2.Contents) != 0 || v2.KeyCount != 0 || v2.MaxKeys != 0 || v2.IsTruncated {
		t.Fatalf("expected 0 keys and IsTruncated=false, got %+v", v2)
	}
}

func TestMultipartConcurrencyAndUploadPartCopy(t *testing.T) {
	_, baseURL := startTestService(t, "", nil)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, _ := doReq(t, client, http.MethodPut, baseURL+"/mpbkt", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create bucket mpbkt: %d", resp.StatusCode)
	}
	doReq(t, client, http.MethodPut, baseURL+"/mpbkt/src.txt", strings.NewReader("0123456789ABCDEF"), nil)

	// 1. UploadPartCopy with X-Amz-Copy-Source-Range
	resp, data := doReq(t, client, http.MethodPost, baseURL+"/mpbkt/copied.txt?uploads", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initiate multipart: %d %s", resp.StatusCode, data)
	}
	var initCopy xmlInitiateMultipartUploadResult
	_ = xml.Unmarshal(data, &initCopy)

	resp1, data1 := doReq(t, client, http.MethodPut,
		fmt.Sprintf("%s/mpbkt/copied.txt?partNumber=1&uploadId=%s", baseURL, initCopy.UploadID),
		nil,
		map[string]string{
			"X-Amz-Copy-Source":       "/mpbkt/src.txt",
			"X-Amz-Copy-Source-Range": "bytes=0-9",
		},
	)
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("UploadPartCopy part 1: %d %s", resp1.StatusCode, data1)
	}
	var cp1 xmlCopyPartResult
	_ = xml.Unmarshal(data1, &cp1)

	resp2, data2 := doReq(t, client, http.MethodPut,
		fmt.Sprintf("%s/mpbkt/copied.txt?partNumber=2&uploadId=%s", baseURL, initCopy.UploadID),
		nil,
		map[string]string{
			"X-Amz-Copy-Source":       "/mpbkt/src.txt",
			"X-Amz-Copy-Source-Range": "bytes=10-15",
		},
	)
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("UploadPartCopy part 2: %d %s", resp2.StatusCode, data2)
	}
	var cp2 xmlCopyPartResult
	_ = xml.Unmarshal(data2, &cp2)

	// 2. Concurrent CompleteMultipartUpload: exactly 1 succeeds, 1 gets 404 NoSuchUpload
	compBody := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, cp1.ETag, cp2.ETag)
	compURL := fmt.Sprintf("%s/mpbkt/copied.txt?uploadId=%s", baseURL, initCopy.UploadID)

	statuses := make([]int, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r, _ := doReq(t, client, http.MethodPost, compURL, strings.NewReader(compBody), nil)
			statuses[idx] = r.StatusCode
		}(i)
	}
	wg.Wait()
	okCount, notFoundCount := 0, 0
	for _, code := range statuses {
		switch code {
		case http.StatusOK:
			okCount++
		case http.StatusNotFound:
			notFoundCount++
		}
	}
	if okCount != 1 || notFoundCount != 1 {
		t.Fatalf("expected exactly one 200 and one 404 on concurrent complete, got %v", statuses)
	}

	resp, data = doReq(t, client, http.MethodGet, baseURL+"/mpbkt/copied.txt", nil, nil)
	if resp.StatusCode != http.StatusOK || string(data) != "0123456789ABCDEF" {
		t.Fatalf("UploadPartCopy result mismatch: status=%d body=%q", resp.StatusCode, data)
	}

	// 3. UploadPart after AbortMultipartUpload returns 404 NoSuchUpload
	resp, data = doReq(t, client, http.MethodPost, baseURL+"/mpbkt/aborted.txt?uploads", nil, nil)
	var initAbort xmlInitiateMultipartUploadResult
	_ = xml.Unmarshal(data, &initAbort)
	doReq(t, client, http.MethodDelete, fmt.Sprintf("%s/mpbkt/aborted.txt?uploadId=%s", baseURL, initAbort.UploadID), nil, nil)
	resp, _ = doReq(t, client, http.MethodPut, fmt.Sprintf("%s/mpbkt/aborted.txt?partNumber=1&uploadId=%s", baseURL, initAbort.UploadID), strings.NewReader("late-part"), nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for UploadPart after abort, got %d", resp.StatusCode)
	}
}

func TestSigV4RawPathAndContentLength(t *testing.T) {
	now := time.Now().UTC()
	amzDate := now.Format(sigV4TimeFormat)
	dateStamp := now.Format(sigV4DateFormat)
	body := []byte("encoded-slash-body")
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])

	// Simulate request with %2F in RawPath and content-length signed (Go http.Server populates ContentLength without header entry).
	req := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:9000/bkt/dir%2Ffile.txt", bytes.NewReader(body))
	req.URL.RawPath = "/bkt/dir%2Ffile.txt"
	req.ContentLength = int64(len(body))
	req.Header.Del("Content-Length")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	signedHeaders := []string{"content-length", "host", "x-amz-content-sha256", "x-amz-date"}
	canonicalReq := strings.Join([]string{
		http.MethodPut,
		"/bkt/dir%2Ffile.txt",
		"",
		fmt.Sprintf("content-length:%d\nhost:127.0.0.1:9000\nx-amz-content-sha256:%s\nx-amz-date:%s\n", len(body), payloadHash, amzDate),
		strings.Join(signedHeaders, ";"),
		payloadHash,
	}, "\n")
	scope := fmt.Sprintf("%s/us-east-1/s3/aws4_request", dateStamp)
	sig := computeSigV4Signature("sk", dateStamp, "us-east-1", "s3", buildStringToSign(amzDate, scope, canonicalReq))
	req.Header.Set("Authorization", fmt.Sprintf("%s Credential=ak/%s, SignedHeaders=%s, Signature=%s", sigV4Algorithm, scope, strings.Join(signedHeaders, ";"), sig))

	gotSHA, err := verifySigV4(req, "ak", "sk", "us-east-1", now)
	if err != nil {
		t.Fatalf("verifySigV4 with RawPath %%2F and content-length failed: %v", err)
	}
	if gotSHA != payloadHash {
		t.Fatalf("expected payload SHA %s, got %s", payloadHash, gotSHA)
	}
}

func BenchmarkPutObject1KB(b *testing.B) {
	benchmarkStorePut(b, 1024)
}

func BenchmarkPutObject1MB(b *testing.B) {
	benchmarkStorePut(b, 1024*1024)
}

func benchmarkStorePut(b *testing.B, size int) {
	st, err := openStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	if err := st.CreateBucket("bench"); err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), size)
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := st.PutObject("bench", "obj.bin", "application/octet-stream", nil, bytes.NewReader(payload), ""); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetObject1KB(b *testing.B) {
	benchmarkStoreGet(b, 1024)
}

func BenchmarkGetObject1MB(b *testing.B) {
	benchmarkStoreGet(b, 1024*1024)
}

func benchmarkStoreGet(b *testing.B, size int) {
	st, err := openStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	if err := st.CreateBucket("bench"); err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("y"), size)
	if _, err := st.PutObject("bench", "obj.bin", "application/octet-stream", nil, bytes.NewReader(payload), ""); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, f, err := st.OpenObject("bench", "obj.bin")
		if err != nil {
			b.Fatal(err)
		}
		_, err = io.Copy(io.Discard, f)
		_ = f.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHTTPPutGet64KB(b *testing.B) {
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "bench",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: b.TempDir(),
	}); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = svc.Stop(context.Background()) }()

	baseURL := "http://" + svc.endpointHost()
	client := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequest(http.MethodPut, baseURL+"/bench", nil)
	resp, err := client.Do(req)
	if err != nil {
		b.Fatal(err)
	}
	resp.Body.Close()

	payload := bytes.Repeat([]byte("z"), 64*1024)
	b.SetBytes(int64(len(payload) * 2))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		putReq, _ := http.NewRequest(http.MethodPut, baseURL+"/bench/item.bin", bytes.NewReader(payload))
		putResp, err := client.Do(putReq)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, putResp.Body)
		putResp.Body.Close()

		getResp, err := client.Get(baseURL + "/bench/item.bin")
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, getResp.Body)
		getResp.Body.Close()
	}
}
