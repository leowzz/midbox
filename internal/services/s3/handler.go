package s3

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reqID := s.nextRequestID()
	w.Header().Set("x-amz-request-id", reqID)
	w.Header().Set("Server", "MidBox-S3")

	s.runMu.RLock()
	defer s.runMu.RUnlock()

	rt := s.rt
	if rt == nil || rt.store == nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusServiceUnavailable, "ServiceUnavailable", "S3 service is not running.", r.URL.Path, reqID)
		return
	}

	bucket, key := extractBucketAndKey(rt, r)

	// Handle CORS headers & preflight before auth so browsers can access presigned URLs cleanly.
	if origin := r.Header.Get("Origin"); origin != "" {
		applyCORSHeaders(rt, w, r, bucket, origin)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	s.totalOps.Add(1)

	var expectedSHA256 string
	if rt.requireAuth {
		var err error
		expectedSHA256, err = verifySigV4(r, rt.accessKey, rt.secretKey, rt.region, time.Now())
		if err != nil {
			s.errorCount.Add(1)
			switch {
			case errors.Is(err, errSignatureMismatch):
				writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", r.URL.Path, reqID)
			case errors.Is(err, errPresignedExpired):
				writeS3Error(w, http.StatusForbidden, "AccessDenied", "Request has expired.", r.URL.Path, reqID)
			default:
				writeS3Error(w, http.StatusForbidden, "AccessDenied", "Access Denied.", r.URL.Path, reqID)
			}
			return
		}
	}

	// Service-level request: GET /
	if bucket == "" {
		if r.Method == http.MethodGet {
			s.handleListBuckets(rt, w, reqID)
			return
		}
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", r.URL.Path, reqID)
		return
	}

	q := r.URL.Query()

	// Bucket-level requests
	if key == "" {
		switch r.Method {
		case http.MethodPut:
			if q.Has("cors") {
				s.handlePutBucketCORS(rt, w, r, bucket, reqID)
			} else {
				s.handleCreateBucket(rt, w, bucket, reqID)
			}
		case http.MethodDelete:
			if q.Has("cors") {
				s.handleDeleteBucketCORS(rt, w, bucket, reqID)
			} else {
				s.handleDeleteBucket(rt, w, bucket, reqID)
			}
		case http.MethodHead:
			s.handleHeadBucket(rt, w, bucket, reqID)
		case http.MethodPost:
			if q.Has("delete") {
				s.handleDeleteObjects(rt, w, r, bucket, reqID)
			} else {
				s.errorCount.Add(1)
				writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported POST bucket operation.", r.URL.Path, reqID)
			}
		case http.MethodGet:
			switch {
			case q.Has("location"):
				s.handleGetBucketLocation(rt, w, bucket, reqID)
			case q.Has("cors"):
				s.handleGetBucketCORS(rt, w, bucket, reqID)
			case q.Has("uploads"):
				s.handleListMultipartUploads(rt, w, r, bucket, reqID)
			default:
				s.handleListObjects(rt, w, r, bucket, reqID)
			}
		default:
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported bucket HTTP method.", r.URL.Path, reqID)
		}
		return
	}

	// Object-level requests (including multipart sub-resources)
	switch r.Method {
	case http.MethodPost:
		if q.Has("uploads") {
			s.handleCreateMultipartUpload(rt, w, r, bucket, key, reqID)
		} else if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleCompleteMultipartUpload(rt, w, r, bucket, key, uploadID, reqID)
		} else {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported POST object operation.", r.URL.Path, reqID)
		}
	case http.MethodPut:
		if uploadID := q.Get("uploadId"); uploadID != "" && q.Has("partNumber") {
			if copySource := r.Header.Get("X-Amz-Copy-Source"); copySource != "" {
				s.handleUploadPartCopy(rt, w, r, bucket, key, uploadID, q.Get("partNumber"), copySource, reqID)
			} else {
				s.handleUploadPart(rt, w, r, bucket, key, uploadID, q.Get("partNumber"), expectedSHA256, reqID)
			}
		} else if copySource := r.Header.Get("X-Amz-Copy-Source"); copySource != "" {
			s.handleCopyObject(rt, w, r, bucket, key, copySource, reqID)
		} else {
			s.handlePutObject(rt, w, r, bucket, key, expectedSHA256, reqID)
		}
	case http.MethodGet:
		if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleListParts(rt, w, r, bucket, key, uploadID, reqID)
		} else {
			s.handleGetOrHeadObject(rt, w, r, bucket, key, false, reqID)
		}
	case http.MethodHead:
		s.handleGetOrHeadObject(rt, w, r, bucket, key, true, reqID)
	case http.MethodDelete:
		if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleAbortMultipartUpload(rt, w, bucket, key, uploadID, reqID)
		} else {
			s.handleDeleteObject(rt, w, bucket, key, reqID)
		}
	default:
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported object HTTP method.", r.URL.Path, reqID)
	}
}

// extractBucketAndKey resolves BOTH path-style (http://127.0.0.1:9000/bucket/key)
// and virtual-hosted-style (http://bucket.localhost:9000/key) S3 URLs without hijacking
// Docker/LAN hostnames like host.docker.internal or mac.local.
func extractBucketAndKey(rt *runtimeState, r *http.Request) (bucket, key string) {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSpace(host))

	trimmedPath := strings.TrimPrefix(r.URL.Path, "/")
	configuredHost := strings.ToLower(rt.opts.Host)

	if host != "" && host != "localhost" && host != configuredHost && net.ParseIP(host) == nil {
		var vhBucket string
		switch {
		case strings.HasSuffix(host, ".localhost"):
			vhBucket = strings.TrimSuffix(host, ".localhost")
		case strings.Contains(host, ".s3."):
			idx := strings.Index(host, ".s3.")
			vhBucket = host[:idx]
		case configuredHost != "" && strings.HasSuffix(host, "."+configuredHost):
			vhBucket = strings.TrimSuffix(host, "."+configuredHost)
		default:
			// Only treat arbitrary <label>.<domain> as virtual-hosted if <label> is an existing bucket.
			if dot := strings.IndexByte(host, '.'); dot > 0 {
				candidate := host[:dot]
				if rt.store.BucketExists(candidate) {
					vhBucket = candidate
				}
			}
		}
		if vhBucket != "" {
			return vhBucket, trimmedPath
		}
	}

	// Path-style: /<bucket> or /<bucket>/<key>
	if trimmedPath == "" {
		return "", ""
	}
	if slash := strings.IndexByte(trimmedPath, '/'); slash >= 0 {
		return trimmedPath[:slash], trimmedPath[slash+1:]
	}
	return trimmedPath, ""
}

func applyCORSHeaders(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, origin string) {
	if bucket != "" {
		if corsXML, err := rt.store.GetBucketCORS(bucket); err == nil {
			var cfg xmlCORSConfiguration
			if err := xml.Unmarshal([]byte(corsXML), &cfg); err == nil {
				reqMethod := r.Header.Get("Access-Control-Request-Method")
				if reqMethod == "" {
					reqMethod = r.Method
				}
				for _, rule := range cfg.Rules {
					if matchesOrigin(rule.AllowedOrigins, origin) && matchesMethod(rule.AllowedMethods, reqMethod) {
						w.Header().Set("Access-Control-Allow-Origin", origin)
						w.Header().Set("Access-Control-Allow-Methods", strings.Join(rule.AllowedMethods, ", "))
						if len(rule.AllowedHeaders) > 0 {
							w.Header().Set("Access-Control-Allow-Headers", strings.Join(rule.AllowedHeaders, ", "))
						} else {
							w.Header().Set("Access-Control-Allow-Headers", "*")
						}
						if len(rule.ExposeHeaders) > 0 {
							w.Header().Set("Access-Control-Expose-Headers", strings.Join(rule.ExposeHeaders, ", "))
						}
						if rule.MaxAgeSeconds > 0 {
							w.Header().Set("Access-Control-Max-Age", strconv.Itoa(rule.MaxAgeSeconds))
						}
						w.Header().Add("Vary", "Origin")
						return
					}
				}
			}
		}
	}

	// Default permissive local-dev CORS so the embedded console and browser presigned downloads work out of the box.
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "*")
	w.Header().Set("Access-Control-Expose-Headers", "ETag, Content-Length, Content-Type, x-amz-request-id")
	w.Header().Add("Vary", "Origin")
}

func matchesOrigin(allowed []string, origin string) bool {
	for _, a := range allowed {
		if a == "*" || strings.EqualFold(a, origin) {
			return true
		}
	}
	return false
}

func matchesMethod(allowed []string, method string) bool {
	for _, m := range allowed {
		if m == "*" || strings.EqualFold(m, method) {
			return true
		}
	}
	return false
}

func (s *Service) handleListBuckets(rt *runtimeState, w http.ResponseWriter, reqID string) {
	buckets := rt.store.ListBuckets()
	res := xmlListAllMyBucketsResult{
		Xmlns: s3XMLNS,
		Owner: defaultOwner,
	}
	res.Buckets.Bucket = make([]xmlBucketEntry, len(buckets))
	for i, b := range buckets {
		res.Buckets.Bucket[i] = xmlBucketEntry{
			Name:         b.Name,
			CreationDate: formatS3Time(b.CreatedAt),
		}
	}
	writeXML(w, http.StatusOK, res)
}

func (s *Service) handleCreateBucket(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	if err := rt.store.CreateBucket(bucket); err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.Header().Set("Location", "/"+bucket)
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleDeleteBucket(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	if err := rt.store.DeleteBucket(bucket, false); err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleHeadBucket(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	if !rt.store.BucketExists(bucket) {
		s.errorCount.Add(1)
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("x-amz-bucket-region", rt.region)
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleGetBucketLocation(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	if !rt.store.BucketExists(bucket) {
		s.writeStoreError(w, errBucketNotFound, "/"+bucket, reqID)
		return
	}
	writeXML(w, http.StatusOK, xmlLocationConstraint{
		Xmlns:  s3XMLNS,
		Region: rt.region,
	})
}

func (s *Service) handleGetBucketCORS(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	corsXML, err := rt.store.GetBucketCORS(bucket)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(corsXML))
}

func (s *Service) handlePutBucketCORS(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	body, err := io.ReadAll(io.LimitReader(requestBodyReader(r), 1<<20))
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "Failed to read CORS body.", "/"+bucket, reqID)
		return
	}
	var cfg xmlCORSConfiguration
	if err := xml.Unmarshal(body, &cfg); err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", "/"+bucket, reqID)
		return
	}
	if err := rt.store.PutBucketCORS(bucket, string(body)); err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleDeleteBucketCORS(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	if err := rt.store.DeleteBucketCORS(bucket); err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleListObjects(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	q := r.URL.Query()
	maxKeys := 1000
	maxKeysSet := false
	if mk := q.Get("max-keys"); mk != "" {
		if parsed, err := strconv.Atoi(mk); err == nil && parsed >= 0 {
			maxKeys = parsed
			maxKeysSet = true
		}
	}
	params := ListObjectsParams{
		Prefix:            q.Get("prefix"),
		Delimiter:         q.Get("delimiter"),
		Marker:            q.Get("marker"),
		StartAfter:        q.Get("start-after"),
		ContinuationToken: q.Get("continuation-token"),
		MaxKeys:           maxKeys,
		MaxKeysSet:        maxKeysSet,
	}

	res, err := rt.store.ListObjects(bucket, params)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}

	contents := make([]xmlObjectContents, len(res.Objects))
	for i, obj := range res.Objects {
		contents[i] = xmlObjectContents{
			Key:          obj.Key,
			LastModified: formatS3Time(obj.LastModified),
			ETag:         quoteETag(obj.ETag),
			Size:         obj.Size,
			StorageClass: obj.StorageClass,
			Owner:        defaultOwner,
		}
	}
	prefixes := make([]xmlCommonPrefix, len(res.CommonPrefixes))
	for i, p := range res.CommonPrefixes {
		prefixes[i] = xmlCommonPrefix{Prefix: p}
	}

	if q.Get("list-type") == "2" {
		out := xmlListBucketResultV2{
			Xmlns:                 s3XMLNS,
			Name:                  bucket,
			Prefix:                params.Prefix,
			StartAfter:            params.StartAfter,
			ContinuationToken:     params.ContinuationToken,
			NextContinuationToken: res.NextContinuationToken,
			KeyCount:              len(contents) + len(prefixes),
			MaxKeys:               maxKeys,
			Delimiter:             params.Delimiter,
			IsTruncated:           res.IsTruncated,
			Contents:              contents,
			CommonPrefixes:        prefixes,
		}
		writeXML(w, http.StatusOK, out)
		return
	}

	out := xmlListBucketResultV1{
		Xmlns:          s3XMLNS,
		Name:           bucket,
		Prefix:         params.Prefix,
		Marker:         params.Marker,
		NextMarker:     res.NextMarker,
		MaxKeys:        maxKeys,
		Delimiter:      params.Delimiter,
		IsTruncated:    res.IsTruncated,
		Contents:       contents,
		CommonPrefixes: prefixes,
	}
	writeXML(w, http.StatusOK, out)
}

func (s *Service) handleDeleteObjects(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	if !rt.store.BucketExists(bucket) {
		s.writeStoreError(w, errBucketNotFound, "/"+bucket, reqID)
		return
	}
	body, err := io.ReadAll(io.LimitReader(requestBodyReader(r), 4<<20))
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "Failed to read DeleteObjects request.", "/"+bucket, reqID)
		return
	}
	var req xmlDeleteRequest
	if err := xml.Unmarshal(body, &req); err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", "/"+bucket, reqID)
		return
	}

	res := xmlDeleteResult{Xmlns: s3XMLNS}
	for _, obj := range req.Objects {
		if _, err := rt.store.DeleteObject(bucket, obj.Key); err != nil {
			res.Errors = append(res.Errors, xmlDeleteError{
				Key:     obj.Key,
				Code:    "InternalError",
				Message: err.Error(),
			})
			continue
		}
		if !req.Quiet {
			res.Deleted = append(res.Deleted, xmlDeletedObject{Key: obj.Key})
		}
	}
	writeXML(w, http.StatusOK, res)
}

func (s *Service) handlePutObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, expectedSHA256, reqID string) {
	ct := r.Header.Get("Content-Type")
	userMeta := extractUserMeta(r.Header)
	bodyReader := requestBodyReader(r)

	meta, err := rt.store.PutObject(bucket, key, ct, userMeta, bodyReader, expectedSHA256)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.Header().Set("ETag", quoteETag(meta.ETag))
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleCopyObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, dstBucket, dstKey, copySource, reqID string) {
	srcBucket, srcKey, ok := parseCopySource(copySource)
	if !ok {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid x-amz-copy-source header.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	replaceMeta := strings.EqualFold(r.Header.Get("X-Amz-Metadata-Directive"), "REPLACE")
	meta, err := rt.store.CopyObject(srcBucket, srcKey, dstBucket, dstKey, replaceMeta, r.Header.Get("Content-Type"), extractUserMeta(r.Header))
	if err != nil {
		s.writeStoreError(w, err, "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	writeXML(w, http.StatusOK, xmlCopyObjectResult{
		Xmlns:        s3XMLNS,
		ETag:         quoteETag(meta.ETag),
		LastModified: formatS3Time(meta.LastModified),
	})
}

func (s *Service) handleGetOrHeadObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key string, headOnly bool, reqID string) {
	var (
		meta ObjectMeta
		f    io.ReadSeekCloser
		err  error
	)
	if headOnly {
		meta, err = rt.store.HeadObject(bucket, key)
	} else {
		meta, f, err = rt.store.OpenObject(bucket, key)
	}
	if err != nil {
		if headOnly {
			s.errorCount.Add(1)
			if errors.Is(err, errBucketNotFound) || errors.Is(err, errKeyNotFound) {
				w.WriteHeader(http.StatusNotFound)
			} else {
				w.WriteHeader(http.StatusInternalServerError)
			}
			return
		}
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	if f != nil {
		defer f.Close()
	}

	etagQuoted := quoteETag(meta.ETag)
	if ifMatch := r.Header.Get("If-Match"); ifMatch != "" && !etagMatches(ifMatch, meta.ETag) {
		s.errorCount.Add(1)
		if headOnly {
			w.WriteHeader(http.StatusPreconditionFailed)
		} else {
			writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold.", "/"+bucket+"/"+key, reqID)
		}
		return
	}
	if ifNoneMatch := r.Header.Get("If-None-Match"); ifNoneMatch != "" && etagMatches(ifNoneMatch, meta.ETag) {
		w.Header().Set("ETag", etagQuoted)
		w.WriteHeader(http.StatusNotModified)
		return
	}

	q := r.URL.Query()
	ct := meta.ContentType
	if override := q.Get("response-content-type"); override != "" {
		ct = override
	}
	w.Header().Set("Content-Type", ct)
	if disp := q.Get("response-content-disposition"); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	}
	if cc := q.Get("response-cache-control"); cc != "" {
		w.Header().Set("Cache-Control", cc)
	}
	if ce := q.Get("response-content-encoding"); ce != "" {
		w.Header().Set("Content-Encoding", ce)
	}
	if cl := q.Get("response-content-language"); cl != "" {
		w.Header().Set("Content-Language", cl)
	}
	w.Header().Set("ETag", etagQuoted)
	w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	for k, v := range meta.Metadata {
		// Preserve lowercase x-amz-meta-* wire header names per AWS S3 spec (boto3/SDKs read key case verbatim).
		w.Header()["x-amz-meta-"+strings.ToLower(k)] = []string{v}
	}

	if headOnly {
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}

	if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
		start, end, ok := parseByteRange(rangeHeader, meta.Size)
		if !ok {
			s.errorCount.Add(1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable.", "/"+bucket+"/"+key, reqID)
			return
		}
		length := end - start + 1
		if _, err := f.Seek(start, io.SeekStart); err != nil {
			s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(http.StatusPartialContent)
		bufPtr := copyBufPool.Get().(*[]byte)
		_, _ = io.CopyBuffer(w, io.LimitReader(f, length), *bufPtr)
		copyBufPool.Put(bufPtr)
		return
	}

	w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	w.WriteHeader(http.StatusOK)
	bufPtr := copyBufPool.Get().(*[]byte)
	_, _ = io.CopyBuffer(w, f, *bufPtr)
	copyBufPool.Put(bufPtr)
}

func (s *Service) handleDeleteObject(rt *runtimeState, w http.ResponseWriter, bucket, key, reqID string) {
	if _, err := rt.store.DeleteObject(bucket, key); err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleCreateMultipartUpload(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	up, err := rt.store.CreateMultipartUpload(bucket, key, r.Header.Get("Content-Type"), extractUserMeta(r.Header))
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	writeXML(w, http.StatusOK, xmlInitiateMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Bucket:   bucket,
		Key:      key,
		UploadID: up.UploadID,
	})
}

func (s *Service) handleUploadPart(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, uploadID, partNumRaw, expectedSHA256, reqID string) {
	partNum, err := strconv.Atoi(partNumRaw)
	if err != nil || partNum < 1 || partNum > 10000 {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidPart", "Part number must be an integer between 1 and 10000.", "/"+bucket+"/"+key, reqID)
		return
	}
	part, err := rt.store.UploadPart(bucket, key, uploadID, partNum, requestBodyReader(r), expectedSHA256)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.Header().Set("ETag", quoteETag(part.ETag))
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleUploadPartCopy(rt *runtimeState, w http.ResponseWriter, r *http.Request, dstBucket, dstKey, uploadID, partNumRaw, copySource, reqID string) {
	partNum, err := strconv.Atoi(partNumRaw)
	if err != nil || partNum < 1 || partNum > 10000 {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidPart", "Part number must be an integer between 1 and 10000.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	srcBucket, srcKey, ok := parseCopySource(copySource)
	if !ok {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid x-amz-copy-source header.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	srcMeta, srcFile, err := rt.store.OpenObject(srcBucket, srcKey)
	if err != nil {
		s.writeStoreError(w, err, "/"+srcBucket+"/"+srcKey, reqID)
		return
	}
	defer srcFile.Close()

	var reader io.Reader = srcFile
	if copyRange := r.Header.Get("X-Amz-Copy-Source-Range"); copyRange != "" {
		start, end, ok := parseByteRange(copyRange, srcMeta.Size)
		if !ok {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusBadRequest, "InvalidRange", "The requested copy source range is not valid.", "/"+dstBucket+"/"+dstKey, reqID)
			return
		}
		if _, err := srcFile.Seek(start, io.SeekStart); err != nil {
			s.writeStoreError(w, err, "/"+dstBucket+"/"+dstKey, reqID)
			return
		}
		reader = io.LimitReader(srcFile, end-start+1)
	}

	part, err := rt.store.UploadPart(dstBucket, dstKey, uploadID, partNum, reader, "")
	if err != nil {
		s.writeStoreError(w, err, "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	writeXML(w, http.StatusOK, xmlCopyPartResult{
		Xmlns:        s3XMLNS,
		ETag:         quoteETag(part.ETag),
		LastModified: formatS3Time(part.LastModified),
	})
}

func (s *Service) handleCompleteMultipartUpload(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	body, err := io.ReadAll(io.LimitReader(requestBodyReader(r), 4<<20))
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "Failed to read CompleteMultipartUpload body.", "/"+bucket+"/"+key, reqID)
		return
	}
	var req xmlCompleteMultipartUploadRequest
	if err := xml.Unmarshal(body, &req); err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", "/"+bucket+"/"+key, reqID)
		return
	}
	parts := make([]CompletePartInput, len(req.Parts))
	for i, p := range req.Parts {
		parts[i] = CompletePartInput{
			PartNumber: p.PartNumber,
			ETag:       p.ETag,
		}
	}
	meta, err := rt.store.CompleteMultipartUpload(bucket, key, uploadID, parts)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	location := fmt.Sprintf("http://%s/%s/%s", rt.endpointHost(), bucket, awsEncodePath(key))
	writeXML(w, http.StatusOK, xmlCompleteMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Location: location,
		Bucket:   bucket,
		Key:      key,
		ETag:     quoteETag(meta.ETag),
	})
}

func (s *Service) handleAbortMultipartUpload(rt *runtimeState, w http.ResponseWriter, bucket, key, uploadID, reqID string) {
	if err := rt.store.AbortMultipartUpload(bucket, key, uploadID); err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleListParts(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, uploadID, reqID string) {
	q := r.URL.Query()
	marker, _ := strconv.Atoi(q.Get("part-number-marker"))
	maxParts, _ := strconv.Atoi(q.Get("max-parts"))
	if maxParts <= 0 {
		maxParts = 1000
	}
	parts, isTrunc, nextMarker, err := rt.store.ListParts(bucket, key, uploadID, marker, maxParts)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	out := xmlListPartsResult{
		Xmlns:                s3XMLNS,
		Bucket:               bucket,
		Key:                  key,
		UploadID:             uploadID,
		StorageClass:         "STANDARD",
		PartNumberMarker:     marker,
		NextPartNumberMarker: nextMarker,
		MaxParts:             maxParts,
		IsTruncated:          isTrunc,
		Parts:                make([]xmlPartEntry, len(parts)),
	}
	for i, p := range parts {
		out.Parts[i] = xmlPartEntry{
			PartNumber:   p.PartNumber,
			LastModified: formatS3Time(p.LastModified),
			ETag:         quoteETag(p.ETag),
			Size:         p.Size,
		}
	}
	writeXML(w, http.StatusOK, out)
}

func (s *Service) handleListMultipartUploads(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	maxUploads, _ := strconv.Atoi(q.Get("max-uploads"))
	if maxUploads <= 0 {
		maxUploads = 1000
	}
	uploads, isTrunc, err := rt.store.ListMultipartUploads(bucket, prefix, maxUploads)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	out := xmlListMultipartUploadsResult{
		Xmlns:       s3XMLNS,
		Bucket:      bucket,
		Prefix:      prefix,
		MaxUploads:  maxUploads,
		IsTruncated: isTrunc,
		Uploads:     make([]xmlMultipartUploadEntry, len(uploads)),
	}
	for i, u := range uploads {
		out.Uploads[i] = xmlMultipartUploadEntry{
			Key:          u.Key,
			UploadID:     u.UploadID,
			StorageClass: "STANDARD",
			Initiated:    formatS3Time(u.InitiatedAt),
		}
	}
	writeXML(w, http.StatusOK, out)
}

func requestBodyReader(r *http.Request) io.Reader {
	if isAWSChunked(r) {
		return newAWSChunkedReader(r.Body)
	}
	return r.Body
}

func (s *Service) writeStoreError(w http.ResponseWriter, err error, resource, reqID string) {
	s.errorCount.Add(1)
	switch {
	case errors.Is(err, errBucketNotFound):
		writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist.", resource, reqID)
	case errors.Is(err, errBucketAlreadyExists):
		writeS3Error(w, http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.", resource, reqID)
	case errors.Is(err, errBucketNotEmpty):
		writeS3Error(w, http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty.", resource, reqID)
	case errors.Is(err, errInvalidBucketName):
		writeS3Error(w, http.StatusBadRequest, "InvalidBucketName", "The specified bucket is not valid.", resource, reqID)
	case errors.Is(err, errKeyNotFound):
		writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", resource, reqID)
	case errors.Is(err, errInvalidKey):
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Invalid object key.", resource, reqID)
	case errors.Is(err, errNoSuchUpload):
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist.", resource, reqID)
	case errors.Is(err, errInvalidPart):
		writeS3Error(w, http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found or ETag mismatch.", resource, reqID)
	case errors.Is(err, errInvalidPartOrder):
		writeS3Error(w, http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order.", resource, reqID)
	case errors.Is(err, errNoSuchCORS):
		writeS3Error(w, http.StatusNotFound, "NoSuchCORSConfiguration", "The CORS configuration does not exist.", resource, reqID)
	case errors.Is(err, errPayloadHashMismatch):
		writeS3Error(w, http.StatusBadRequest, "XAmzContentSHA256Mismatch", "The provided 'x-amz-content-sha256' header does not match what was computed.", resource, reqID)
	case errors.Is(err, io.ErrUnexpectedEOF):
		writeS3Error(w, http.StatusBadRequest, "IncompleteBody", "You did not provide the number of bytes specified by the Content-Length or chunked stream.", resource, reqID)
	default:
		writeS3Error(w, http.StatusInternalServerError, "InternalError", err.Error(), resource, reqID)
	}
}

func extractUserMeta(h http.Header) map[string]string {
	var meta map[string]string
	for k, vals := range h {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-amz-meta-") && len(vals) > 0 {
			name := strings.TrimPrefix(lk, "x-amz-meta-")
			if name == "" {
				continue
			}
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[name] = vals[0]
		}
	}
	return meta
}

func parseCopySource(raw string) (bucket, key string, ok bool) {
	if q := strings.IndexByte(raw, '?'); q >= 0 {
		raw = raw[:q]
	}
	raw = strings.TrimPrefix(raw, "/")
	slash := strings.IndexByte(raw, '/')
	if slash <= 0 || slash == len(raw)-1 {
		return "", "", false
	}
	b, err1 := url.PathUnescape(raw[:slash])
	k, err2 := url.PathUnescape(raw[slash+1:])
	if err1 != nil || err2 != nil || b == "" || k == "" {
		return "", "", false
	}
	return b, k, true
}

func etagMatches(headerVal, etag string) bool {
	target := unquoteETag(etag)
	for _, token := range strings.Split(headerVal, ",") {
		t := strings.TrimSpace(token)
		if t == "*" {
			return true
		}
		t = strings.TrimPrefix(t, "W/")
		if unquoteETag(t) == target {
			return true
		}
	}
	return false
}

// parseByteRange parses RFC 7233 single byte ranges: bytes=start-end, bytes=start-, bytes=-suffix.
func parseByteRange(header string, size int64) (start, end int64, ok bool) {
	if size <= 0 {
		return 0, 0, false
	}
	if !strings.HasPrefix(header, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(header, "bytes="))
	if strings.Contains(spec, ",") {
		spec = strings.TrimSpace(strings.SplitN(spec, ",", 2)[0])
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, 0, false
	}
	startStr := strings.TrimSpace(spec[:dash])
	endStr := strings.TrimSpace(spec[dash+1:])

	if startStr == "" {
		// Suffix range: bytes=-N
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= size {
			return 0, size - 1, true
		}
		return size - suffix, size - 1, true
	}

	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	if endStr == "" {
		return s, size - 1, true
	}
	e, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true
}
