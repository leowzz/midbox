package s3

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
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

	q := r.URL.Query()
	isMultipartPost := bucket != "" && key == "" && r.Method == http.MethodPost && !q.Has("delete") && isMultipartFormData(r)

	var expectedSHA256 string
	if rt.requireAuth && !isMultipartPost {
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

	// Bucket-level requests
	if key == "" {
		switch r.Method {
		case http.MethodPut:
			switch {
			case q.Has("cors"):
				s.handlePutBucketCORS(rt, w, r, bucket, reqID)
			case q.Has("versioning"):
				s.handlePutBucketVersioning(rt, w, r, bucket, reqID)
			default:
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
			} else if isMultipartFormData(r) {
				s.handlePostObject(rt, w, r, bucket, reqID)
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
			case q.Has("versioning"):
				s.handleGetBucketVersioning(rt, w, bucket, reqID)
			case q.Has("versions"):
				s.handleListObjectVersions(rt, w, r, bucket, reqID)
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

	// Object-level requests (including multipart & tagging sub-resources)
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
		if q.Has("tagging") {
			s.handlePutObjectTagging(rt, w, r, bucket, key, reqID)
		} else if uploadID := q.Get("uploadId"); uploadID != "" && q.Has("partNumber") {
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
		if q.Has("tagging") {
			s.handleGetObjectTagging(rt, w, r, bucket, key, reqID)
		} else if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleListParts(rt, w, r, bucket, key, uploadID, reqID)
		} else {
			s.handleGetOrHeadObject(rt, w, r, bucket, key, false, reqID)
		}
	case http.MethodHead:
		s.handleGetOrHeadObject(rt, w, r, bucket, key, true, reqID)
	case http.MethodDelete:
		if q.Has("tagging") {
			s.handleDeleteObjectTagging(rt, w, r, bucket, key, reqID)
		} else if uploadID := q.Get("uploadId"); uploadID != "" {
			s.handleAbortMultipartUpload(rt, w, bucket, key, uploadID, reqID)
		} else {
			s.handleDeleteObject(rt, w, r, bucket, key, reqID)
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
	w.Header().Set("Access-Control-Expose-Headers", "ETag, Content-Length, Content-Type, x-amz-request-id, x-amz-version-id, x-amz-delete-marker, x-amz-tagging-count")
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

func (s *Service) handleGetBucketVersioning(rt *runtimeState, w http.ResponseWriter, bucket, reqID string) {
	status, err := rt.store.GetBucketVersioning(bucket)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	writeXML(w, http.StatusOK, xmlVersioningConfiguration{
		Xmlns:  s3XMLNS,
		Status: status,
	})
}

func (s *Service) handlePutBucketVersioning(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	body, err := io.ReadAll(io.LimitReader(requestBodyReader(r), 1<<20))
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "Failed to read VersioningConfiguration body.", "/"+bucket, reqID)
		return
	}
	var cfg xmlVersioningConfiguration
	if err := xml.Unmarshal(body, &cfg); err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", "/"+bucket, reqID)
		return
	}
	if err := rt.store.PutBucketVersioning(bucket, strings.TrimSpace(cfg.Status)); err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleListObjectVersions(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	q := r.URL.Query()
	maxKeys := 1000
	maxKeysSet := false
	if mk := q.Get("max-keys"); mk != "" {
		if parsed, err := strconv.Atoi(mk); err == nil && parsed >= 0 {
			maxKeys = parsed
			maxKeysSet = true
		}
	}
	params := ListVersionsParams{
		Prefix:          q.Get("prefix"),
		Delimiter:       q.Get("delimiter"),
		KeyMarker:       q.Get("key-marker"),
		VersionIDMarker: q.Get("version-id-marker"),
		MaxKeys:         maxKeys,
		MaxKeysSet:      maxKeysSet,
	}
	res, err := rt.store.ListObjectVersions(bucket, params)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket, reqID)
		return
	}

	out := xmlListVersionsResult{
		Xmlns:               s3XMLNS,
		Name:                bucket,
		Prefix:              params.Prefix,
		KeyMarker:           params.KeyMarker,
		VersionIDMarker:     params.VersionIDMarker,
		NextKeyMarker:       res.NextKeyMarker,
		NextVersionIDMarker: res.NextVersionIDMarker,
		MaxKeys:             maxKeys,
		Delimiter:           params.Delimiter,
		IsTruncated:         res.IsTruncated,
		CommonPrefixes:      make([]xmlCommonPrefix, len(res.CommonPrefixes)),
	}
	for i, cp := range res.CommonPrefixes {
		out.CommonPrefixes[i] = xmlCommonPrefix{Prefix: cp}
	}
	for _, entry := range res.Entries {
		if entry.IsDeleteMarker {
			out.DeleteMarkers = append(out.DeleteMarkers, xmlDeleteMarkerEntry{
				Key:          entry.Key,
				VersionID:    entry.VersionID,
				IsLatest:     entry.IsLatest,
				LastModified: formatS3Time(entry.LastModified),
				Owner:        defaultOwner,
			})
		} else {
			out.Versions = append(out.Versions, xmlObjectVersion{
				Key:          entry.Key,
				VersionID:    entry.VersionID,
				IsLatest:     entry.IsLatest,
				LastModified: formatS3Time(entry.LastModified),
				ETag:         quoteETag(entry.ETag),
				Size:         entry.Size,
				StorageClass: entry.StorageClass,
				Owner:        defaultOwner,
			})
		}
	}
	writeXML(w, http.StatusOK, out)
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
		delRes, err := rt.store.DeleteObjectVersion(bucket, obj.Key, obj.VersionID)
		if err != nil {
			res.Errors = append(res.Errors, xmlDeleteError{
				Key:       obj.Key,
				VersionID: obj.VersionID,
				Code:      "InternalError",
				Message:   err.Error(),
			})
			continue
		}
		if !req.Quiet {
			item := xmlDeletedObject{
				Key:       obj.Key,
				VersionID: obj.VersionID,
			}
			if delRes.DeleteMarker {
				item.DeleteMarker = true
				item.DeleteMarkerVersionID = delRes.VersionID
			}
			res.Deleted = append(res.Deleted, item)
		}
	}
	writeXML(w, http.StatusOK, res)
}

func (s *Service) handlePostObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, reqID string) {
	if !rt.store.BucketExists(bucket) {
		s.writeStoreError(w, errBucketNotFound, "/"+bucket, reqID)
		return
	}

	mr, err := r.MultipartReader()
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedPOSTRequest", "The body of your POST request is not well-formed multipart/form-data.", "/"+bucket, reqID)
		return
	}

	fields := make(map[string]string)
	var (
		tmpFile      *os.File
		tmpPath      string
		fileSize     int64
		fileName     string
		filePartCT   string
		hasFileField bool
	)
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusBadRequest, "MalformedPOSTRequest", "Failed to read multipart/form-data payload.", "/"+bucket, reqID)
			return
		}
		name := part.FormName()
		lowerName := strings.ToLower(name)
		if lowerName == "file" {
			if hasFileField {
				_ = part.Close()
				continue
			}
			hasFileField = true
			fileName = part.FileName()
			filePartCT = part.Header.Get("Content-Type")
			tf, err := rt.store.createPostTempFile(bucket)
			if err != nil {
				_ = part.Close()
				s.writeStoreError(w, err, "/"+bucket, reqID)
				return
			}
			tmpFile = tf
			tmpPath = tf.Name()

			bufPtr := copyBufPool.Get().(*[]byte)
			n, copyErr := io.CopyBuffer(tmpFile, part, *bufPtr)
			copyBufPool.Put(bufPtr)
			_ = part.Close()
			if copyErr != nil {
				s.errorCount.Add(1)
				writeS3Error(w, http.StatusBadRequest, "IncompleteBody", "Failed reading uploaded file part.", "/"+bucket, reqID)
				return
			}
			fileSize = n
			continue
		}

		// Read small form field value (bounded to 1 MiB).
		valBytes, readErr := io.ReadAll(io.LimitReader(part, 1<<20))
		_ = part.Close()
		if readErr != nil {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusBadRequest, "MalformedPOSTRequest", "Failed reading form field.", "/"+bucket, reqID)
			return
		}
		if _, exists := fields[lowerName]; !exists {
			fields[lowerName] = string(valBytes)
		}
	}

	rawKey := fields["key"]
	if rawKey == "" {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Bucket POST must contain a field named 'key'.", "/"+bucket, reqID)
		return
	}
	if !hasFileField || tmpFile == nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Bucket POST must contain a field named 'file'.", "/"+bucket, reqID)
		return
	}

	finalKey := strings.ReplaceAll(rawKey, "${filename}", fileName)
	if finalKey == "" {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Resolved object key is empty.", "/"+bucket, reqID)
		return
	}

	ct := strings.TrimSpace(fields["content-type"])
	if ct == "" {
		ct = strings.TrimSpace(filePartCT)
	}
	if ct == "" {
		ct = "application/octet-stream"
	}

	// Verify Policy + SigV4 whenever require_auth=true OR Policy/X-Amz-Signature are provided.
	if rt.requireAuth || fields["policy"] != "" || fields["x-amz-signature"] != "" {
		if pErr := verifyPostPolicyAndSigV4(fields, bucket, finalKey, ct, fileSize, rt.accessKey, rt.secretKey, time.Now()); pErr != nil {
			s.errorCount.Add(1)
			writeS3Error(w, pErr.Status, pErr.Code, pErr.Message, "/"+bucket, reqID)
			return
		}
	}

	var userMeta map[string]string
	for k, v := range fields {
		if strings.HasPrefix(k, "x-amz-meta-") {
			metaKey := strings.TrimPrefix(k, "x-amz-meta-")
			if metaKey == "" {
				continue
			}
			if userMeta == nil {
				userMeta = make(map[string]string)
			}
			userMeta[metaKey] = v
		}
	}

	var tags map[string]string
	if rawTagXML := strings.TrimSpace(fields["tagging"]); rawTagXML != "" {
		parsedTags, err := parseTaggingXML([]byte(rawTagXML))
		if err != nil {
			s.writeStoreError(w, err, "/"+bucket+"/"+finalKey, reqID)
			return
		}
		tags = parsedTags
	} else if rawTagHdr := strings.TrimSpace(fields["x-amz-tagging"]); rawTagHdr != "" {
		parsedTags, err := parseTaggingHeader(rawTagHdr)
		if err != nil {
			s.writeStoreError(w, err, "/"+bucket+"/"+finalKey, reqID)
			return
		}
		tags = parsedTags
	}

	checksumReq := ChecksumRequest{
		Algorithm:      firstNonEmpty(fields["x-amz-sdk-checksum-algorithm"], fields["x-amz-checksum-algorithm"]),
		ExpectedCRC32:  fields["x-amz-checksum-crc32"],
		ExpectedCRC32C: fields["x-amz-checksum-crc32c"],
		ExpectedSHA1:   fields["x-amz-checksum-sha1"],
		ExpectedSHA256: fields["x-amz-checksum-sha256"],
	}

	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+finalKey, reqID)
		return
	}

	meta, err := rt.store.PutObjectWithOptions(bucket, finalKey, PutObjectOptions{
		ContentType: ct,
		Metadata:    userMeta,
		Tags:        tags,
		Checksums:   checksumReq,
	}, tmpFile)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+finalKey, reqID)
		return
	}

	location := fmt.Sprintf("http://%s/%s/%s", rt.endpointHost(), bucket, awsEncodePath(finalKey))
	w.Header().Set("ETag", quoteETag(meta.ETag))
	w.Header().Set("Location", location)
	if !isNullVersion(meta.VersionID) {
		w.Header().Set("x-amz-version-id", meta.VersionID)
	}
	setChecksumHeaders(w.Header(), meta.Checksums)

	switch strings.TrimSpace(fields["success_action_status"]) {
	case "200":
		w.WriteHeader(http.StatusOK)
	case "201":
		writeXML(w, http.StatusCreated, xmlPostResponse{
			Xmlns:    s3XMLNS,
			Location: location,
			Bucket:   bucket,
			Key:      finalKey,
			ETag:     quoteETag(meta.ETag),
		})
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Service) handlePutObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, expectedSHA256, reqID string) {
	ct := r.Header.Get("Content-Type")
	userMeta := extractUserMeta(r.Header)
	tags, err := parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	checksumReq := extractChecksumRequest(r.Header)
	bodyReader := requestBodyReader(r)

	meta, err := rt.store.PutObjectWithOptions(bucket, key, PutObjectOptions{
		ContentType:    ct,
		Metadata:       userMeta,
		Tags:           tags,
		ExpectedSHA256: expectedSHA256,
		Checksums:      checksumReq,
	}, bodyReader)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.Header().Set("ETag", quoteETag(meta.ETag))
	if !isNullVersion(meta.VersionID) {
		w.Header().Set("x-amz-version-id", meta.VersionID)
	}
	setChecksumHeaders(w.Header(), meta.Checksums)
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleCopyObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, dstBucket, dstKey, copySource, reqID string) {
	srcBucket, srcKey, srcVersionID, ok := parseCopySource(copySource)
	if !ok {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid x-amz-copy-source header.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	replaceMeta := strings.EqualFold(r.Header.Get("X-Amz-Metadata-Directive"), "REPLACE")
	replaceTags := strings.EqualFold(r.Header.Get("X-Amz-Tagging-Directive"), "REPLACE")
	var newTags map[string]string
	if replaceTags {
		var err error
		newTags, err = parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))
		if err != nil {
			s.writeStoreError(w, err, "/"+dstBucket+"/"+dstKey, reqID)
			return
		}
	}
	checksumReq := extractChecksumRequest(r.Header)
	meta, err := rt.store.CopyObjectWithOptions(
		srcBucket, srcKey, srcVersionID, dstBucket, dstKey,
		replaceMeta, r.Header.Get("Content-Type"), extractUserMeta(r.Header),
		replaceTags, newTags, checksumReq,
	)
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+dstBucket+"/"+dstKey, false, reqID)
		return
	}
	if !isNullVersion(srcVersionID) {
		w.Header().Set("x-amz-copy-source-version-id", srcVersionID)
	}
	if !isNullVersion(meta.VersionID) {
		w.Header().Set("x-amz-version-id", meta.VersionID)
	}
	setChecksumHeaders(w.Header(), meta.Checksums)
	res := xmlCopyObjectResult{
		Xmlns:        s3XMLNS,
		ETag:         quoteETag(meta.ETag),
		LastModified: formatS3Time(meta.LastModified),
	}
	if meta.Checksums != nil {
		res.ChecksumCRC32 = meta.Checksums.CRC32
		res.ChecksumCRC32C = meta.Checksums.CRC32C
		res.ChecksumSHA1 = meta.Checksums.SHA1
		res.ChecksumSHA256 = meta.Checksums.SHA256
	}
	writeXML(w, http.StatusOK, res)
}

func (s *Service) handleGetObjectTagging(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	versionID := r.URL.Query().Get("versionId")
	tags, resolvedVerID, err := rt.store.GetObjectTagging(bucket, key, versionID)
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+bucket+"/"+key, false, reqID)
		return
	}
	if !isNullVersion(resolvedVerID) {
		w.Header().Set("x-amz-version-id", resolvedVerID)
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := xmlTagging{
		Xmlns: s3XMLNS,
	}
	out.TagSet.Tags = make([]xmlTag, len(keys))
	for i, k := range keys {
		out.TagSet.Tags[i] = xmlTag{Key: k, Value: tags[k]}
	}
	writeXML(w, http.StatusOK, out)
}

func (s *Service) handlePutObjectTagging(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	body, err := io.ReadAll(io.LimitReader(requestBodyReader(r), 1<<20))
	if err != nil {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", "Failed to read Tagging body.", "/"+bucket+"/"+key, reqID)
		return
	}
	tags, err := parseTaggingXML(body)
	if err != nil {
		if errors.Is(err, errInvalidTag) {
			s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		} else {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", "/"+bucket+"/"+key, reqID)
		}
		return
	}
	versionID := r.URL.Query().Get("versionId")
	resolvedVerID, err := rt.store.PutObjectTagging(bucket, key, versionID, tags)
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+bucket+"/"+key, false, reqID)
		return
	}
	if !isNullVersion(resolvedVerID) {
		w.Header().Set("x-amz-version-id", resolvedVerID)
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleDeleteObjectTagging(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	versionID := r.URL.Query().Get("versionId")
	resolvedVerID, err := rt.store.DeleteObjectTagging(bucket, key, versionID)
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+bucket+"/"+key, false, reqID)
		return
	}
	if !isNullVersion(resolvedVerID) {
		w.Header().Set("x-amz-version-id", resolvedVerID)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleGetOrHeadObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key string, headOnly bool, reqID string) {
	q := r.URL.Query()
	versionID := q.Get("versionId")

	var (
		meta ObjectMeta
		f    io.ReadSeekCloser
		err  error
	)
	if headOnly {
		meta, err = rt.store.HeadObjectVersion(bucket, key, versionID)
	} else {
		meta, f, err = rt.store.OpenObjectVersion(bucket, key, versionID)
	}
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+bucket+"/"+key, headOnly, reqID)
		return
	}
	if f != nil {
		defer f.Close()
	}

	etagQuoted := quoteETag(meta.ETag)
	modTime := meta.LastModified.UTC().Truncate(time.Second)

	// HTTP/S3 conditional request evaluation with RFC 9110 / S3 precedence:
	// 1) If-Match takes precedence over If-Unmodified-Since.
	if ifMatch := r.Header.Get("If-Match"); ifMatch != "" {
		if !etagMatches(ifMatch, meta.ETag) {
			s.errorCount.Add(1)
			if headOnly {
				w.WriteHeader(http.StatusPreconditionFailed)
			} else {
				writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold.", "/"+bucket+"/"+key, reqID)
			}
			return
		}
	} else if ifUnmod := r.Header.Get("If-Unmodified-Since"); ifUnmod != "" {
		if t, err := http.ParseTime(ifUnmod); err == nil && modTime.After(t.UTC()) {
			s.errorCount.Add(1)
			if headOnly {
				w.WriteHeader(http.StatusPreconditionFailed)
			} else {
				writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold.", "/"+bucket+"/"+key, reqID)
			}
			return
		}
	}

	// 2) If-None-Match takes precedence over If-Modified-Since.
	if ifNoneMatch := r.Header.Get("If-None-Match"); ifNoneMatch != "" {
		if etagMatches(ifNoneMatch, meta.ETag) {
			w.Header().Set("ETag", etagQuoted)
			w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusNotModified)
			return
		}
	} else if ifMod := r.Header.Get("If-Modified-Since"); ifMod != "" {
		if t, err := http.ParseTime(ifMod); err == nil && !modTime.After(t.UTC()) {
			w.Header().Set("ETag", etagQuoted)
			w.Header().Set("Last-Modified", meta.LastModified.UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}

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
	if !isNullVersion(meta.VersionID) {
		w.Header().Set("x-amz-version-id", meta.VersionID)
	}
	if len(meta.Tags) > 0 {
		w.Header().Set("x-amz-tagging-count", strconv.Itoa(len(meta.Tags)))
	}
	setChecksumHeaders(w.Header(), meta.Checksums)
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
		ranges, ok := parseByteRanges(rangeHeader, meta.Size)
		if !ok || len(ranges) == 0 {
			s.errorCount.Add(1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
			writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable.", "/"+bucket+"/"+key, reqID)
			return
		}
		if len(ranges) == 1 {
			rng := ranges[0]
			length := rng.end - rng.start + 1
			if _, err := f.Seek(rng.start, io.SeekStart); err != nil {
				s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rng.start, rng.end, meta.Size))
			w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
			w.WriteHeader(http.StatusPartialContent)
			bufPtr := copyBufPool.Get().(*[]byte)
			_, _ = io.CopyBuffer(w, io.LimitReader(f, length), *bufPtr)
			copyBufPool.Put(bufPtr)
			return
		}

		// Multi-range 206 Partial Content with streaming multipart/byteranges (zero payload RAM buffering).
		boundary := randomBoundary()
		partHeaders := make([][]byte, len(ranges))
		var totalLen int64
		for i, rng := range ranges {
			prefix := "\r\n--" + boundary + "\r\n"
			if i == 0 {
				prefix = "--" + boundary + "\r\n"
			}
			hdr := fmt.Sprintf("%sContent-Range: bytes %d-%d/%d\r\nContent-Type: %s\r\n\r\n", prefix, rng.start, rng.end, meta.Size, ct)
			partHeaders[i] = []byte(hdr)
			totalLen += int64(len(partHeaders[i])) + (rng.end - rng.start + 1)
		}
		closing := []byte("\r\n--" + boundary + "--\r\n")
		totalLen += int64(len(closing))

		w.Header().Set("Content-Type", "multipart/byteranges; boundary="+boundary)
		w.Header().Set("Content-Length", strconv.FormatInt(totalLen, 10))
		w.WriteHeader(http.StatusPartialContent)

		bufPtr := copyBufPool.Get().(*[]byte)
		defer copyBufPool.Put(bufPtr)
		for i, rng := range ranges {
			if _, err := w.Write(partHeaders[i]); err != nil {
				return
			}
			if _, err := f.Seek(rng.start, io.SeekStart); err != nil {
				return
			}
			if _, err := io.CopyBuffer(w, io.LimitReader(f, rng.end-rng.start+1), *bufPtr); err != nil {
				return
			}
		}
		_, _ = w.Write(closing)
		return
	}

	w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	w.WriteHeader(http.StatusOK)
	bufPtr := copyBufPool.Get().(*[]byte)
	_, _ = io.CopyBuffer(w, f, *bufPtr)
	copyBufPool.Put(bufPtr)
}

func (s *Service) handleDeleteObject(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	versionID := r.URL.Query().Get("versionId")
	res, err := rt.store.DeleteObjectVersion(bucket, key, versionID)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	if res.DeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}
	if res.VersionID != "" {
		w.Header().Set("x-amz-version-id", res.VersionID)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleCreateMultipartUpload(rt *runtimeState, w http.ResponseWriter, r *http.Request, bucket, key, reqID string) {
	tags, err := parseTaggingHeader(r.Header.Get("X-Amz-Tagging"))
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	checksumAlg := firstNonEmpty(r.Header.Get("X-Amz-Sdk-Checksum-Algorithm"), r.Header.Get("X-Amz-Checksum-Algorithm"))
	up, err := rt.store.CreateMultipartUploadWithOptions(bucket, key, r.Header.Get("Content-Type"), extractUserMeta(r.Header), tags, checksumAlg)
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
	checksumReq := extractChecksumRequest(r.Header)
	part, err := rt.store.UploadPartWithChecksums(bucket, key, uploadID, partNum, requestBodyReader(r), expectedSHA256, checksumReq)
	if err != nil {
		s.writeStoreError(w, err, "/"+bucket+"/"+key, reqID)
		return
	}
	w.Header().Set("ETag", quoteETag(part.ETag))
	setChecksumHeaders(w.Header(), part.Checksums)
	w.WriteHeader(http.StatusOK)
}

func (s *Service) handleUploadPartCopy(rt *runtimeState, w http.ResponseWriter, r *http.Request, dstBucket, dstKey, uploadID, partNumRaw, copySource, reqID string) {
	partNum, err := strconv.Atoi(partNumRaw)
	if err != nil || partNum < 1 || partNum > 10000 {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidPart", "Part number must be an integer between 1 and 10000.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	srcBucket, srcKey, srcVersionID, ok := parseCopySource(copySource)
	if !ok {
		s.errorCount.Add(1)
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid x-amz-copy-source header.", "/"+dstBucket+"/"+dstKey, reqID)
		return
	}
	srcMeta, srcFile, err := rt.store.OpenObjectVersion(srcBucket, srcKey, srcVersionID)
	if err != nil {
		s.writeObjectLookupError(w, err, "/"+srcBucket+"/"+srcKey, false, reqID)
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
		s.writeObjectLookupError(w, err, "/"+dstBucket+"/"+dstKey, false, reqID)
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
	if !isNullVersion(meta.VersionID) {
		w.Header().Set("x-amz-version-id", meta.VersionID)
	}
	setChecksumHeaders(w.Header(), meta.Checksums)
	location := fmt.Sprintf("http://%s/%s/%s", rt.endpointHost(), bucket, awsEncodePath(key))
	out := xmlCompleteMultipartUploadResult{
		Xmlns:    s3XMLNS,
		Location: location,
		Bucket:   bucket,
		Key:      key,
		ETag:     quoteETag(meta.ETag),
	}
	if meta.Checksums != nil {
		out.ChecksumCRC32 = meta.Checksums.CRC32
		out.ChecksumCRC32C = meta.Checksums.CRC32C
		out.ChecksumSHA1 = meta.Checksums.SHA1
		out.ChecksumSHA256 = meta.Checksums.SHA256
	}
	writeXML(w, http.StatusOK, out)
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

func (s *Service) writeObjectLookupError(w http.ResponseWriter, err error, resource string, headOnly bool, reqID string) {
	var dmErr *deleteMarkerError
	if errors.As(err, &dmErr) {
		s.errorCount.Add(1)
		w.Header().Set("x-amz-delete-marker", "true")
		if !isNullVersion(dmErr.VersionID) {
			w.Header().Set("x-amz-version-id", dmErr.VersionID)
		}
		if dmErr.Explicit {
			w.Header().Set("Allow", "DELETE")
			if headOnly {
				w.WriteHeader(http.StatusMethodNotAllowed)
			} else {
				writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against a delete marker.", resource, reqID)
			}
			return
		}
		if headOnly {
			w.WriteHeader(http.StatusNotFound)
		} else {
			writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", resource, reqID)
		}
		return
	}
	if headOnly {
		s.errorCount.Add(1)
		if errors.Is(err, errBucketNotFound) || errors.Is(err, errKeyNotFound) || errors.Is(err, errVersionNotFound) {
			w.WriteHeader(http.StatusNotFound)
		} else {
			w.WriteHeader(http.StatusInternalServerError)
		}
		return
	}
	s.writeStoreError(w, err, resource, reqID)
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
	case errors.Is(err, errVersionNotFound):
		writeS3Error(w, http.StatusNotFound, "NoSuchVersion", "The specified version does not exist.", resource, reqID)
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
	case errors.Is(err, errBadDigest):
		writeS3Error(w, http.StatusBadRequest, "BadDigest", "The checksum value that you specified did not match what the server received.", resource, reqID)
	case errors.Is(err, errInvalidChecksumAlgorithm):
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "The checksum algorithm specified is not supported.", resource, reqID)
	case errors.Is(err, errInvalidTag):
		writeS3Error(w, http.StatusBadRequest, "InvalidTag", "The tag key or value is invalid or exceeds S3 limits.", resource, reqID)
	case errors.Is(err, errInvalidVersioningStatus):
		writeS3Error(w, http.StatusBadRequest, "IllegalVersioningConfigurationException", "The Versioning configuration XML is invalid.", resource, reqID)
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

func extractChecksumRequest(h http.Header) ChecksumRequest {
	req := ChecksumRequest{
		Algorithm:      firstNonEmpty(h.Get("X-Amz-Sdk-Checksum-Algorithm"), h.Get("X-Amz-Checksum-Algorithm")),
		ExpectedCRC32:  h.Get("X-Amz-Checksum-Crc32"),
		ExpectedCRC32C: h.Get("X-Amz-Checksum-Crc32c"),
		ExpectedSHA1:   h.Get("X-Amz-Checksum-Sha1"),
		ExpectedSHA256: h.Get("X-Amz-Checksum-Sha256"),
	}
	for _, trVal := range h.Values("X-Amz-Trailer") {
		for _, part := range strings.Split(trVal, ",") {
			if p := strings.TrimSpace(part); p != "" {
				req.TrailerHeaders = append(req.TrailerHeaders, p)
			}
		}
	}
	return req
}

func setChecksumHeaders(h http.Header, c *ObjectChecksums) {
	if c.isEmpty() {
		return
	}
	if c.CRC32 != "" {
		h.Set("x-amz-checksum-crc32", c.CRC32)
	}
	if c.CRC32C != "" {
		h.Set("x-amz-checksum-crc32c", c.CRC32C)
	}
	if c.SHA1 != "" {
		h.Set("x-amz-checksum-sha1", c.SHA1)
	}
	if c.SHA256 != "" {
		h.Set("x-amz-checksum-sha256", c.SHA256)
	}
}

func parseTaggingHeader(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, "&")
	tags := make(map[string]string, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		var kRaw, vRaw string
		if eq := strings.IndexByte(p, '='); eq >= 0 {
			kRaw, vRaw = p[:eq], p[eq+1:]
		} else {
			kRaw = p
		}
		k, err1 := url.QueryUnescape(kRaw)
		v, err2 := url.QueryUnescape(vRaw)
		if err1 != nil || err2 != nil || k == "" {
			return nil, errInvalidTag
		}
		if _, dup := tags[k]; dup {
			return nil, errInvalidTag
		}
		tags[k] = v
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	return tags, nil
}

func parseTaggingXML(body []byte) (map[string]string, error) {
	var doc xmlTagging
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	if len(doc.TagSet.Tags) == 0 {
		return nil, nil
	}
	tags := make(map[string]string, len(doc.TagSet.Tags))
	for _, t := range doc.TagSet.Tags {
		if t.Key == "" {
			return nil, errInvalidTag
		}
		if _, dup := tags[t.Key]; dup {
			return nil, errInvalidTag
		}
		tags[t.Key] = t.Value
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	return tags, nil
}

func isMultipartFormData(r *http.Request) bool {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, "multipart/form-data")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func randomBoundary() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func parseCopySource(raw string) (bucket, key, versionID string, ok bool) {
	if qIdx := strings.IndexByte(raw, '?'); qIdx >= 0 {
		if qVals, err := url.ParseQuery(raw[qIdx+1:]); err == nil {
			versionID = qVals.Get("versionId")
		}
		raw = raw[:qIdx]
	}
	raw = strings.TrimPrefix(raw, "/")
	slash := strings.IndexByte(raw, '/')
	if slash <= 0 || slash == len(raw)-1 {
		return "", "", "", false
	}
	b, err1 := url.PathUnescape(raw[:slash])
	k, err2 := url.PathUnescape(raw[slash+1:])
	if err1 != nil || err2 != nil || b == "" || k == "" {
		return "", "", "", false
	}
	return b, k, versionID, true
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

type byteRange struct {
	start int64
	end   int64
}

// parseByteRanges parses RFC 7233 single and multi-range headers:
// bytes=start-end, bytes=start-, bytes=-suffix, and comma-separated combinations.
func parseByteRanges(header string, size int64) ([]byteRange, bool) {
	if size <= 0 {
		return nil, false
	}
	if !strings.HasPrefix(header, "bytes=") {
		return nil, false
	}
	specList := strings.TrimSpace(strings.TrimPrefix(header, "bytes="))
	if specList == "" {
		return nil, false
	}
	parts := strings.Split(specList, ",")
	if len(parts) > 100 {
		return nil, false
	}
	ranges := make([]byteRange, 0, len(parts))
	for _, rawSpec := range parts {
		spec := strings.TrimSpace(rawSpec)
		if spec == "" {
			return nil, false
		}
		dash := strings.IndexByte(spec, '-')
		if dash < 0 {
			return nil, false
		}
		startStr := strings.TrimSpace(spec[:dash])
		endStr := strings.TrimSpace(spec[dash+1:])

		if startStr == "" {
			suffix, err := strconv.ParseInt(endStr, 10, 64)
			if err != nil || suffix <= 0 {
				return nil, false
			}
			if suffix >= size {
				ranges = append(ranges, byteRange{start: 0, end: size - 1})
			} else {
				ranges = append(ranges, byteRange{start: size - suffix, end: size - 1})
			}
			continue
		}

		s, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || s < 0 {
			return nil, false
		}
		var e int64
		if endStr == "" {
			e = size - 1
		} else {
			e, err = strconv.ParseInt(endStr, 10, 64)
			if err != nil || e < s {
				return nil, false
			}
		}
		if s >= size {
			continue
		}
		if e >= size {
			e = size - 1
		}
		ranges = append(ranges, byteRange{start: s, end: e})
	}
	if len(ranges) == 0 {
		return nil, false
	}
	return ranges, true
}

// parseByteRange parses RFC 7233 single byte ranges: bytes=start-end, bytes=start-, bytes=-suffix.
func parseByteRange(header string, size int64) (start, end int64, ok bool) {
	ranges, valid := parseByteRanges(header, size)
	if !valid || len(ranges) == 0 {
		return 0, 0, false
	}
	return ranges[0].start, ranges[0].end, true
}
