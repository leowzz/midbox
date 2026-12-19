package s3

import (
	"encoding/xml"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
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
	// MidBox dev mode enforces no authentication: any Authorization header,
	// SigV4/SigV2 signature, presigned query, or anonymous request is accepted.
	expectedSHA256 := ""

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
		if sub, unsupported := unsupportedBucketSubresource(q); unsupported {
			s.errorCount.Add(1)
			writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Unsupported bucket sub-resource: ?"+sub, r.URL.Path, reqID)
			return
		}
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

var unsupportedBucketSubresources = []string{
	"lifecycle",
	"policy",
	"policyStatus",
	"acl",
	"encryption",
	"notification",
	"replication",
	"object-lock",
	"logging",
	"website",
	"accelerate",
	"requestPayment",
	"publicAccessBlock",
	"ownershipControls",
	"tagging",
	"analytics",
	"metrics",
	"inventory",
	"intelligent-tiering",
}

func unsupportedBucketSubresource(q url.Values) (string, bool) {
	for _, name := range unsupportedBucketSubresources {
		if q.Has(name) {
			return name, true
		}
	}
	return "", false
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
