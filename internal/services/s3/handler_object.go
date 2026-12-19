package s3

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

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

	// MidBox dev mode enforces no authentication: ignore any Policy/X-Amz-Signature fields.
	_ = fileSize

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
	for k, v := range meta.Metadata {
		// Preserve lowercase x-amz-meta-* wire header names per AWS S3 spec (boto3/SDKs read key case verbatim).
		w.Header()["x-amz-meta-"+strings.ToLower(k)] = []string{v}
	}

	if headOnly {
		setChecksumHeaders(w.Header(), meta.Checksums)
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

	// Only include full-object checksum headers on complete 200 OK responses;
	// 206 Partial Content slices do not match full-object checksums (breaks botocore >=1.36 / boto3 >=1.45).
	setChecksumHeaders(w.Header(), meta.Checksums)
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
