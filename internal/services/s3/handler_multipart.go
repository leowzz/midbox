package s3

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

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
