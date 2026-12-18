package s3

import (
	"encoding/xml"
	"io"
	"net/http"
	"strconv"
	"strings"
)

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
