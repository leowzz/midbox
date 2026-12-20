package s3

import (
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

type trailerReader interface {
	Trailers() http.Header
}

type streamingChecksums struct {
	req               ChecksumRequest
	expectedHexSHA256 string

	wantCRC32  bool
	wantCRC32C bool
	wantSHA1   bool
	wantSHA256 bool

	crc32H  hash.Hash
	crc32cH hash.Hash
	sha1H   hash.Hash
	sha256H hash.Hash
}

func normalizeChecksumAlgorithm(alg string) (string, error) {
	if alg == "" {
		return "", nil
	}
	upper := strings.ToUpper(strings.TrimSpace(alg))
	switch upper {
	case "CRC32", "CRC32C", "SHA1", "SHA256":
		return upper, nil
	default:
		return "", errInvalidChecksumAlgorithm
	}
}

func newStreamingChecksums(req ChecksumRequest, expectedHexSHA256 string) (*streamingChecksums, error) {
	alg, err := normalizeChecksumAlgorithm(req.Algorithm)
	if err != nil {
		return nil, err
	}
	req.Algorithm = alg
	sc := &streamingChecksums{
		req:               req,
		expectedHexSHA256: expectedHexSHA256,
	}

	if alg == "CRC32" || req.ExpectedCRC32 != "" {
		sc.wantCRC32 = true
	}
	if alg == "CRC32C" || req.ExpectedCRC32C != "" {
		sc.wantCRC32C = true
	}
	if alg == "SHA1" || req.ExpectedSHA1 != "" {
		sc.wantSHA1 = true
	}
	if alg == "SHA256" || req.ExpectedSHA256 != "" {
		sc.wantSHA256 = true
	}

	for _, tr := range req.TrailerHeaders {
		switch strings.ToLower(strings.TrimSpace(tr)) {
		case "x-amz-checksum-crc32":
			sc.wantCRC32 = true
		case "x-amz-checksum-crc32c":
			sc.wantCRC32C = true
		case "x-amz-checksum-sha1":
			sc.wantSHA1 = true
		case "x-amz-checksum-sha256":
			sc.wantSHA256 = true
		}
	}

	if sc.wantCRC32 {
		sc.crc32H = crc32.NewIEEE()
	}
	if sc.wantCRC32C {
		sc.crc32cH = crc32.New(crc32cTable)
	}
	if sc.wantSHA1 {
		sc.sha1H = sha1.New()
	}
	if sc.wantSHA256 || expectedHexSHA256 != "" {
		sc.sha256H = sha256.New()
	}
	return sc, nil
}

func (sc *streamingChecksums) multiWriter(base ...io.Writer) io.Writer {
	writers := make([]io.Writer, 0, len(base)+4)
	writers = append(writers, base...)
	if sc.crc32H != nil {
		writers = append(writers, sc.crc32H)
	}
	if sc.crc32cH != nil {
		writers = append(writers, sc.crc32cH)
	}
	if sc.sha1H != nil {
		writers = append(writers, sc.sha1H)
	}
	if sc.sha256H != nil {
		writers = append(writers, sc.sha256H)
	}
	if len(writers) == 1 {
		return writers[0]
	}
	return io.MultiWriter(writers...)
}

func (sc *streamingChecksums) verify(r io.Reader) (*ObjectChecksums, error) {
	if sc.expectedHexSHA256 != "" && sc.sha256H != nil {
		actualHex := hex.EncodeToString(sc.sha256H.Sum(nil))
		if !strings.EqualFold(actualHex, sc.expectedHexSHA256) {
			return nil, errPayloadHashMismatch
		}
	}

	expCRC32 := strings.TrimSpace(sc.req.ExpectedCRC32)
	expCRC32C := strings.TrimSpace(sc.req.ExpectedCRC32C)
	expSHA1 := strings.TrimSpace(sc.req.ExpectedSHA1)
	expSHA256 := strings.TrimSpace(sc.req.ExpectedSHA256)

	if tr, ok := r.(trailerReader); ok {
		th := tr.Trailers()
		if expCRC32 == "" {
			expCRC32 = strings.TrimSpace(th.Get("X-Amz-Checksum-Crc32"))
		}
		if expCRC32C == "" {
			expCRC32C = strings.TrimSpace(th.Get("X-Amz-Checksum-Crc32c"))
		}
		if expSHA1 == "" {
			expSHA1 = strings.TrimSpace(th.Get("X-Amz-Checksum-Sha1"))
		}
		if expSHA256 == "" {
			expSHA256 = strings.TrimSpace(th.Get("X-Amz-Checksum-Sha256"))
		}
	}

	var out ObjectChecksums
	if sc.wantCRC32 && sc.crc32H != nil {
		actual := base64.StdEncoding.EncodeToString(sc.crc32H.Sum(nil))
		if expCRC32 != "" && actual != expCRC32 {
			return nil, errBadDigest
		}
		out.CRC32 = actual
	}
	if sc.wantCRC32C && sc.crc32cH != nil {
		actual := base64.StdEncoding.EncodeToString(sc.crc32cH.Sum(nil))
		if expCRC32C != "" && actual != expCRC32C {
			return nil, errBadDigest
		}
		out.CRC32C = actual
	}
	if sc.wantSHA1 && sc.sha1H != nil {
		actual := base64.StdEncoding.EncodeToString(sc.sha1H.Sum(nil))
		if expSHA1 != "" && actual != expSHA1 {
			return nil, errBadDigest
		}
		out.SHA1 = actual
	}
	if sc.wantSHA256 && sc.sha256H != nil {
		actual := base64.StdEncoding.EncodeToString(sc.sha256H.Sum(nil))
		if expSHA256 != "" && actual != expSHA256 {
			return nil, errBadDigest
		}
		out.SHA256 = actual
	}

	if out.isEmpty() {
		return nil, nil
	}
	return &out, nil
}

// PutObject streams r directly to a temp blob file while computing MD5 (and optional SHA256 verification),
// then atomically renames into blobs/<bucket>/<sha256(key)> and records metadata.
func (st *Store) PutObject(bucket, key, contentType string, userMeta map[string]string, r io.Reader, expectedSHA256 string) (ObjectMeta, error) {
	return st.PutObjectWithOptions(bucket, key, PutObjectOptions{
		ContentType:    contentType,
		Metadata:       userMeta,
		ExpectedSHA256: expectedSHA256,
	}, r)
}

// PutObjectWithOptions streams r to disk with optional checksums, tags, metadata, and versioning.
func (st *Store) PutObjectWithOptions(bucket, key string, opts PutObjectOptions, r io.Reader) (ObjectMeta, error) {
	if key == "" {
		return ObjectMeta{}, errInvalidKey
	}
	if err := validateTags(opts.Tags); err != nil {
		return ObjectMeta{}, err
	}
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, err
	}
	contentType := opts.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	sc, err := newStreamingChecksums(opts.Checksums, opts.ExpectedSHA256)
	if err != nil {
		return ObjectMeta{}, err
	}

	tmpFile, err := os.CreateTemp(bs.blobDir, ".tmp-*")
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("create temp blob: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	md5Hash := md5.New()
	mw := sc.multiWriter(tmpFile, md5Hash)

	bufPtr := copyBufPool.Get().(*[]byte)
	written, copyErr := io.CopyBuffer(mw, r, *bufPtr)
	copyBufPool.Put(bufPtr)
	if copyErr != nil {
		return ObjectMeta{}, copyErr
	}
	if err := tmpFile.Sync(); err != nil {
		return ObjectMeta{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return ObjectMeta{}, err
	}

	checksums, err := sc.verify(r)
	if err != nil {
		return ObjectMeta{}, err
	}

	etag := hex.EncodeToString(md5Hash.Sum(nil))
	meta := ObjectMeta{
		Key:          key,
		Size:         written,
		ETag:         etag,
		ContentType:  contentType,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
		Metadata:     cloneStringMap(opts.Metadata),
		Tags:         cloneStringMap(opts.Tags),
		Checksums:    checksums,
		StorageClass: "STANDARD",
	}

	bs.mu.Lock()
	// Re-check bucket wasn't deleted concurrently.
	if bs.deleted {
		bs.mu.Unlock()
		return ObjectMeta{}, errBucketNotFound
	}
	if bs.versioning == VersioningEnabled {
		meta.VersionID = generateVersionID()
	}
	finalPath := st.versionBlobPath(bucket, key, meta.VersionID)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		bs.mu.Unlock()
		return ObjectMeta{}, err
	}
	_ = fsutil.SyncDir(bs.blobDir)
	cleanupTmp = false

	st.recordPutLocked(bs, &meta)
	bs.mu.Unlock()

	return meta.clone(), nil
}

// recordPutLocked updates bucket memory map, global counters, and appends to bucket journal.
// Caller must hold bs.mu.Lock().
func (st *Store) recordPutLocked(bs *bucketState, meta *ObjectMeta) {
	stored := meta.clone()
	objDelta, bytesDelta := applyPutVersionInMem(bs, &stored)
	if objDelta != 0 {
		st.totalObjects.Add(objDelta)
	}
	if bytesDelta != 0 {
		st.totalBytes.Add(bytesDelta)
	}
	op := "put_version"
	if isNullVersion(stored.VersionID) && !stored.IsDeleteMarker && len(bs.versions[stored.Key]) == 1 {
		op = "put"
	}
	st.appendJournalLocked(bs, journalEntry{Op: op, Obj: &stored})
}

func lookupVersionLocked(bs *bucketState, key, versionID string) (*ObjectMeta, error) {
	if versionID == "" {
		if meta, ok := bs.objects[key]; ok {
			return meta, nil
		}
		if vers := bs.versions[key]; len(vers) > 0 && vers[0].IsDeleteMarker {
			return nil, &deleteMarkerError{VersionID: vers[0].VersionID, Explicit: false}
		}
		return nil, errKeyNotFound
	}
	for _, v := range bs.versions[key] {
		if sameVersionID(v.VersionID, versionID) {
			if v.IsDeleteMarker {
				return nil, &deleteMarkerError{VersionID: v.VersionID, Explicit: true}
			}
			return v, nil
		}
	}
	return nil, errVersionNotFound
}

// OpenObject returns object metadata and an open *os.File positioned at offset 0 for zero-buffering streaming.
func (st *Store) OpenObject(bucket, key string) (ObjectMeta, *os.File, error) {
	return st.OpenObjectVersion(bucket, key, "")
}

// OpenObjectVersion opens either the latest object (versionID == "") or a specific version.
func (st *Store) OpenObjectVersion(bucket, key, versionID string) (ObjectMeta, *os.File, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, nil, err
	}
	bs.mu.RLock()
	meta, lookupErr := lookupVersionLocked(bs, key, versionID)
	if lookupErr != nil {
		bs.mu.RUnlock()
		return ObjectMeta{}, nil, lookupErr
	}
	cp := meta.clone()
	f, openErr := os.Open(st.versionBlobPath(bucket, key, cp.VersionID))
	bs.mu.RUnlock()
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			return ObjectMeta{}, nil, errKeyNotFound
		}
		return ObjectMeta{}, nil, openErr
	}
	return cp, f, nil
}

// HeadObject returns metadata without opening the blob file.
func (st *Store) HeadObject(bucket, key string) (ObjectMeta, error) {
	return st.HeadObjectVersion(bucket, key, "")
}

// HeadObjectVersion returns metadata for the latest object or a specific version.
func (st *Store) HeadObjectVersion(bucket, key, versionID string) (ObjectMeta, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, err
	}
	bs.mu.RLock()
	meta, lookupErr := lookupVersionLocked(bs, key, versionID)
	if lookupErr != nil {
		bs.mu.RUnlock()
		return ObjectMeta{}, lookupErr
	}
	cp := meta.clone()
	bs.mu.RUnlock()
	return cp, nil
}

// DeleteObject removes an object if present (or inserts a DeleteMarker if bucket versioning is enabled).
func (st *Store) DeleteObject(bucket, key string) (bool, error) {
	res, err := st.DeleteObjectVersion(bucket, key, "")
	return res.Deleted, err
}

// DeleteObjectVersion deletes an object or specific version according to bucket versioning state.
func (st *Store) DeleteObjectVersion(bucket, key, versionID string) (DeleteResult, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return DeleteResult{}, err
	}
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if bs.deleted {
		return DeleteResult{}, errBucketNotFound
	}

	// Explicit versionId deletion: permanently remove that specific version or delete marker.
	if versionID != "" {
		removed, objDelta, bytesDelta := applyDeleteVersionInMem(bs, key, versionID)
		if removed == nil {
			return DeleteResult{Deleted: false, VersionID: versionID}, nil
		}
		if objDelta != 0 {
			st.totalObjects.Add(objDelta)
		}
		if bytesDelta != 0 {
			st.totalBytes.Add(bytesDelta)
		}
		if !removed.IsDeleteMarker {
			_ = os.Remove(st.versionBlobPath(bucket, key, removed.VersionID))
		}
		st.appendJournalLocked(bs, journalEntry{
			Op:        "del_version",
			Key:       key,
			VersionID: removed.VersionID,
		})
		resVerID := removed.VersionID
		if resVerID == "" {
			resVerID = "null"
		}
		return DeleteResult{
			Deleted:      true,
			DeleteMarker: removed.IsDeleteMarker,
			VersionID:    resVerID,
		}, nil
	}

	// No versionId specified: behavior depends on bucket versioning status.
	switch bs.versioning {
	case VersioningEnabled:
		dm := ObjectMeta{
			Key:            key,
			VersionID:      generateVersionID(),
			IsDeleteMarker: true,
			LastModified:   time.Now().UTC().Truncate(time.Millisecond),
		}
		st.recordPutLocked(bs, &dm)
		return DeleteResult{
			Deleted:      true,
			DeleteMarker: true,
			VersionID:    dm.VersionID,
		}, nil

	case VersioningSuspended:
		// If there was a previous "null" non-delete-marker object, remove its blob file.
		for _, v := range bs.versions[key] {
			if isNullVersion(v.VersionID) && !v.IsDeleteMarker {
				_ = os.Remove(st.versionBlobPath(bucket, key, ""))
				break
			}
		}
		dm := ObjectMeta{
			Key:            key,
			VersionID:      "null",
			IsDeleteMarker: true,
			LastModified:   time.Now().UTC().Truncate(time.Millisecond),
		}
		st.recordPutLocked(bs, &dm)
		return DeleteResult{
			Deleted:      true,
			DeleteMarker: true,
			VersionID:    "null",
		}, nil

	default:
		// Unversioned bucket: permanently remove unversioned object.
		existed, objDelta, bytesDelta := applyDeleteUnversionedInMem(bs, key)
		if !existed {
			return DeleteResult{Deleted: false}, nil
		}
		if objDelta != 0 {
			st.totalObjects.Add(objDelta)
		}
		if bytesDelta != 0 {
			st.totalBytes.Add(bytesDelta)
		}
		_ = os.Remove(st.versionBlobPath(bucket, key, ""))
		st.appendJournalLocked(bs, journalEntry{Op: "del", Key: key})
		return DeleteResult{Deleted: true}, nil
	}
}

// CopyObject copies an object streamingly from srcBucket/srcKey to dstBucket/dstKey.
func (st *Store) CopyObject(srcBucket, srcKey, dstBucket, dstKey string, replaceMeta bool, contentType string, userMeta map[string]string) (ObjectMeta, error) {
	return st.CopyObjectWithOptions(srcBucket, srcKey, "", dstBucket, dstKey, replaceMeta, contentType, userMeta, false, nil, ChecksumRequest{})
}

// CopyObjectWithOptions copies an object (optionally from a specific source versionId) with metadata/tag directives and checksums.
func (st *Store) CopyObjectWithOptions(
	srcBucket, srcKey, srcVersionID, dstBucket, dstKey string,
	replaceMeta bool, contentType string, userMeta map[string]string,
	replaceTags bool, tags map[string]string,
	checksumReq ChecksumRequest,
) (ObjectMeta, error) {
	srcMeta, srcFile, err := st.OpenObjectVersion(srcBucket, srcKey, srcVersionID)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer srcFile.Close()

	ct := srcMeta.ContentType
	metaMap := srcMeta.Metadata
	if replaceMeta {
		if contentType != "" {
			ct = contentType
		} else {
			ct = "application/octet-stream"
		}
		metaMap = userMeta
	}
	tagMap := srcMeta.Tags
	if replaceTags {
		tagMap = tags
	}
	// If no explicit checksum requested on copy, preserve source checksums if present by verifying/recomputing.
	if checksumReq.Algorithm == "" &&
		checksumReq.ExpectedCRC32 == "" &&
		checksumReq.ExpectedCRC32C == "" &&
		checksumReq.ExpectedSHA1 == "" &&
		checksumReq.ExpectedSHA256 == "" &&
		srcMeta.Checksums != nil {
		checksumReq.ExpectedCRC32 = srcMeta.Checksums.CRC32
		checksumReq.ExpectedCRC32C = srcMeta.Checksums.CRC32C
		checksumReq.ExpectedSHA1 = srcMeta.Checksums.SHA1
		checksumReq.ExpectedSHA256 = srcMeta.Checksums.SHA256
	}
	return st.PutObjectWithOptions(dstBucket, dstKey, PutObjectOptions{
		ContentType: ct,
		Metadata:    metaMap,
		Tags:        tagMap,
		Checksums:   checksumReq,
	}, srcFile)
}
