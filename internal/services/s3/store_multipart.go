package s3

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

func (st *Store) loadMultipartUploads() error {
	entries, err := os.ReadDir(st.multipartDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, de := range entries {
		if !de.IsDir() {
			continue
		}
		metaPath := filepath.Join(st.multipartDir, de.Name(), "meta.json")
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			continue
		}
		var up MultipartUpload
		if err := json.Unmarshal(raw, &up); err != nil {
			continue
		}
		if up.Parts == nil {
			up.Parts = make(map[int]*MultipartPart)
		}
		if _, ok := st.buckets[up.Bucket]; !ok {
			continue
		}
		st.multipart[up.UploadID] = &up
	}
	return nil
}

func (st *Store) saveMultipartMeta(up *MultipartUpload) error {
	dir := filepath.Join(st.multipartDir, up.UploadID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(up)
	if err != nil {
		return err
	}
	return atomicWriteFile(filepath.Join(dir, "meta.json"), raw)
}

// CreateMultipartUpload initiates a new multipart upload session.
func (st *Store) CreateMultipartUpload(bucket, key, contentType string, userMeta map[string]string) (*MultipartUpload, error) {
	return st.CreateMultipartUploadWithOptions(bucket, key, contentType, userMeta, nil, "")
}

// CreateMultipartUploadWithOptions initiates a multipart upload with optional tags and checksum algorithm.
func (st *Store) CreateMultipartUploadWithOptions(bucket, key, contentType string, userMeta, tags map[string]string, checksumAlg string) (*MultipartUpload, error) {
	if key == "" {
		return nil, errInvalidKey
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	alg, err := normalizeChecksumAlgorithm(checksumAlg)
	if err != nil {
		return nil, err
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	idBytes := make([]byte, 16)
	_, _ = rand.Read(idBytes)
	uploadID := hex.EncodeToString(idBytes)

	up := &MultipartUpload{
		UploadID:          uploadID,
		Bucket:            bucket,
		Key:               key,
		ContentType:       contentType,
		Metadata:          cloneStringMap(userMeta),
		Tags:              cloneStringMap(tags),
		ChecksumAlgorithm: alg,
		InitiatedAt:       time.Now().UTC().Truncate(time.Millisecond),
		Parts:             make(map[int]*MultipartPart),
	}

	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.buckets[bucket]; !ok {
		return nil, errBucketNotFound
	}
	if err := st.saveMultipartMeta(up); err != nil {
		return nil, err
	}
	st.multipart[uploadID] = up
	return up, nil
}

// UploadPart streams a single multipart part to disk under multipart/<uploadId>/part-NNNNN.
func (st *Store) UploadPart(bucket, key, uploadID string, partNumber int, r io.Reader, expectedSHA256 string) (MultipartPart, error) {
	return st.UploadPartWithChecksums(bucket, key, uploadID, partNumber, r, expectedSHA256, ChecksumRequest{})
}

// UploadPartWithChecksums streams a single multipart part to disk while computing/verifying optional checksums.
func (st *Store) UploadPartWithChecksums(bucket, key, uploadID string, partNumber int, r io.Reader, expectedSHA256 string, checksumReq ChecksumRequest) (MultipartPart, error) {
	if partNumber < 1 || partNumber > 10000 {
		return MultipartPart{}, errInvalidPart
	}
	st.mu.RLock()
	up, ok := st.multipart[uploadID]
	valid := ok && up.Bucket == bucket && up.Key == key && !up.completing
	var upAlg string
	if valid {
		upAlg = up.ChecksumAlgorithm
	}
	st.mu.RUnlock()
	if !valid {
		return MultipartPart{}, errNoSuchUpload
	}
	if checksumReq.Algorithm == "" && upAlg != "" {
		checksumReq.Algorithm = upAlg
	}

	sc, err := newStreamingChecksums(checksumReq, expectedSHA256)
	if err != nil {
		return MultipartPart{}, err
	}

	partDir := filepath.Join(st.multipartDir, uploadID)
	tmpFile, err := os.CreateTemp(partDir, ".part-tmp-*")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return MultipartPart{}, errNoSuchUpload
		}
		return MultipartPart{}, err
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
		return MultipartPart{}, copyErr
	}
	if err := tmpFile.Sync(); err != nil {
		return MultipartPart{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return MultipartPart{}, err
	}
	checksums, err := sc.verify(r)
	if err != nil {
		return MultipartPart{}, err
	}

	part := MultipartPart{
		PartNumber:   partNumber,
		ETag:         hex.EncodeToString(md5Hash.Sum(nil)),
		Size:         written,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
		Checksums:    checksums,
	}

	partPath := filepath.Join(partDir, fmt.Sprintf("part-%05d", partNumber))
	st.mu.Lock()
	cur, stillExists := st.multipart[uploadID]
	if !stillExists || cur.Bucket != bucket || cur.Key != key || cur.completing {
		st.mu.Unlock()
		return MultipartPart{}, errNoSuchUpload
	}
	if err := os.Rename(tmpPath, partPath); err != nil {
		st.mu.Unlock()
		return MultipartPart{}, err
	}
	_ = fsutil.SyncDir(partDir)
	cleanupTmp = false
	cur.Parts[partNumber] = &part
	if err := st.saveMultipartMeta(cur); err != nil {
		st.mu.Unlock()
		return MultipartPart{}, err
	}
	st.mu.Unlock()
	return part, nil
}

// CompleteMultipartUpload streams staged parts sequentially into the final blob and computes real S3 composite ETag.
func (st *Store) CompleteMultipartUpload(bucket, key, uploadID string, reqParts []CompletePartInput) (ObjectMeta, error) {
	if len(reqParts) == 0 {
		return ObjectMeta{}, errInvalidPart
	}
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, err
	}

	st.mu.Lock()
	up, ok := st.multipart[uploadID]
	if !ok || up.Bucket != bucket || up.Key != key || up.completing {
		st.mu.Unlock()
		return ObjectMeta{}, errNoSuchUpload
	}
	// Verify part order and existence while taking snapshot of part descriptors.
	prevNum := 0
	orderedParts := make([]MultipartPart, 0, len(reqParts))
	for _, rp := range reqParts {
		if rp.PartNumber <= prevNum {
			st.mu.Unlock()
			return ObjectMeta{}, errInvalidPartOrder
		}
		prevNum = rp.PartNumber
		stored, exists := up.Parts[rp.PartNumber]
		if !exists {
			st.mu.Unlock()
			return ObjectMeta{}, errInvalidPart
		}
		if rp.ETag != "" && !strings.EqualFold(unquoteETag(rp.ETag), unquoteETag(stored.ETag)) {
			st.mu.Unlock()
			return ObjectMeta{}, errInvalidPart
		}
		orderedParts = append(orderedParts, *stored)
	}
	up.completing = true
	contentType := up.ContentType
	userMeta := cloneStringMap(up.Metadata)
	tags := cloneStringMap(up.Tags)
	checksumAlg := up.ChecksumAlgorithm
	st.mu.Unlock()

	committed := false
	defer func() {
		if !committed {
			st.mu.Lock()
			if cur, exists := st.multipart[uploadID]; exists {
				cur.completing = false
			}
			st.mu.Unlock()
		}
	}()

	tmpFile, err := os.CreateTemp(bs.blobDir, ".mp-tmp-*")
	if err != nil {
		return ObjectMeta{}, err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	sc, err := newStreamingChecksums(ChecksumRequest{Algorithm: checksumAlg}, "")
	if err != nil {
		return ObjectMeta{}, err
	}
	dstWriter := sc.multiWriter(tmpFile)

	compositeMD5 := md5.New()
	var totalSize int64
	bufPtr := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufPtr)

	partDir := filepath.Join(st.multipartDir, uploadID)
	for _, p := range orderedParts {
		partPath := filepath.Join(partDir, fmt.Sprintf("part-%05d", p.PartNumber))
		pf, err := os.Open(partPath)
		if err != nil {
			return ObjectMeta{}, errInvalidPart
		}
		n, copyErr := io.CopyBuffer(dstWriter, pf, *bufPtr)
		_ = pf.Close()
		if copyErr != nil {
			return ObjectMeta{}, copyErr
		}
		totalSize += n
		rawMD5, err := hex.DecodeString(unquoteETag(p.ETag))
		if err != nil {
			return ObjectMeta{}, errInvalidPart
		}
		_, _ = compositeMD5.Write(rawMD5)
	}
	if err := tmpFile.Sync(); err != nil {
		return ObjectMeta{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return ObjectMeta{}, err
	}
	checksums, err := sc.verify(nil)
	if err != nil {
		return ObjectMeta{}, err
	}

	compositeETag := fmt.Sprintf("%s-%d", hex.EncodeToString(compositeMD5.Sum(nil)), len(orderedParts))
	meta := ObjectMeta{
		Key:          key,
		Size:         totalSize,
		ETag:         compositeETag,
		ContentType:  contentType,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
		Metadata:     userMeta,
		Tags:         tags,
		Checksums:    checksums,
		StorageClass: "STANDARD",
	}

	bs.mu.Lock()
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

	committed = true
	st.mu.Lock()
	delete(st.multipart, uploadID)
	st.mu.Unlock()
	_ = os.RemoveAll(partDir)

	st.logger.Info("multipart.completed", fmt.Sprintf("S3 multipart upload completed for %s/%s", bucket, key), map[string]any{
		"bucket":     bucket,
		"key":        key,
		"parts":      len(orderedParts),
		"size_bytes": totalSize,
	})

	return meta.clone(), nil
}

func (st *Store) AbortMultipartUpload(bucket, key, uploadID string) error {
	st.mu.Lock()
	up, ok := st.multipart[uploadID]
	if !ok || up.Bucket != bucket || up.Key != key || up.completing {
		st.mu.Unlock()
		return errNoSuchUpload
	}
	delete(st.multipart, uploadID)
	st.mu.Unlock()
	_ = os.RemoveAll(filepath.Join(st.multipartDir, uploadID))
	st.logger.Info("multipart.aborted", fmt.Sprintf("S3 multipart upload aborted for %s/%s", bucket, key), map[string]any{
		"bucket":    bucket,
		"key":       key,
		"upload_id": uploadID,
	})
	return nil
}

func (st *Store) ListParts(bucket, key, uploadID string, marker, maxParts int) ([]MultipartPart, bool, int, error) {
	if maxParts <= 0 {
		maxParts = 1000
	}
	st.mu.RLock()
	up, ok := st.multipart[uploadID]
	if !ok || up.Bucket != bucket || up.Key != key {
		st.mu.RUnlock()
		return nil, false, 0, errNoSuchUpload
	}
	all := make([]MultipartPart, 0, len(up.Parts))
	for _, p := range up.Parts {
		if p.PartNumber > marker {
			all = append(all, *p)
		}
	}
	st.mu.RUnlock()

	sort.Slice(all, func(i, j int) bool { return all[i].PartNumber < all[j].PartNumber })
	isTrunc := false
	nextMarker := 0
	if len(all) > maxParts {
		isTrunc = true
		all = all[:maxParts]
		nextMarker = all[len(all)-1].PartNumber
	}
	return all, isTrunc, nextMarker, nil
}

func (st *Store) ListMultipartUploads(bucket, prefix string, maxUploads int) ([]MultipartUpload, bool, error) {
	if !st.BucketExists(bucket) {
		return nil, false, errBucketNotFound
	}
	if maxUploads <= 0 {
		maxUploads = 1000
	}
	st.mu.RLock()
	var list []MultipartUpload
	for _, up := range st.multipart {
		if up.Bucket != bucket {
			continue
		}
		if prefix != "" && !strings.HasPrefix(up.Key, prefix) {
			continue
		}
		list = append(list, MultipartUpload{
			UploadID:    up.UploadID,
			Bucket:      up.Bucket,
			Key:         up.Key,
			ContentType: up.ContentType,
			InitiatedAt: up.InitiatedAt,
		})
	}
	st.mu.RUnlock()

	sort.Slice(list, func(i, j int) bool {
		if list[i].Key == list[j].Key {
			return list[i].UploadID < list[j].UploadID
		}
		return list[i].Key < list[j].Key
	})
	isTrunc := false
	if len(list) > maxUploads {
		isTrunc = true
		list = list[:maxUploads]
	}
	return list, isTrunc, nil
}

func (st *Store) createPostTempFile(bucket string) (*os.File, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return nil, err
	}
	return os.CreateTemp(bs.blobDir, ".post-tmp-*")
}
