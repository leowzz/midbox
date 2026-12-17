package s3

import (
	"bufio"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errBucketNotFound      = errors.New("bucket not found")
	errBucketAlreadyExists = errors.New("bucket already exists")
	errBucketNotEmpty      = errors.New("bucket not empty")
	errInvalidBucketName   = errors.New("invalid bucket name")
	errKeyNotFound         = errors.New("object key not found")
	errInvalidKey          = errors.New("invalid object key")
	errNoSuchUpload        = errors.New("no such multipart upload")
	errInvalidPart         = errors.New("invalid multipart part")
	errInvalidPartOrder    = errors.New("invalid multipart part order")
	errNoSuchCORS          = errors.New("no such CORS configuration")
)

var copyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 64*1024)
		return &buf
	},
}

// ObjectMeta holds persisted metadata for a single S3 object.
type ObjectMeta struct {
	Key          string            `json:"key"`
	Size         int64             `json:"size"`
	ETag         string            `json:"etag"`
	ContentType  string            `json:"content_type"`
	LastModified time.Time         `json:"last_modified"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	StorageClass string            `json:"storage_class"`
}

func (m *ObjectMeta) clone() ObjectMeta {
	cp := *m
	if len(m.Metadata) > 0 {
		cp.Metadata = make(map[string]string, len(m.Metadata))
		for k, v := range m.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// BucketInfo summarizes a bucket for listing & console APIs.
type BucketInfo struct {
	Name        string    `json:"name"`
	CreatedAt   time.Time `json:"created_at"`
	ObjectCount int64     `json:"object_count"`
	TotalBytes  int64     `json:"total_bytes"`
	HasCORS     bool      `json:"has_cors"`
}

type bucketRecord struct {
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
	CORSXML   string    `json:"cors_xml,omitempty"`
}

type journalEntry struct {
	Op  string      `json:"op"` // "put" | "del"
	Obj *ObjectMeta `json:"obj,omitempty"`
	Key string      `json:"key,omitempty"`
}

type bucketState struct {
	mu          sync.RWMutex
	name        string
	createdAt   time.Time
	corsXML     string
	deleted     bool
	objects     map[string]*ObjectMeta
	totalBytes  int64
	journalFile *os.File
	journalOps  int
	blobDir     string
	journalPath string
}

// MultipartPart describes a single uploaded part.
type MultipartPart struct {
	PartNumber   int       `json:"part_number"`
	ETag         string    `json:"etag"`
	Size         int64     `json:"size"`
	LastModified time.Time `json:"last_modified"`
}

// MultipartUpload holds state for an in-progress multipart upload.
type MultipartUpload struct {
	UploadID    string                 `json:"upload_id"`
	Bucket      string                 `json:"bucket"`
	Key         string                 `json:"key"`
	ContentType string                 `json:"content_type"`
	Metadata    map[string]string      `json:"metadata,omitempty"`
	InitiatedAt time.Time              `json:"initiated_at"`
	Parts       map[int]*MultipartPart `json:"parts,omitempty"`
	completing  bool
}

// ListObjectsParams configures ListObjects v1/v2 queries.
type ListObjectsParams struct {
	Prefix            string
	Delimiter         string
	Marker            string
	StartAfter        string
	ContinuationToken string
	MaxKeys           int
	MaxKeysSet        bool
}

// ListObjectsResult holds paginated S3 list results.
type ListObjectsResult struct {
	Objects               []ObjectMeta
	CommonPrefixes        []string
	IsTruncated           bool
	NextMarker            string
	NextContinuationToken string
}

// CompletePartInput represents one requested part in CompleteMultipartUpload.
type CompletePartInput struct {
	PartNumber int
	ETag       string
}

// Store implements the streaming filesystem blob + persistent metadata index storage engine.
type Store struct {
	rootDir      string
	blobsDir     string
	metaDir      string
	multipartDir string

	mu        sync.RWMutex
	buckets   map[string]*bucketState
	multipart map[string]*MultipartUpload

	totalObjects atomic.Int64
	totalBytes   atomic.Int64
}

func openStore(dataDir string) (*Store, error) {
	if dataDir == "" {
		return nil, fmt.Errorf("data dir required")
	}
	blobsDir := filepath.Join(dataDir, "blobs")
	metaDir := filepath.Join(dataDir, "meta")
	multipartDir := filepath.Join(dataDir, "multipart")

	for _, dir := range []string{blobsDir, metaDir, multipartDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir %s: %w", dir, err)
		}
	}

	st := &Store{
		rootDir:      dataDir,
		blobsDir:     blobsDir,
		metaDir:      metaDir,
		multipartDir: multipartDir,
		buckets:      make(map[string]*bucketState),
		multipart:    make(map[string]*MultipartUpload),
	}

	if err := st.loadBuckets(); err != nil {
		return nil, err
	}
	if err := st.loadMultipartUploads(); err != nil {
		return nil, err
	}
	return st, nil
}

func (st *Store) Close() error {
	st.mu.Lock()
	defer st.mu.Unlock()
	var firstErr error
	for _, b := range st.buckets {
		b.mu.Lock()
		if b.journalFile != nil {
			if err := b.journalFile.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			b.journalFile = nil
		}
		b.mu.Unlock()
	}
	return firstErr
}

func (st *Store) Stats() (buckets int, objects int64, bytes int64, uploads int) {
	st.mu.RLock()
	buckets = len(st.buckets)
	uploads = len(st.multipart)
	st.mu.RUnlock()
	return buckets, st.totalObjects.Load(), st.totalBytes.Load(), uploads
}

func (st *Store) bucketsMetaPath() string {
	return filepath.Join(st.metaDir, "buckets.json")
}

func (st *Store) bucketJournalPath(bucket string) string {
	return filepath.Join(st.metaDir, "bucket-"+bucket+".jsonl")
}

func (st *Store) blobPath(bucket, key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(st.blobsDir, bucket, hex.EncodeToString(sum[:]))
}

func (st *Store) loadBuckets() error {
	raw, err := os.ReadFile(st.bucketsMetaPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read buckets metadata: %w", err)
	}
	var records []bucketRecord
	if err := json.Unmarshal(raw, &records); err != nil {
		return fmt.Errorf("parse buckets metadata: %w", err)
	}
	for _, rec := range records {
		bDir := filepath.Join(st.blobsDir, rec.Name)
		_ = os.MkdirAll(bDir, 0o755)
		bs := &bucketState{
			name:        rec.Name,
			createdAt:   rec.CreatedAt,
			corsXML:     rec.CORSXML,
			objects:     make(map[string]*ObjectMeta),
			blobDir:     bDir,
			journalPath: st.bucketJournalPath(rec.Name),
		}
		if err := st.replayBucketJournal(bs); err != nil {
			return err
		}
		jf, err := os.OpenFile(bs.journalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return fmt.Errorf("open journal %s: %w", bs.journalPath, err)
		}
		bs.journalFile = jf
		st.buckets[rec.Name] = bs
		st.totalObjects.Add(int64(len(bs.objects)))
		st.totalBytes.Add(bs.totalBytes)
	}
	return nil
}

func (st *Store) replayBucketJournal(bs *bucketState) error {
	f, err := os.Open(bs.journalPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open journal %s: %w", bs.journalPath, err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry journalEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			// Skip truncated trailing line after an unclean crash.
			continue
		}
		bs.journalOps++
		switch entry.Op {
		case "put":
			if entry.Obj == nil {
				continue
			}
			if prev, ok := bs.objects[entry.Obj.Key]; ok {
				bs.totalBytes -= prev.Size
			}
			objCopy := entry.Obj.clone()
			bs.objects[objCopy.Key] = &objCopy
			bs.totalBytes += objCopy.Size
		case "del":
			if prev, ok := bs.objects[entry.Key]; ok {
				bs.totalBytes -= prev.Size
				delete(bs.objects, entry.Key)
			}
		}
	}
	return scanner.Err()
}

// persistBucketsLocked writes meta/buckets.json atomically. Caller must hold st.mu.
func (st *Store) persistBucketsLocked() error {
	records := make([]bucketRecord, 0, len(st.buckets))
	for _, b := range st.buckets {
		b.mu.RLock()
		records = append(records, bucketRecord{
			Name:      b.name,
			CreatedAt: b.createdAt,
			CORSXML:   b.corsXML,
		})
		b.mu.RUnlock()
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Name < records[j].Name })
	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(st.bucketsMetaPath(), data)
}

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

// validateBucketName enforces standard S3 bucket naming rules.
func validateBucketName(name string) bool {
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	if net.ParseIP(name) != nil {
		return false
	}
	if strings.Contains(name, "..") || strings.Contains(name, ".-") || strings.Contains(name, "-.") {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 || i == len(name)-1 {
			if !isLower && !isDigit {
				return false
			}
		} else {
			if !isLower && !isDigit && c != '-' && c != '.' {
				return false
			}
		}
	}
	return true
}

func (st *Store) CreateBucket(name string) error {
	if !validateBucketName(name) {
		return errInvalidBucketName
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, exists := st.buckets[name]; exists {
		return errBucketAlreadyExists
	}
	bDir := filepath.Join(st.blobsDir, name)
	if err := os.MkdirAll(bDir, 0o755); err != nil {
		return err
	}
	jPath := st.bucketJournalPath(name)
	jf, err := os.OpenFile(jPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	st.buckets[name] = &bucketState{
		name:        name,
		createdAt:   time.Now().UTC(),
		objects:     make(map[string]*ObjectMeta),
		blobDir:     bDir,
		journalPath: jPath,
		journalFile: jf,
	}
	return st.persistBucketsLocked()
}

func (st *Store) DeleteBucket(name string, force bool) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	bs, ok := st.buckets[name]
	if !ok {
		return errBucketNotFound
	}
	bs.mu.Lock()
	if len(bs.objects) > 0 && !force {
		bs.mu.Unlock()
		return errBucketNotEmpty
	}
	objCount := int64(len(bs.objects))
	objBytes := bs.totalBytes
	bs.deleted = true
	if bs.journalFile != nil {
		_ = bs.journalFile.Close()
		bs.journalFile = nil
	}
	bs.objects = make(map[string]*ObjectMeta)
	bs.totalBytes = 0
	bs.mu.Unlock()

	delete(st.buckets, name)
	st.totalObjects.Add(-objCount)
	st.totalBytes.Add(-objBytes)

	// Clean up any pending multipart uploads belonging to this bucket.
	for id, up := range st.multipart {
		if up.Bucket == name {
			delete(st.multipart, id)
			_ = os.RemoveAll(filepath.Join(st.multipartDir, id))
		}
	}

	_ = os.RemoveAll(bs.blobDir)
	_ = os.Remove(bs.journalPath)
	return st.persistBucketsLocked()
}

func (st *Store) BucketExists(name string) bool {
	st.mu.RLock()
	_, ok := st.buckets[name]
	st.mu.RUnlock()
	return ok
}

func (st *Store) ListBuckets() []BucketInfo {
	st.mu.RLock()
	list := make([]BucketInfo, 0, len(st.buckets))
	for _, b := range st.buckets {
		b.mu.RLock()
		list = append(list, BucketInfo{
			Name:        b.name,
			CreatedAt:   b.createdAt,
			ObjectCount: int64(len(b.objects)),
			TotalBytes:  b.totalBytes,
			HasCORS:     b.corsXML != "",
		})
		b.mu.RUnlock()
	}
	st.mu.RUnlock()
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

func (st *Store) GetBucketCORS(bucket string) (string, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return "", err
	}
	bs.mu.RLock()
	cors := bs.corsXML
	bs.mu.RUnlock()
	if cors == "" {
		return "", errNoSuchCORS
	}
	return cors, nil
}

func (st *Store) PutBucketCORS(bucket, corsXML string) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	bs, ok := st.buckets[bucket]
	if !ok {
		return errBucketNotFound
	}
	bs.mu.Lock()
	bs.corsXML = corsXML
	bs.mu.Unlock()
	return st.persistBucketsLocked()
}

func (st *Store) DeleteBucketCORS(bucket string) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	bs, ok := st.buckets[bucket]
	if !ok {
		return errBucketNotFound
	}
	bs.mu.Lock()
	bs.corsXML = ""
	bs.mu.Unlock()
	return st.persistBucketsLocked()
}

func (st *Store) getBucket(name string) (*bucketState, error) {
	st.mu.RLock()
	bs, ok := st.buckets[name]
	st.mu.RUnlock()
	if !ok {
		return nil, errBucketNotFound
	}
	return bs, nil
}

// PutObject streams r directly to a temp blob file while computing MD5 (and optional SHA256 verification),
// then atomically renames into blobs/<bucket>/<sha256(key)> and records metadata.
func (st *Store) PutObject(bucket, key, contentType string, userMeta map[string]string, r io.Reader, expectedSHA256 string) (ObjectMeta, error) {
	if key == "" {
		return ObjectMeta{}, errInvalidKey
	}
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, err
	}
	if contentType == "" {
		contentType = "application/octet-stream"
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
	var shaHash hash.Hash
	var mw io.Writer
	if expectedSHA256 != "" {
		shaHash = sha256.New()
		mw = io.MultiWriter(tmpFile, md5Hash, shaHash)
	} else {
		mw = io.MultiWriter(tmpFile, md5Hash)
	}

	bufPtr := copyBufPool.Get().(*[]byte)
	written, copyErr := io.CopyBuffer(mw, r, *bufPtr)
	copyBufPool.Put(bufPtr)
	if copyErr != nil {
		return ObjectMeta{}, copyErr
	}
	if err := tmpFile.Close(); err != nil {
		return ObjectMeta{}, err
	}

	if shaHash != nil {
		actualSHA := hex.EncodeToString(shaHash.Sum(nil))
		if !strings.EqualFold(actualSHA, expectedSHA256) {
			return ObjectMeta{}, errPayloadHashMismatch
		}
	}

	etag := hex.EncodeToString(md5Hash.Sum(nil))
	finalPath := st.blobPath(bucket, key)

	meta := ObjectMeta{
		Key:          key,
		Size:         written,
		ETag:         etag,
		ContentType:  contentType,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
		Metadata:     cloneStringMap(userMeta),
		StorageClass: "STANDARD",
	}

	bs.mu.Lock()
	// Re-check bucket wasn't deleted concurrently.
	if bs.deleted {
		bs.mu.Unlock()
		return ObjectMeta{}, errBucketNotFound
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		bs.mu.Unlock()
		return ObjectMeta{}, err
	}
	cleanupTmp = false

	st.recordPutLocked(bs, &meta)
	bs.mu.Unlock()

	return meta.clone(), nil
}

// recordPutLocked updates bucket memory map, global counters, and appends to bucket journal.
// Caller must hold bs.mu.Lock().
func (st *Store) recordPutLocked(bs *bucketState, meta *ObjectMeta) {
	if prev, existed := bs.objects[meta.Key]; existed {
		delta := meta.Size - prev.Size
		bs.totalBytes += delta
		st.totalBytes.Add(delta)
	} else {
		bs.totalBytes += meta.Size
		st.totalBytes.Add(meta.Size)
		st.totalObjects.Add(1)
	}
	stored := meta.clone()
	bs.objects[meta.Key] = &stored
	st.appendJournalLocked(bs, journalEntry{Op: "put", Obj: &stored})
}

func (st *Store) appendJournalLocked(bs *bucketState, entry journalEntry) {
	if bs.journalFile == nil {
		return
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return
	}
	data = append(data, '\n')
	_, _ = bs.journalFile.Write(data)
	bs.journalOps++

	// Periodically compact journal so restarts remain fast and disk overhead stays tiny.
	threshold := len(bs.objects)*2 + 512
	if bs.journalOps > threshold {
		st.compactJournalLocked(bs)
	}
}

func (st *Store) compactJournalLocked(bs *bucketState) {
	tmpPath := bs.journalPath + ".compact"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return
	}
	bw := bufio.NewWriterSize(f, 32*1024)
	for _, obj := range bs.objects {
		line, err := json.Marshal(journalEntry{Op: "put", Obj: obj})
		if err != nil {
			continue
		}
		_, _ = bw.Write(line)
		_ = bw.WriteByte('\n')
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return
	}
	if bs.journalFile != nil {
		_ = bs.journalFile.Close()
		bs.journalFile = nil
	}
	if err := os.Rename(tmpPath, bs.journalPath); err != nil {
		_ = os.Remove(tmpPath)
	}
	jf, err := os.OpenFile(bs.journalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err == nil {
		bs.journalFile = jf
		bs.journalOps = len(bs.objects)
	}
}

// OpenObject returns object metadata and an open *os.File positioned at offset 0 for zero-buffering streaming.
func (st *Store) OpenObject(bucket, key string) (ObjectMeta, *os.File, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, nil, err
	}
	bs.mu.RLock()
	meta, ok := bs.objects[key]
	if !ok {
		bs.mu.RUnlock()
		return ObjectMeta{}, nil, errKeyNotFound
	}
	cp := meta.clone()
	f, openErr := os.Open(st.blobPath(bucket, key))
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
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ObjectMeta{}, err
	}
	bs.mu.RLock()
	meta, ok := bs.objects[key]
	if !ok {
		bs.mu.RUnlock()
		return ObjectMeta{}, errKeyNotFound
	}
	cp := meta.clone()
	bs.mu.RUnlock()
	return cp, nil
}

// DeleteObject removes an object if present. Idempotent if key doesn't exist (matches S3).
func (st *Store) DeleteObject(bucket, key string) (bool, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return false, err
	}
	bs.mu.Lock()
	prev, ok := bs.objects[key]
	if !ok {
		bs.mu.Unlock()
		return false, nil
	}
	delete(bs.objects, key)
	bs.totalBytes -= prev.Size
	st.totalBytes.Add(-prev.Size)
	st.totalObjects.Add(-1)
	_ = os.Remove(st.blobPath(bucket, key))
	st.appendJournalLocked(bs, journalEntry{Op: "del", Key: key})
	bs.mu.Unlock()
	return true, nil
}

// CopyObject copies an object streamingly from srcBucket/srcKey to dstBucket/dstKey.
func (st *Store) CopyObject(srcBucket, srcKey, dstBucket, dstKey string, replaceMeta bool, contentType string, userMeta map[string]string) (ObjectMeta, error) {
	srcMeta, srcFile, err := st.OpenObject(srcBucket, srcKey)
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
	return st.PutObject(dstBucket, dstKey, ct, metaMap, srcFile, "")
}

// ListObjects supports both ListObjects v1 (marker) and v2 (continuation-token / start-after)
// with prefix, delimiter (CommonPrefixes), and max-keys pagination.
func (st *Store) ListObjects(bucket string, p ListObjectsParams) (ListObjectsResult, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ListObjectsResult{}, err
	}
	maxKeys := p.MaxKeys
	if !p.MaxKeysSet && maxKeys <= 0 {
		maxKeys = 1000
	}
	if maxKeys < 0 {
		maxKeys = 0
	}
	if maxKeys == 0 {
		return ListObjectsResult{IsTruncated: false}, nil
	}

	afterKey := p.Marker
	if p.ContinuationToken != "" {
		if decoded, err := base64.StdEncoding.DecodeString(p.ContinuationToken); err == nil {
			afterKey = string(decoded)
		} else {
			afterKey = p.ContinuationToken
		}
	} else if p.StartAfter != "" {
		afterKey = p.StartAfter
	}

	bs.mu.RLock()
	keys := make([]string, 0, len(bs.objects))
	for k := range bs.objects {
		if p.Prefix != "" && !strings.HasPrefix(k, p.Prefix) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var res ListObjectsResult
	seenPrefixes := make(map[string]struct{})
	lastEmitted := ""
	totalEntries := 0

	for _, k := range keys {
		// Apply delimiter grouping first so pagination boundary is consistent with S3.
		if p.Delimiter != "" {
			rest := k[len(p.Prefix):]
			if idx := strings.Index(rest, p.Delimiter); idx >= 0 {
				commonPrefix := p.Prefix + rest[:idx+len(p.Delimiter)]
				if afterKey != "" && commonPrefix <= afterKey {
					continue
				}
				if _, dup := seenPrefixes[commonPrefix]; dup {
					continue
				}
				if totalEntries >= maxKeys {
					res.IsTruncated = true
					break
				}
				seenPrefixes[commonPrefix] = struct{}{}
				res.CommonPrefixes = append(res.CommonPrefixes, commonPrefix)
				lastEmitted = commonPrefix
				totalEntries++
				continue
			}
		}

		if afterKey != "" && k <= afterKey {
			continue
		}
		if totalEntries >= maxKeys {
			res.IsTruncated = true
			break
		}
		res.Objects = append(res.Objects, bs.objects[k].clone())
		lastEmitted = k
		totalEntries++
	}
	bs.mu.RUnlock()

	if res.IsTruncated && lastEmitted != "" {
		res.NextMarker = lastEmitted
		res.NextContinuationToken = base64.StdEncoding.EncodeToString([]byte(lastEmitted))
	}
	return res, nil
}

// CreateMultipartUpload initiates a new multipart upload session.
func (st *Store) CreateMultipartUpload(bucket, key, contentType string, userMeta map[string]string) (*MultipartUpload, error) {
	if key == "" {
		return nil, errInvalidKey
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	idBytes := make([]byte, 16)
	_, _ = rand.Read(idBytes)
	uploadID := hex.EncodeToString(idBytes)

	up := &MultipartUpload{
		UploadID:    uploadID,
		Bucket:      bucket,
		Key:         key,
		ContentType: contentType,
		Metadata:    cloneStringMap(userMeta),
		InitiatedAt: time.Now().UTC().Truncate(time.Millisecond),
		Parts:       make(map[int]*MultipartPart),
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
	if partNumber < 1 || partNumber > 10000 {
		return MultipartPart{}, errInvalidPart
	}
	st.mu.RLock()
	up, ok := st.multipart[uploadID]
	valid := ok && up.Bucket == bucket && up.Key == key && !up.completing
	st.mu.RUnlock()
	if !valid {
		return MultipartPart{}, errNoSuchUpload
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
	var shaHash hash.Hash
	var mw io.Writer
	if expectedSHA256 != "" {
		shaHash = sha256.New()
		mw = io.MultiWriter(tmpFile, md5Hash, shaHash)
	} else {
		mw = io.MultiWriter(tmpFile, md5Hash)
	}

	bufPtr := copyBufPool.Get().(*[]byte)
	written, copyErr := io.CopyBuffer(mw, r, *bufPtr)
	copyBufPool.Put(bufPtr)
	if copyErr != nil {
		return MultipartPart{}, copyErr
	}
	if err := tmpFile.Close(); err != nil {
		return MultipartPart{}, err
	}
	if shaHash != nil {
		actualSHA := hex.EncodeToString(shaHash.Sum(nil))
		if !strings.EqualFold(actualSHA, expectedSHA256) {
			return MultipartPart{}, errPayloadHashMismatch
		}
	}

	part := MultipartPart{
		PartNumber:   partNumber,
		ETag:         hex.EncodeToString(md5Hash.Sum(nil)),
		Size:         written,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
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
	cleanupTmp = false
	cur.Parts[partNumber] = &part
	_ = st.saveMultipartMeta(cur)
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
		n, copyErr := io.CopyBuffer(tmpFile, pf, *bufPtr)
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
	if err := tmpFile.Close(); err != nil {
		return ObjectMeta{}, err
	}

	compositeETag := fmt.Sprintf("%s-%d", hex.EncodeToString(compositeMD5.Sum(nil)), len(orderedParts))
	finalPath := st.blobPath(bucket, key)
	meta := ObjectMeta{
		Key:          key,
		Size:         totalSize,
		ETag:         compositeETag,
		ContentType:  contentType,
		LastModified: time.Now().UTC().Truncate(time.Millisecond),
		Metadata:     userMeta,
		StorageClass: "STANDARD",
	}

	bs.mu.Lock()
	if bs.deleted {
		bs.mu.Unlock()
		return ObjectMeta{}, errBucketNotFound
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		bs.mu.Unlock()
		return ObjectMeta{}, err
	}
	cleanupTmp = false
	st.recordPutLocked(bs, &meta)
	bs.mu.Unlock()

	committed = true
	st.mu.Lock()
	delete(st.multipart, uploadID)
	st.mu.Unlock()
	_ = os.RemoveAll(partDir)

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

func atomicWriteFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".atomic-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, path)
}

func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	cp := make(map[string]string, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return cp
}
