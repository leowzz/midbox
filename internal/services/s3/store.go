package s3

import (
	"bufio"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	VersioningUnconfigured = ""
	VersioningEnabled      = "Enabled"
	VersioningSuspended    = "Suspended"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

var (
	errBucketNotFound           = errors.New("bucket not found")
	errBucketAlreadyExists      = errors.New("bucket already exists")
	errBucketNotEmpty           = errors.New("bucket not empty")
	errInvalidBucketName        = errors.New("invalid bucket name")
	errKeyNotFound              = errors.New("object key not found")
	errVersionNotFound          = errors.New("object version not found")
	errInvalidKey               = errors.New("invalid object key")
	errNoSuchUpload             = errors.New("no such multipart upload")
	errInvalidPart              = errors.New("invalid multipart part")
	errInvalidPartOrder         = errors.New("invalid multipart part order")
	errNoSuchCORS               = errors.New("no such CORS configuration")
	errBadDigest                = errors.New("checksum mismatch")
	errInvalidChecksumAlgorithm = errors.New("invalid checksum algorithm")
	errInvalidTag               = errors.New("invalid object tag")
	errInvalidVersioningStatus  = errors.New("invalid versioning status")
)

type deleteMarkerError struct {
	VersionID string
	Explicit  bool
}

func (e *deleteMarkerError) Error() string {
	return "object is a delete marker"
}

var copyBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 64*1024)
		return &buf
	},
}

// ObjectChecksums holds base64-encoded S3 additional checksum values.
type ObjectChecksums struct {
	CRC32  string `json:"crc32,omitempty"`
	CRC32C string `json:"crc32c,omitempty"`
	SHA1   string `json:"sha1,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
}

func (c *ObjectChecksums) isEmpty() bool {
	return c == nil || (c.CRC32 == "" && c.CRC32C == "" && c.SHA1 == "" && c.SHA256 == "")
}

func (c *ObjectChecksums) clone() *ObjectChecksums {
	if c.isEmpty() {
		return nil
	}
	cp := *c
	return &cp
}

// ChecksumRequest specifies optional checksum algorithms to compute and/or verify on write.
type ChecksumRequest struct {
	Algorithm      string // CRC32, CRC32C, SHA1, SHA256
	ExpectedCRC32  string // base64
	ExpectedCRC32C string // base64
	ExpectedSHA1   string // base64
	ExpectedSHA256 string // base64
	TrailerHeaders []string
}

// PutObjectOptions holds optional parameters for PutObjectWithOptions.
type PutObjectOptions struct {
	ContentType    string
	Metadata       map[string]string
	Tags           map[string]string
	ExpectedSHA256 string // hex SHA256 from SigV4 x-amz-content-sha256
	Checksums      ChecksumRequest
}

// DeleteResult describes the outcome of DeleteObjectVersion.
type DeleteResult struct {
	Deleted      bool
	DeleteMarker bool
	VersionID    string
}

// ObjectMeta holds persisted metadata for a single S3 object or version.
type ObjectMeta struct {
	Key            string            `json:"key"`
	VersionID      string            `json:"version_id,omitempty"`
	IsDeleteMarker bool              `json:"is_delete_marker,omitempty"`
	Size           int64             `json:"size"`
	ETag           string            `json:"etag"`
	ContentType    string            `json:"content_type"`
	LastModified   time.Time         `json:"last_modified"`
	Metadata       map[string]string `json:"metadata,omitempty"`
	Tags           map[string]string `json:"tags,omitempty"`
	Checksums      *ObjectChecksums  `json:"checksums,omitempty"`
	StorageClass   string            `json:"storage_class"`
}

func (m *ObjectMeta) clone() ObjectMeta {
	cp := *m
	cp.Metadata = cloneStringMap(m.Metadata)
	cp.Tags = cloneStringMap(m.Tags)
	cp.Checksums = m.Checksums.clone()
	return cp
}

// BucketInfo summarizes a bucket for listing & console APIs.
type BucketInfo struct {
	Name        string    `json:"name"`
	CreatedAt   time.Time `json:"created_at"`
	ObjectCount int64     `json:"object_count"`
	TotalBytes  int64     `json:"total_bytes"`
	HasCORS     bool      `json:"has_cors"`
	Versioning  string    `json:"versioning,omitempty"`
}

type bucketRecord struct {
	Name       string    `json:"name"`
	CreatedAt  time.Time `json:"created_at"`
	CORSXML    string    `json:"cors_xml,omitempty"`
	Versioning string    `json:"versioning,omitempty"`
}

type journalEntry struct {
	Op        string            `json:"op"` // "put" | "del" | "put_version" | "del_version" | "set_tags"
	Obj       *ObjectMeta       `json:"obj,omitempty"`
	Key       string            `json:"key,omitempty"`
	VersionID string            `json:"version_id,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

type bucketState struct {
	mu           sync.RWMutex
	name         string
	createdAt    time.Time
	corsXML      string
	versioning   string
	deleted      bool
	objects      map[string]*ObjectMeta   // current live (non-DeleteMarker) latest version per key
	versions     map[string][]*ObjectMeta // all versions + delete markers per key, newest first
	versionCount int
	totalBytes   int64
	journalFile  *os.File
	journalOps   int
	blobDir      string
	journalPath  string
}

// MultipartPart describes a single uploaded part.
type MultipartPart struct {
	PartNumber   int              `json:"part_number"`
	ETag         string           `json:"etag"`
	Size         int64            `json:"size"`
	LastModified time.Time        `json:"last_modified"`
	Checksums    *ObjectChecksums `json:"checksums,omitempty"`
}

// MultipartUpload holds state for an in-progress multipart upload.
type MultipartUpload struct {
	UploadID          string                 `json:"upload_id"`
	Bucket            string                 `json:"bucket"`
	Key               string                 `json:"key"`
	ContentType       string                 `json:"content_type"`
	Metadata          map[string]string      `json:"metadata,omitempty"`
	Tags              map[string]string      `json:"tags,omitempty"`
	ChecksumAlgorithm string                 `json:"checksum_algorithm,omitempty"`
	InitiatedAt       time.Time              `json:"initiated_at"`
	Parts             map[int]*MultipartPart `json:"parts,omitempty"`
	completing        bool
}

// ListVersionsParams configures ListObjectVersions (?versions) queries.
type ListVersionsParams struct {
	Prefix          string
	Delimiter       string
	KeyMarker       string
	VersionIDMarker string
	MaxKeys         int
	MaxKeysSet      bool
}

// ListVersionsEntry represents a single version or delete marker in ListObjectVersions.
type ListVersionsEntry struct {
	ObjectMeta
	IsLatest bool
}

// ListVersionsResult holds paginated ListObjectVersions results.
type ListVersionsResult struct {
	Entries             []ListVersionsEntry
	CommonPrefixes      []string
	IsTruncated         bool
	NextKeyMarker       string
	NextVersionIDMarker string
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
	logger       *core.ServiceLogger

	mu        sync.RWMutex
	buckets   map[string]*bucketState
	multipart map[string]*MultipartUpload

	totalObjects atomic.Int64
	totalBytes   atomic.Int64
}

func openStore(dataDir string) (*Store, error) {
	return openStoreWithLogger(dataDir, nil)
}

func openStoreWithLogger(dataDir string, logger *core.ServiceLogger) (*Store, error) {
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
		logger:       logger,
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
	return st.versionBlobPath(bucket, key, "")
}

func (st *Store) versionBlobPath(bucket, key, versionID string) string {
	sum := sha256.Sum256([]byte(key))
	keyHash := hex.EncodeToString(sum[:])
	if isNullVersion(versionID) {
		return filepath.Join(st.blobsDir, bucket, keyHash)
	}
	return filepath.Join(st.blobsDir, bucket, keyHash+"__v_"+versionID)
}

func isNullVersion(v string) bool {
	return v == "" || v == "null"
}

func sameVersionID(a, b string) bool {
	if isNullVersion(a) && isNullVersion(b) {
		return true
	}
	return a == b
}

func generateVersionID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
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
			versioning:  rec.Versioning,
			objects:     make(map[string]*ObjectMeta),
			versions:    make(map[string][]*ObjectMeta),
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
		case "put", "put_version":
			if entry.Obj == nil {
				continue
			}
			objCopy := entry.Obj.clone()
			applyPutVersionInMem(bs, &objCopy)
		case "del":
			applyDeleteUnversionedInMem(bs, entry.Key)
		case "del_version":
			applyDeleteVersionInMem(bs, entry.Key, entry.VersionID)
		case "set_tags":
			if vers, ok := bs.versions[entry.Key]; ok {
				for _, v := range vers {
					if sameVersionID(v.VersionID, entry.VersionID) {
						v.Tags = cloneStringMap(entry.Tags)
						break
					}
				}
			}
		}
	}
	return scanner.Err()
}

func applyPutVersionInMem(bs *bucketState, obj *ObjectMeta) (objDelta int64, bytesDelta int64) {
	_, wasLive := bs.objects[obj.Key]
	vers := bs.versions[obj.Key]

	if isNullVersion(obj.VersionID) {
		// Overwrite any existing "null" version and move the new one to head.
		filtered := vers[:0]
		for _, existing := range vers {
			if isNullVersion(existing.VersionID) {
				if !existing.IsDeleteMarker {
					bs.totalBytes -= existing.Size
					bytesDelta -= existing.Size
				}
				bs.versionCount--
				continue
			}
			filtered = append(filtered, existing)
		}
		vers = append([]*ObjectMeta{obj}, filtered...)
	} else {
		// Replace in place if same VersionID already exists; otherwise prepend as newest.
		replaced := false
		for i, existing := range vers {
			if existing.VersionID == obj.VersionID {
				if !existing.IsDeleteMarker {
					bs.totalBytes -= existing.Size
					bytesDelta -= existing.Size
				}
				if !obj.IsDeleteMarker {
					bs.totalBytes += obj.Size
					bytesDelta += obj.Size
				}
				vers[i] = obj
				replaced = true
				break
			}
		}
		if !replaced {
			vers = append([]*ObjectMeta{obj}, vers...)
			bs.versionCount++
			if !obj.IsDeleteMarker {
				bs.totalBytes += obj.Size
				bytesDelta += obj.Size
			}
		}
		// Sync live map and return.
		bs.versions[obj.Key] = vers
		if len(vers) > 0 && !vers[0].IsDeleteMarker {
			bs.objects[obj.Key] = vers[0]
			if !wasLive {
				objDelta = 1
			}
		} else {
			delete(bs.objects, obj.Key)
			if wasLive {
				objDelta = -1
			}
		}
		return objDelta, bytesDelta
	}

	bs.versionCount++
	if !obj.IsDeleteMarker {
		bs.totalBytes += obj.Size
		bytesDelta += obj.Size
	}
	bs.versions[obj.Key] = vers
	if len(vers) > 0 && !vers[0].IsDeleteMarker {
		bs.objects[obj.Key] = vers[0]
		if !wasLive {
			objDelta = 1
		}
	} else {
		delete(bs.objects, obj.Key)
		if wasLive {
			objDelta = -1
		}
	}
	return objDelta, bytesDelta
}

func applyDeleteUnversionedInMem(bs *bucketState, key string) (existed bool, objDelta int64, bytesDelta int64) {
	_, wasLive := bs.objects[key]
	vers := bs.versions[key]
	if len(vers) == 0 {
		return false, 0, 0
	}
	filtered := vers[:0]
	for _, existing := range vers {
		if isNullVersion(existing.VersionID) {
			existed = true
			if !existing.IsDeleteMarker {
				bs.totalBytes -= existing.Size
				bytesDelta -= existing.Size
			}
			bs.versionCount--
			continue
		}
		filtered = append(filtered, existing)
	}
	if len(filtered) == 0 {
		delete(bs.versions, key)
		delete(bs.objects, key)
		if wasLive {
			objDelta = -1
		}
		return existed, objDelta, bytesDelta
	}
	bs.versions[key] = filtered
	if !filtered[0].IsDeleteMarker {
		bs.objects[key] = filtered[0]
		if !wasLive {
			objDelta = 1
		}
	} else {
		delete(bs.objects, key)
		if wasLive {
			objDelta = -1
		}
	}
	return existed, objDelta, bytesDelta
}

func applyDeleteVersionInMem(bs *bucketState, key, versionID string) (removed *ObjectMeta, objDelta int64, bytesDelta int64) {
	vers := bs.versions[key]
	if len(vers) == 0 {
		return nil, 0, 0
	}
	_, wasLive := bs.objects[key]
	idx := -1
	for i, v := range vers {
		if sameVersionID(v.VersionID, versionID) {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, 0, 0
	}
	removed = vers[idx]
	vers = append(vers[:idx], vers[idx+1:]...)
	bs.versionCount--
	if !removed.IsDeleteMarker {
		bs.totalBytes -= removed.Size
		bytesDelta -= removed.Size
	}
	if len(vers) == 0 {
		delete(bs.versions, key)
		delete(bs.objects, key)
		if wasLive {
			objDelta = -1
		}
		return removed, objDelta, bytesDelta
	}
	bs.versions[key] = vers
	if !vers[0].IsDeleteMarker {
		bs.objects[key] = vers[0]
		if !wasLive {
			objDelta = 1
		}
	} else {
		delete(bs.objects, key)
		if wasLive {
			objDelta = -1
		}
	}
	return removed, objDelta, bytesDelta
}

// persistBucketsLocked writes meta/buckets.json atomically. Caller must hold st.mu.
func (st *Store) persistBucketsLocked() error {
	records := make([]bucketRecord, 0, len(st.buckets))
	for _, b := range st.buckets {
		b.mu.RLock()
		records = append(records, bucketRecord{
			Name:       b.name,
			CreatedAt:  b.createdAt,
			CORSXML:    b.corsXML,
			Versioning: b.versioning,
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
	if _, exists := st.buckets[name]; exists {
		st.mu.Unlock()
		return errBucketAlreadyExists
	}
	bDir := filepath.Join(st.blobsDir, name)
	if err := os.MkdirAll(bDir, 0o755); err != nil {
		st.mu.Unlock()
		return err
	}
	jPath := st.bucketJournalPath(name)
	jf, err := os.OpenFile(jPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		st.mu.Unlock()
		return err
	}
	st.buckets[name] = &bucketState{
		name:        name,
		createdAt:   time.Now().UTC(),
		objects:     make(map[string]*ObjectMeta),
		versions:    make(map[string][]*ObjectMeta),
		blobDir:     bDir,
		journalPath: jPath,
		journalFile: jf,
	}
	err = st.persistBucketsLocked()
	st.mu.Unlock()
	if err != nil {
		return err
	}
	st.logger.Info("bucket.created", fmt.Sprintf("S3 bucket %q created", name), map[string]any{
		"bucket": name,
	})
	return nil
}

func (st *Store) DeleteBucket(name string, force bool) error {
	st.mu.Lock()
	bs, ok := st.buckets[name]
	if !ok {
		st.mu.Unlock()
		return errBucketNotFound
	}
	bs.mu.Lock()
	if (len(bs.objects) > 0 || len(bs.versions) > 0) && !force {
		bs.mu.Unlock()
		st.mu.Unlock()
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
	bs.versions = make(map[string][]*ObjectMeta)
	bs.versionCount = 0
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
	err := st.persistBucketsLocked()
	st.mu.Unlock()
	if err != nil {
		return err
	}
	st.logger.Info("bucket.deleted", fmt.Sprintf("S3 bucket %q deleted", name), map[string]any{
		"bucket": name,
		"force":  force,
	})
	return nil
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
			Versioning:  b.versioning,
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

func (st *Store) GetBucketVersioning(bucket string) (string, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return "", err
	}
	bs.mu.RLock()
	status := bs.versioning
	bs.mu.RUnlock()
	return status, nil
}

func (st *Store) PutBucketVersioning(bucket, status string) error {
	if status != VersioningEnabled && status != VersioningSuspended {
		return errInvalidVersioningStatus
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	bs, ok := st.buckets[bucket]
	if !ok {
		return errBucketNotFound
	}
	bs.mu.Lock()
	bs.versioning = status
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

func validateTags(tags map[string]string) error {
	if len(tags) > 10 {
		return errInvalidTag
	}
	for k, v := range tags {
		if k == "" || len(k) > 128 || len(v) > 256 {
			return errInvalidTag
		}
	}
	return nil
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
	threshold := bs.versionCount*2 + 512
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
	writtenOps := 0
	var writtenBytes int64
	for _, vers := range bs.versions {
		// Write oldest-to-newest so replay prepends back into exact newest-first order.
		for i := len(vers) - 1; i >= 0; i-- {
			line, err := json.Marshal(journalEntry{Op: "put_version", Obj: vers[i]})
			if err != nil {
				continue
			}
			n, _ := bw.Write(line)
			writtenBytes += int64(n)
			if err := bw.WriteByte('\n'); err == nil {
				writtenBytes++
			}
			writtenOps++
		}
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
	renameErr := os.Rename(tmpPath, bs.journalPath)
	if renameErr != nil {
		_ = os.Remove(tmpPath)
	}
	jf, err := os.OpenFile(bs.journalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err == nil {
		bs.journalFile = jf
		if renameErr == nil {
			bs.journalOps = writtenOps
		}
	}
	if renameErr == nil && err == nil {
		st.logger.Info("meta.compacted", fmt.Sprintf("S3 bucket %q metadata journal compacted", bs.name), map[string]any{
			"bucket":  bs.name,
			"entries": writtenOps,
			"bytes":   writtenBytes,
		})
	}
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

// GetObjectTagging returns the tag set for an object (or specific version).
func (st *Store) GetObjectTagging(bucket, key, versionID string) (map[string]string, string, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return nil, "", err
	}
	bs.mu.RLock()
	meta, lookupErr := lookupVersionLocked(bs, key, versionID)
	if lookupErr != nil {
		bs.mu.RUnlock()
		return nil, "", lookupErr
	}
	tags := cloneStringMap(meta.Tags)
	verID := meta.VersionID
	bs.mu.RUnlock()
	return tags, verID, nil
}

// PutObjectTagging replaces all tags on an object (or specific version) and persists to the bucket journal.
func (st *Store) PutObjectTagging(bucket, key, versionID string, tags map[string]string) (string, error) {
	if err := validateTags(tags); err != nil {
		return "", err
	}
	bs, err := st.getBucket(bucket)
	if err != nil {
		return "", err
	}
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if bs.deleted {
		return "", errBucketNotFound
	}
	meta, lookupErr := lookupVersionLocked(bs, key, versionID)
	if lookupErr != nil {
		return "", lookupErr
	}
	meta.Tags = cloneStringMap(tags)
	st.appendJournalLocked(bs, journalEntry{
		Op:        "set_tags",
		Key:       key,
		VersionID: meta.VersionID,
		Tags:      cloneStringMap(tags),
	})
	return meta.VersionID, nil
}

// DeleteObjectTagging removes all tags from an object (or specific version).
func (st *Store) DeleteObjectTagging(bucket, key, versionID string) (string, error) {
	return st.PutObjectTagging(bucket, key, versionID, nil)
}

// ListObjectVersions lists all object versions and delete markers in a bucket.
func (st *Store) ListObjectVersions(bucket string, p ListVersionsParams) (ListVersionsResult, error) {
	bs, err := st.getBucket(bucket)
	if err != nil {
		return ListVersionsResult{}, err
	}
	maxKeys := p.MaxKeys
	if !p.MaxKeysSet && maxKeys <= 0 {
		maxKeys = 1000
	}
	if maxKeys < 0 {
		maxKeys = 0
	}
	if maxKeys == 0 {
		return ListVersionsResult{IsTruncated: false}, nil
	}

	bs.mu.RLock()
	keys := make([]string, 0, len(bs.versions))
	for k := range bs.versions {
		if p.Prefix != "" && !strings.HasPrefix(k, p.Prefix) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var res ListVersionsResult
	seenPrefixes := make(map[string]struct{})
	totalEntries := 0
	lastKey := ""
	lastVerID := ""

outer:
	for _, k := range keys {
		if p.Delimiter != "" {
			rest := k[len(p.Prefix):]
			if idx := strings.Index(rest, p.Delimiter); idx >= 0 {
				commonPrefix := p.Prefix + rest[:idx+len(p.Delimiter)]
				if p.KeyMarker != "" && commonPrefix <= p.KeyMarker {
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
				lastKey = commonPrefix
				lastVerID = ""
				totalEntries++
				continue
			}
		}

		if p.KeyMarker != "" {
			if k < p.KeyMarker {
				continue
			}
			if k == p.KeyMarker && p.VersionIDMarker == "" {
				continue
			}
		}
		vers := bs.versions[k]
		pastVersionMarker := p.KeyMarker == "" || k != p.KeyMarker || p.VersionIDMarker == ""
		for idx, v := range vers {
			verID := v.VersionID
			if verID == "" {
				verID = "null"
			}
			if !pastVersionMarker {
				if sameVersionID(verID, p.VersionIDMarker) {
					pastVersionMarker = true
				}
				continue
			}
			if totalEntries >= maxKeys {
				res.IsTruncated = true
				break outer
			}
			cp := v.clone()
			cp.VersionID = verID
			res.Entries = append(res.Entries, ListVersionsEntry{
				ObjectMeta: cp,
				IsLatest:   idx == 0,
			})
			lastKey = k
			lastVerID = verID
			totalEntries++
		}
	}
	bs.mu.RUnlock()

	if res.IsTruncated {
		res.NextKeyMarker = lastKey
		res.NextVersionIDMarker = lastVerID
	}
	return res, nil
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
