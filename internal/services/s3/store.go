package s3

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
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
