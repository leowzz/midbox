package s3

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/leo/midbox/internal/fsutil"
)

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
		fsutil.RemoveStaleTempFiles(bDir, []string{".tmp-", ".mp-tmp-", ".post-tmp-"}, nil)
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
	f, err := os.OpenFile(bs.journalPath, os.O_RDWR, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open journal %s: %w", bs.journalPath, err)
	}
	defer f.Close()

	fi, _ := f.Stat()
	var origSize int64
	if fi != nil {
		origSize = fi.Size()
	}

	reader := bufio.NewReaderSize(f, 64*1024)
	var validOffset int64
	tornTail := false
	for {
		rawLine, rerr := reader.ReadBytes('\n')
		if len(rawLine) > 0 {
			trimmed := strings.TrimSpace(string(rawLine))
			if trimmed == "" {
				validOffset += int64(len(rawLine))
			} else {
				var entry journalEntry
				if uerr := json.Unmarshal([]byte(trimmed), &entry); uerr != nil {
					if errors.Is(rerr, io.EOF) {
						tornTail = true
						break
					}
					validOffset += int64(len(rawLine))
				} else {
					validOffset += int64(len(rawLine))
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
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return rerr
		}
	}
	if tornTail && validOffset < origSize {
		if err := f.Truncate(validOffset); err == nil {
			_ = f.Sync()
		}
	}
	return nil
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

func (st *Store) appendJournalLocked(bs *bucketState, entry journalEntry) {
	if bs.journalFile == nil {
		return
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return
	}
	data = append(data, '\n')
	if _, err := bs.journalFile.Write(data); err == nil {
		_ = bs.journalFile.Sync()
	}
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
	if err := f.Sync(); err != nil {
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
	} else {
		_ = fsutil.SyncDir(st.metaDir)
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
