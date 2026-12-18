package s3

import (
	"encoding/base64"
	"sort"
	"strings"
)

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
