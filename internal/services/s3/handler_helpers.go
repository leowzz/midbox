package s3

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func extractUserMeta(h http.Header) map[string]string {
	var meta map[string]string
	for k, vals := range h {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-amz-meta-") && len(vals) > 0 {
			name := strings.TrimPrefix(lk, "x-amz-meta-")
			if name == "" {
				continue
			}
			if meta == nil {
				meta = make(map[string]string)
			}
			meta[name] = vals[0]
		}
	}
	return meta
}

func extractChecksumRequest(h http.Header) ChecksumRequest {
	req := ChecksumRequest{
		Algorithm:      firstNonEmpty(h.Get("X-Amz-Sdk-Checksum-Algorithm"), h.Get("X-Amz-Checksum-Algorithm")),
		ExpectedCRC32:  h.Get("X-Amz-Checksum-Crc32"),
		ExpectedCRC32C: h.Get("X-Amz-Checksum-Crc32c"),
		ExpectedSHA1:   h.Get("X-Amz-Checksum-Sha1"),
		ExpectedSHA256: h.Get("X-Amz-Checksum-Sha256"),
	}
	for _, trVal := range h.Values("X-Amz-Trailer") {
		for _, part := range strings.Split(trVal, ",") {
			if p := strings.TrimSpace(part); p != "" {
				req.TrailerHeaders = append(req.TrailerHeaders, p)
			}
		}
	}
	return req
}

func setChecksumHeaders(h http.Header, c *ObjectChecksums) {
	if c.isEmpty() {
		return
	}
	if c.CRC32 != "" {
		h.Set("x-amz-checksum-crc32", c.CRC32)
	}
	if c.CRC32C != "" {
		h.Set("x-amz-checksum-crc32c", c.CRC32C)
	}
	if c.SHA1 != "" {
		h.Set("x-amz-checksum-sha1", c.SHA1)
	}
	if c.SHA256 != "" {
		h.Set("x-amz-checksum-sha256", c.SHA256)
	}
}

func parseTaggingHeader(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, "&")
	tags := make(map[string]string, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		var kRaw, vRaw string
		if eq := strings.IndexByte(p, '='); eq >= 0 {
			kRaw, vRaw = p[:eq], p[eq+1:]
		} else {
			kRaw = p
		}
		k, err1 := url.QueryUnescape(kRaw)
		v, err2 := url.QueryUnescape(vRaw)
		if err1 != nil || err2 != nil || k == "" {
			return nil, errInvalidTag
		}
		if _, dup := tags[k]; dup {
			return nil, errInvalidTag
		}
		tags[k] = v
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	return tags, nil
}

func parseTaggingXML(body []byte) (map[string]string, error) {
	var doc xmlTagging
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	if len(doc.TagSet.Tags) == 0 {
		return nil, nil
	}
	tags := make(map[string]string, len(doc.TagSet.Tags))
	for _, t := range doc.TagSet.Tags {
		if t.Key == "" {
			return nil, errInvalidTag
		}
		if _, dup := tags[t.Key]; dup {
			return nil, errInvalidTag
		}
		tags[t.Key] = t.Value
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}
	return tags, nil
}

func isMultipartFormData(r *http.Request) bool {
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, "multipart/form-data")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func randomBoundary() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func parseCopySource(raw string) (bucket, key, versionID string, ok bool) {
	if qIdx := strings.IndexByte(raw, '?'); qIdx >= 0 {
		if qVals, err := url.ParseQuery(raw[qIdx+1:]); err == nil {
			versionID = qVals.Get("versionId")
		}
		raw = raw[:qIdx]
	}
	raw = strings.TrimPrefix(raw, "/")
	slash := strings.IndexByte(raw, '/')
	if slash <= 0 || slash == len(raw)-1 {
		return "", "", "", false
	}
	b, err1 := url.PathUnescape(raw[:slash])
	k, err2 := url.PathUnescape(raw[slash+1:])
	if err1 != nil || err2 != nil || b == "" || k == "" {
		return "", "", "", false
	}
	return b, k, versionID, true
}

func etagMatches(headerVal, etag string) bool {
	target := unquoteETag(etag)
	for _, token := range strings.Split(headerVal, ",") {
		t := strings.TrimSpace(token)
		if t == "*" {
			return true
		}
		t = strings.TrimPrefix(t, "W/")
		if unquoteETag(t) == target {
			return true
		}
	}
	return false
}

type byteRange struct {
	start int64
	end   int64
}

// parseByteRanges parses RFC 7233 single and multi-range headers:
// bytes=start-end, bytes=start-, bytes=-suffix, and comma-separated combinations.
func parseByteRanges(header string, size int64) ([]byteRange, bool) {
	if size <= 0 {
		return nil, false
	}
	if !strings.HasPrefix(header, "bytes=") {
		return nil, false
	}
	specList := strings.TrimSpace(strings.TrimPrefix(header, "bytes="))
	if specList == "" {
		return nil, false
	}
	parts := strings.Split(specList, ",")
	if len(parts) > 100 {
		return nil, false
	}
	ranges := make([]byteRange, 0, len(parts))
	for _, rawSpec := range parts {
		spec := strings.TrimSpace(rawSpec)
		if spec == "" {
			return nil, false
		}
		dash := strings.IndexByte(spec, '-')
		if dash < 0 {
			return nil, false
		}
		startStr := strings.TrimSpace(spec[:dash])
		endStr := strings.TrimSpace(spec[dash+1:])

		if startStr == "" {
			suffix, err := strconv.ParseInt(endStr, 10, 64)
			if err != nil || suffix <= 0 {
				return nil, false
			}
			if suffix >= size {
				ranges = append(ranges, byteRange{start: 0, end: size - 1})
			} else {
				ranges = append(ranges, byteRange{start: size - suffix, end: size - 1})
			}
			continue
		}

		s, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || s < 0 {
			return nil, false
		}
		var e int64
		if endStr == "" {
			e = size - 1
		} else {
			e, err = strconv.ParseInt(endStr, 10, 64)
			if err != nil || e < s {
				return nil, false
			}
		}
		if s >= size {
			continue
		}
		if e >= size {
			e = size - 1
		}
		ranges = append(ranges, byteRange{start: s, end: e})
	}
	if len(ranges) == 0 {
		return nil, false
	}
	return ranges, true
}

// parseByteRange parses RFC 7233 single byte ranges: bytes=start-end, bytes=start-, bytes=-suffix.
func parseByteRange(header string, size int64) (start, end int64, ok bool) {
	ranges, valid := parseByteRanges(header, size)
	if !valid || len(ranges) == 0 {
		return 0, 0, false
	}
	return ranges[0].start, ranges[0].end, true
}
