package otlp

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"unique"
)

func internStr(s string) string {
	if s == "" {
		return ""
	}
	return unique.Make(s).Value()
}

// resourceEntry holds a reference-counted immutable ResourceAttributes map shared
// across spans, metrics, and logs.
type resourceEntry struct {
	key      string
	attrs    map[string]any
	refCount int
}

type resourceInterner struct {
	byKey map[string]*resourceEntry
}

func (r *resourceInterner) intern(attrs map[string]any, keyBuf *[]byte) *resourceEntry {
	if len(attrs) == 0 {
		return nil
	}
	if r.byKey == nil {
		r.byKey = make(map[string]*resourceEntry)
	}
	*keyBuf = appendCanonicalAttrs((*keyBuf)[:0], attrs)
	if e, ok := r.byKey[string(*keyBuf)]; ok {
		e.refCount++
		return e
	}
	key := string(*keyBuf)
	e := &resourceEntry{
		key:      key,
		attrs:    freezeAttrs(attrs),
		refCount: 1,
	}
	r.byKey[key] = e
	return e
}

func (r *resourceInterner) release(e *resourceEntry) {
	if e == nil {
		return
	}
	e.refCount--
	if e.refCount <= 0 {
		delete(r.byKey, e.key)
	}
}

func (r *resourceInterner) len() int {
	return len(r.byKey)
}

// metricHistogram holds optional histogram-specific fields for a metricPoint.
// Gauge and sum data points leave hist == nil (zero extra heap allocation).
type metricHistogram struct {
	count          uint64
	sum            float64
	bucketCounts   []uint64
	explicitBounds []float64
}

// metricSeriesMeta holds immutable metadata shared by all points belonging to one
// metric series. All fields except refCount are immutable after creation so background
// WAL compaction goroutines can read them safely without holding Store.mu.
// seriesPoint is a compact 24-byte value struct stored in each metricSeriesMeta's
// per-series ringQueue, avoiding repeated meta pointers and enabling O(limit) tail reads.
type seriesPoint struct {
	hist         *metricHistogram // nil for gauge/sum
	timeUnixNano int64
	value        float64
}

type metricSeriesMeta struct {
	ID                 uint32
	Key                string
	Name               string
	Description        string
	Unit               string
	Type               string
	Service            string
	ScopeName          string
	MidboxProject      string
	MidboxService      string
	AttrSignature      string
	Attributes         map[string]any
	ResourceAttributes map[string]any
	resEntry           *resourceEntry
	refCount           int

	points     ringQueue[seriesPoint]
	lastTs     int64
	outOfOrder bool
}

// metricPoint is a compact 32-byte value struct stored directly in ringBuf[metricPoint]
// for global FIFO eviction, avoiding per-point heap allocations and attribute maps.
type metricPoint struct {
	meta         *metricSeriesMeta
	hist         *metricHistogram // nil for gauge/sum
	timeUnixNano int64
	value        float64
}

func (pt metricPoint) toRecord() MetricRecord {
	m := pt.meta
	rec := MetricRecord{
		Name:               m.Name,
		Description:        m.Description,
		Unit:               m.Unit,
		Type:               m.Type,
		Service:            m.Service,
		ScopeName:          m.ScopeName,
		TimeUnixNano:       pt.timeUnixNano,
		Value:              pt.value,
		Attributes:         cloneMap(m.Attributes),
		ResourceAttributes: cloneMap(m.ResourceAttributes),
	}
	if pt.hist != nil {
		rec.Count = pt.hist.count
		rec.Sum = pt.hist.sum
		if len(pt.hist.bucketCounts) > 0 {
			rec.BucketCounts = append([]uint64(nil), pt.hist.bucketCounts...)
		}
		if len(pt.hist.explicitBounds) > 0 {
			rec.ExplicitBounds = append([]float64(nil), pt.hist.explicitBounds...)
		}
	}
	return rec
}

func newMetricHistogram(rec MetricRecord) *metricHistogram {
	if rec.Count == 0 && rec.Sum == 0 && len(rec.BucketCounts) == 0 && len(rec.ExplicitBounds) == 0 {
		return nil
	}
	h := &metricHistogram{
		count: rec.Count,
		sum:   rec.Sum,
	}
	if len(rec.BucketCounts) > 0 {
		h.bucketCounts = append([]uint64(nil), rec.BucketCounts...)
	}
	if len(rec.ExplicitBounds) > 0 {
		h.explicitBounds = append([]float64(nil), rec.ExplicitBounds...)
	}
	return h
}

func (s *Store) internSeriesLocked(rec MetricRecord) *metricSeriesMeta {
	return s.internSeriesWithIDLocked(rec, 0)
}

func (s *Store) internSeriesWithIDLocked(rec MetricRecord, preferredID uint32) *metricSeriesMeta {
	s.keyBuf = appendSeriesKey(s.keyBuf[:0], rec)
	if meta, ok := s.seriesByKey[string(s.keyBuf)]; ok {
		meta.refCount++
		return meta
	}

	// Copy key before calling s.resources.intern, which reuses s.keyBuf.
	key := string(s.keyBuf)

	var id uint32
	if preferredID > 0 {
		if _, taken := s.seriesByID[preferredID]; !taken {
			id = preferredID
			if id > s.nextSeriesID {
				s.nextSeriesID = id
			}
		}
	}
	if id == 0 {
		for {
			s.nextSeriesID++
			if s.nextSeriesID == 0 {
				s.nextSeriesID = 1
			}
			if _, taken := s.seriesByID[s.nextSeriesID]; !taken {
				id = s.nextSeriesID
				break
			}
		}
	}

	resEntry := s.resources.intern(rec.ResourceAttributes, &s.keyBuf)
	var resAttrs map[string]any
	if resEntry != nil {
		resAttrs = resEntry.attrs
	}
	attrs := freezeAttrs(rec.Attributes)

	meta := &metricSeriesMeta{
		ID:                 id,
		Key:                key,
		Name:               internStr(rec.Name),
		Description:        internStr(rec.Description),
		Unit:               internStr(rec.Unit),
		Type:               internStr(rec.Type),
		Service:            internStr(rec.Service),
		ScopeName:          internStr(rec.ScopeName),
		MidboxProject:      internStr(attrString(attrs, "midbox.project")),
		MidboxService:      internStr(attrString(attrs, "midbox.service")),
		AttrSignature:      internStr(metricAttrSignature(attrs)),
		Attributes:         attrs,
		ResourceAttributes: resAttrs,
		resEntry:           resEntry,
		refCount:           1,
	}
	s.seriesByKey[key] = meta
	s.seriesByID[id] = meta
	s.seriesByName[meta.Name] = append(s.seriesByName[meta.Name], meta)
	return meta
}

func (s *Store) releaseSeriesLocked(meta *metricSeriesMeta) {
	if meta == nil {
		return
	}
	meta.refCount--
	if meta.refCount <= 0 {
		delete(s.seriesByKey, meta.Key)
		delete(s.seriesByID, meta.ID)
		delete(s.metricsWrittenSeries, meta.ID)
		if list := s.seriesByName[meta.Name]; len(list) > 0 {
			for i, m := range list {
				if m == meta {
					last := len(list) - 1
					list[i] = list[last]
					list[last] = nil
					list = list[:last]
					break
				}
			}
			if len(list) == 0 {
				delete(s.seriesByName, meta.Name)
			} else {
				s.seriesByName[meta.Name] = list
			}
		}
		meta.points = ringQueue[seriesPoint]{}
		meta.lastTs = 0
		meta.outOfOrder = false
		s.resources.release(meta.resEntry)
	}
}

func (s *Store) internSpanMetadataLocked(rec *SpanRecord) {
	rec.Name = internStr(rec.Name)
	rec.Kind = internStr(rec.Kind)
	rec.Service = internStr(rec.Service)
	rec.ScopeName = internStr(rec.ScopeName)
	rec.StatusCode = internStr(rec.StatusCode)
	rec.resEntry = s.resources.intern(rec.ResourceAttributes, &s.keyBuf)
	if rec.resEntry != nil {
		rec.ResourceAttributes = rec.resEntry.attrs
	} else {
		rec.ResourceAttributes = nil
	}
}

func (s *Store) releaseSpanResourcesLocked(old *SpanRecord) {
	if old == nil || old.resEntry == nil {
		return
	}
	s.resources.release(old.resEntry)
	old.resEntry = nil
}

func (s *Store) internLogMetadataLocked(rec *LogRecord) {
	rec.Service = internStr(rec.Service)
	rec.ScopeName = internStr(rec.ScopeName)
	rec.SeverityText = internStr(rec.SeverityText)
	rec.resEntry = s.resources.intern(rec.ResourceAttributes, &s.keyBuf)
	if rec.resEntry != nil {
		rec.ResourceAttributes = rec.resEntry.attrs
	} else {
		rec.ResourceAttributes = nil
	}
}

func (s *Store) releaseLogResourcesLocked(old *LogRecord) {
	if old == nil || old.resEntry == nil {
		return
	}
	s.resources.release(old.resEntry)
	old.resEntry = nil
}

func appendSeriesKey(dst []byte, rec MetricRecord) []byte {
	dst = appendLenPrefixed(dst, rec.Name)
	dst = appendLenPrefixed(dst, rec.Description)
	dst = appendLenPrefixed(dst, rec.Unit)
	dst = appendLenPrefixed(dst, rec.Type)
	dst = appendLenPrefixed(dst, rec.Service)
	dst = appendLenPrefixed(dst, rec.ScopeName)
	dst = appendCanonicalAttrs(dst, rec.Attributes)
	dst = append(dst, '|')
	dst = appendCanonicalAttrs(dst, rec.ResourceAttributes)
	return dst
}

func appendLenPrefixed(dst []byte, s string) []byte {
	dst = strconv.AppendInt(dst, int64(len(s)), 10)
	dst = append(dst, ':')
	dst = append(dst, s...)
	dst = append(dst, ';')
	return dst
}

func appendCanonicalAttrs(dst []byte, attrs map[string]any) []byte {
	n := len(attrs)
	if n == 0 {
		return append(dst, ';')
	}
	if n == 1 {
		for k, v := range attrs {
			dst = appendLenPrefixed(dst, k)
			dst = appendCanonicalValue(dst, v)
		}
		return append(dst, ';')
	}
	if n <= 8 {
		var stackKeys [8]string
		keys := stackKeys[:0]
		for k := range attrs {
			keys = append(keys, k)
		}
		// Insertion sort on <= 8 elements avoids heap allocation and slice header escape.
		for i := 1; i < len(keys); i++ {
			cur := keys[i]
			j := i - 1
			for j >= 0 && keys[j] > cur {
				keys[j+1] = keys[j]
				j--
			}
			keys[j+1] = cur
		}
		for _, k := range keys {
			dst = appendLenPrefixed(dst, k)
			dst = appendCanonicalValue(dst, attrs[k])
		}
		return append(dst, ';')
	}
	keys := make([]string, 0, n)
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		dst = appendLenPrefixed(dst, k)
		dst = appendCanonicalValue(dst, attrs[k])
	}
	return append(dst, ';')
}

func appendCanonicalValue(dst []byte, v any) []byte {
	switch tv := v.(type) {
	case nil:
		return append(dst, "n;"...)
	case string:
		dst = append(dst, 's')
		return appendLenPrefixed(dst, tv)
	case bool:
		if tv {
			return append(dst, "b1;"...)
		}
		return append(dst, "b0;"...)
	case int:
		dst = append(dst, 'i')
		dst = strconv.AppendInt(dst, int64(tv), 10)
		return append(dst, ';')
	case int64:
		dst = append(dst, 'i')
		dst = strconv.AppendInt(dst, tv, 10)
		return append(dst, ';')
	case int32:
		dst = append(dst, 'i')
		dst = strconv.AppendInt(dst, int64(tv), 10)
		return append(dst, ';')
	case uint64:
		dst = append(dst, 'u')
		dst = strconv.AppendUint(dst, tv, 10)
		return append(dst, ';')
	case uint:
		dst = append(dst, 'u')
		dst = strconv.AppendUint(dst, uint64(tv), 10)
		return append(dst, ';')
	case float64:
		dst = append(dst, 'f')
		dst = strconv.AppendUint(dst, math.Float64bits(tv), 16)
		return append(dst, ';')
	case float32:
		dst = append(dst, 'f')
		dst = strconv.AppendUint(dst, math.Float64bits(float64(tv)), 16)
		return append(dst, ';')
	default:
		b, err := json.Marshal(tv)
		if err != nil {
			dst = append(dst, 'x')
			return appendLenPrefixed(dst, fmt.Sprint(tv))
		}
		dst = append(dst, 'j')
		dst = strconv.AppendInt(dst, int64(len(b)), 10)
		dst = append(dst, ':')
		dst = append(dst, b...)
		return append(dst, ';')
	}
}

func freezeAttrs(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[internStr(k)] = freezeAttrValue(v)
	}
	return out
}

func freezeAttrValue(v any) any {
	switch tv := v.(type) {
	case string:
		return internStr(tv)
	case map[string]any:
		return freezeAttrs(tv)
	case []any:
		cp := make([]any, len(tv))
		for i, item := range tv {
			cp[i] = freezeAttrValue(item)
		}
		return cp
	case []string:
		cp := make([]string, len(tv))
		for i, item := range tv {
			cp[i] = internStr(item)
		}
		return cp
	case []int64:
		return append([]int64(nil), tv...)
	case []uint64:
		return append([]uint64(nil), tv...)
	case []float64:
		return append([]float64(nil), tv...)
	case []bool:
		return append([]bool(nil), tv...)
	default:
		return v
	}
}
