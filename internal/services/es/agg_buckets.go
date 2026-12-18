package es

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

func aggTerms(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	baseField := strings.TrimSuffix(field, ".keyword")
	size := 10
	if s, ok := toFloat64(body["size"]); ok && s > 0 {
		size = int(s)
	}
	missingVal := body["missing"]
	needDocs := len(subSpecs) > 0

	type bucket struct {
		key   any
		skey  string
		count int
		docs  []matchedDoc
	}
	bucketsMap := make(map[string]*bucket)

	for _, m := range docs {
		vals := aggFieldValuesBase(m.doc, field, baseField)
		if len(vals) == 0 {
			if missingVal != nil {
				vals = []any{missingVal}
			} else {
				continue
			}
		}
		if len(vals) == 1 {
			v := vals[0]
			var sk string
			if s, ok := v.(string); ok {
				sk = s
			} else {
				sk = scalarToString(v)
			}
			b := bucketsMap[sk]
			if b == nil {
				b = &bucket{key: v, skey: sk}
				bucketsMap[sk] = b
			}
			b.count++
			if needDocs {
				b.docs = append(b.docs, m)
			}
			continue
		}
		seenInDoc := make(map[string]struct{}, len(vals))
		for _, v := range vals {
			var sk string
			if s, ok := v.(string); ok {
				sk = s
			} else {
				sk = scalarToString(v)
			}
			if _, ok := seenInDoc[sk]; ok {
				continue
			}
			seenInDoc[sk] = struct{}{}
			b := bucketsMap[sk]
			if b == nil {
				b = &bucket{key: v, skey: sk}
				bucketsMap[sk] = b
			}
			b.count++
			if needDocs {
				b.docs = append(b.docs, m)
			}
		}
	}

	allBuckets := make([]*bucket, 0, len(bucketsMap))
	for _, b := range bucketsMap {
		allBuckets = append(allBuckets, b)
	}

	// Default order: _count desc, _key asc.
	orderByKey := false
	asc := false
	if ord, ok := body["order"].(map[string]any); ok {
		for k, v := range ord {
			if k == "_key" {
				orderByKey = true
			}
			if s, ok2 := v.(string); ok2 {
				asc = strings.EqualFold(s, "asc")
			}
		}
	}

	sort.Slice(allBuckets, func(i, j int) bool {
		if orderByKey {
			cmp := compareScalars(allBuckets[i].key, allBuckets[j].key)
			if asc {
				return cmp < 0
			}
			return cmp > 0
		}
		if allBuckets[i].count != allBuckets[j].count {
			if asc {
				return allBuckets[i].count < allBuckets[j].count
			}
			return allBuckets[i].count > allBuckets[j].count
		}
		return allBuckets[i].skey < allBuckets[j].skey
	})

	sumOther := 0
	if len(allBuckets) > size {
		for _, b := range allBuckets[size:] {
			sumOther += b.count
		}
		allBuckets = allBuckets[:size]
	}

	resBuckets := make([]map[string]any, 0, len(allBuckets))
	for _, b := range allBuckets {
		entry := map[string]any{
			"key":       b.key,
			"doc_count": b.count,
		}
		if needDocs {
			subRes, err := executeAggs(b.docs, subSpecs, idxMap)
			if err != nil {
				return nil, err
			}
			for k, v := range subRes {
				entry[k] = v
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{
		"doc_count_error_upper_bound": 0,
		"sum_other_doc_count":         sumOther,
		"buckets":                     resBuckets,
	}, nil
}

func aggHistogram(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	interval, ok := toFloat64(body["interval"])
	if !ok || interval <= 0 {
		return map[string]any{"buckets": []any{}}, nil
	}
	minDocCount := 0
	if mdc, ok := toFloat64(body["min_doc_count"]); ok && mdc > 0 {
		minDocCount = int(mdc)
	}

	bucketsMap := make(map[float64][]matchedDoc)
	var minKey, maxKey float64
	hasAny := false

	for _, m := range docs {
		seen := make(map[float64]struct{})
		for _, v := range aggFieldValues(m.doc, field) {
			f, ok := toFloat64(v)
			if !ok {
				continue
			}
			k := math.Floor(f/interval) * interval
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			bucketsMap[k] = append(bucketsMap[k], m)
			if !hasAny || k < minKey {
				minKey = k
			}
			if !hasAny || k > maxKey {
				maxKey = k
			}
			hasAny = true
		}
	}

	if !hasAny {
		return map[string]any{"buckets": []any{}}, nil
	}

	var keys []float64
	if minDocCount == 0 && (maxKey-minKey)/interval <= 1000 {
		for k := minKey; k <= maxKey+interval*1e-9; k += interval {
			rk := math.Round(k*1e9) / 1e9
			keys = append(keys, rk)
		}
	} else {
		for k := range bucketsMap {
			keys = append(keys, k)
		}
		sort.Float64s(keys)
	}

	resBuckets := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		bdocs := bucketsMap[k]
		if len(bdocs) < minDocCount {
			continue
		}
		entry := map[string]any{
			"key":       k,
			"doc_count": len(bdocs),
		}
		if len(subSpecs) > 0 && len(bdocs) > 0 {
			subRes, err := executeAggs(bdocs, subSpecs, idxMap)
			if err != nil {
				return nil, err
			}
			for sk, sv := range subRes {
				entry[sk] = sv
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{"buckets": resBuckets}, nil
}

// --- filter & filters ---

func filterMatchedDocs(docs []matchedDoc, idxMap map[string]*Index, query map[string]any) ([]matchedDoc, error) {
	if len(query) == 0 {
		out := make([]matchedDoc, len(docs))
		copy(out, docs)
		return out, nil
	}
	if len(docs) == 0 {
		// Validate query syntax even when input bucket is empty.
		dummy := newIndex("_filter_validate", "fv", time.Time{}, nil, nil)
		if _, err := evalQueryLocked(dummy, query); err != nil {
			return nil, err
		}
		return nil, nil
	}

	// Group docs by index so we evaluate the filter query once per distinct index under idx.mu.RLock.
	byIndex := make(map[string]struct{})
	for _, m := range docs {
		byIndex[m.indexName] = struct{}{}
	}
	matchedByIdx := make(map[string]scoredSet, len(byIndex))
	for idxName := range byIndex {
		idx, ok := idxMap[idxName]
		if !ok || idx == nil {
			continue
		}
		idx.mu.RLock()
		res, err := evalQueryLocked(idx, query)
		idx.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		matchedByIdx[idxName] = res
	}

	filtered := make([]matchedDoc, 0)
	for _, m := range docs {
		if set := matchedByIdx[m.indexName]; set != nil {
			if _, ok := set[m.doc.InternalID]; ok {
				filtered = append(filtered, m)
			}
		}
	}
	return filtered, nil
}

func aggFilter(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	filtered, err := filterMatchedDocs(docs, idxMap, body)
	if err != nil {
		return nil, err
	}
	entry := map[string]any{
		"doc_count": len(filtered),
	}
	if len(subSpecs) > 0 {
		subRes, err := executeAggs(filtered, subSpecs, idxMap)
		if err != nil {
			return nil, err
		}
		for sk, sv := range subRes {
			entry[sk] = sv
		}
	}
	return entry, nil
}

func aggFilters(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	rawFilters, exists := body["filters"]
	if !exists || rawFilters == nil {
		return nil, fmt.Errorf("parsing_exception: filters aggregation requires [filters]")
	}
	otherBucket, _ := body["other_bucket"].(bool)
	otherKey, _ := body["other_bucket_key"].(string)
	if otherKey == "" {
		otherKey = "_other_"
	}

	type docKey struct {
		idx string
		id  uint32
	}
	matchedAny := make(map[docKey]struct{})

	switch rf := rawFilters.(type) {
	case map[string]any:
		buckets := make(map[string]any, len(rf))
		for fname, rawQ := range rf {
			qMap, ok := rawQ.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: filter [%s] must be a query object", fname)
			}
			filtered, err := filterMatchedDocs(docs, idxMap, qMap)
			if err != nil {
				return nil, err
			}
			if otherBucket {
				for _, m := range filtered {
					matchedAny[docKey{idx: m.indexName, id: m.doc.InternalID}] = struct{}{}
				}
			}
			entry := map[string]any{"doc_count": len(filtered)}
			if len(subSpecs) > 0 {
				subRes, err := executeAggs(filtered, subSpecs, idxMap)
				if err != nil {
					return nil, err
				}
				for sk, sv := range subRes {
					entry[sk] = sv
				}
			}
			buckets[fname] = entry
		}
		if otherBucket {
			var others []matchedDoc
			for _, m := range docs {
				if _, ok := matchedAny[docKey{idx: m.indexName, id: m.doc.InternalID}]; !ok {
					others = append(others, m)
				}
			}
			entry := map[string]any{"doc_count": len(others)}
			if len(subSpecs) > 0 {
				subRes, err := executeAggs(others, subSpecs, idxMap)
				if err != nil {
					return nil, err
				}
				for sk, sv := range subRes {
					entry[sk] = sv
				}
			}
			buckets[otherKey] = entry
		}
		return map[string]any{"buckets": buckets}, nil

	case []any:
		buckets := make([]map[string]any, 0, len(rf))
		for i, rawQ := range rf {
			qMap, ok := rawQ.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: filter at index %d must be a query object", i)
			}
			filtered, err := filterMatchedDocs(docs, idxMap, qMap)
			if err != nil {
				return nil, err
			}
			if otherBucket {
				for _, m := range filtered {
					matchedAny[docKey{idx: m.indexName, id: m.doc.InternalID}] = struct{}{}
				}
			}
			entry := map[string]any{"doc_count": len(filtered)}
			if len(subSpecs) > 0 {
				subRes, err := executeAggs(filtered, subSpecs, idxMap)
				if err != nil {
					return nil, err
				}
				for sk, sv := range subRes {
					entry[sk] = sv
				}
			}
			buckets = append(buckets, entry)
		}
		if otherBucket {
			var others []matchedDoc
			for _, m := range docs {
				if _, ok := matchedAny[docKey{idx: m.indexName, id: m.doc.InternalID}]; !ok {
					others = append(others, m)
				}
			}
			entry := map[string]any{"doc_count": len(others)}
			if len(subSpecs) > 0 {
				subRes, err := executeAggs(others, subSpecs, idxMap)
				if err != nil {
					return nil, err
				}
				for sk, sv := range subRes {
					entry[sk] = sv
				}
			}
			buckets = append(buckets, entry)
		}
		return map[string]any{"buckets": buckets}, nil

	default:
		return nil, fmt.Errorf("parsing_exception: filters aggregation [filters] must be an object or array")
	}
}

func aggRange(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	rawRanges, ok := body["ranges"].([]any)
	if !ok {
		return map[string]any{"buckets": []any{}}, nil
	}

	resBuckets := make([]map[string]any, 0, len(rawRanges))
	for _, rr := range rawRanges {
		rm, ok := rr.(map[string]any)
		if !ok {
			continue
		}
		fromVal, hasFrom := toFloat64(rm["from"])
		toVal, hasTo := toFloat64(rm["to"])

		var bdocs []matchedDoc
		for _, m := range docs {
			matched := false
			for _, v := range aggFieldValues(m.doc, field) {
				f, ok := toFloat64(v)
				if !ok {
					continue
				}
				if hasFrom && f < fromVal {
					continue
				}
				if hasTo && f >= toVal {
					continue
				}
				matched = true
				break
			}
			if matched {
				bdocs = append(bdocs, m)
			}
		}

		key, _ := rm["key"].(string)
		if key == "" {
			fromStr := "*"
			if hasFrom {
				fromStr = strconv.FormatFloat(fromVal, 'f', 1, 64)
			}
			toStr := "*"
			if hasTo {
				toStr = strconv.FormatFloat(toVal, 'f', 1, 64)
			}
			key = fromStr + "-" + toStr
		}

		entry := map[string]any{
			"key":       key,
			"doc_count": len(bdocs),
		}
		if hasFrom {
			entry["from"] = fromVal
		}
		if hasTo {
			entry["to"] = toVal
		}
		if len(subSpecs) > 0 {
			subRes, err := executeAggs(bdocs, subSpecs, idxMap)
			if err != nil {
				return nil, err
			}
			for sk, sv := range subRes {
				entry[sk] = sv
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{"buckets": resBuckets}, nil
}
