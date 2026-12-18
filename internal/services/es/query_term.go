package es

import (
	"fmt"
	"strings"
	"time"
)

func evalTermLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("term query requires a field")
	}
	for field, val := range body {
		var target any
		boost := 1.0
		caseInsensitive := false
		if obj, ok := val.(map[string]any); ok {
			target = obj["value"]
			if b, ok2 := toFloat64(obj["boost"]); ok2 {
				boost = b
			}
			if ci, ok2 := obj["case_insensitive"].(bool); ok2 {
				caseInsensitive = ci
			}
		} else {
			target = val
		}
		return matchExactTermLocked(idx, field, target, boost, caseInsensitive), nil
	}
	return make(scoredSet), nil
}

func matchExactTermLocked(idx *Index, field string, target any, boost float64, caseInsensitive bool) scoredSet {
	out := make(scoredSet)
	if target == nil {
		return out
	}
	strVal := scalarToString(target)

	// 1. Check keyword index directly (covers .keyword, keyword, date, numeric, boolean).
	if fm := idx.keywordIndex[field]; fm != nil {
		if !caseInsensitive {
			if set := fm[strVal]; set != nil {
				for docID := range set {
					out[docID] = boost
				}
			}
		} else {
			lower := strings.ToLower(strVal)
			for k, set := range fm {
				if strings.ToLower(k) == lower {
					for docID := range set {
						out[docID] = boost
					}
				}
			}
		}
		if len(out) > 0 {
			return out
		}
	}

	// 2. Numeric equality fallback (e.g. 10 vs 10.0).
	if targetNum, ok := toFloat64(target); ok {
		baseField := strings.TrimSuffix(field, ".keyword")
		for docID, doc := range idx.idToDoc {
			for _, fv := range doc.Fields[baseField] {
				if fnum, ok2 := toFloat64(fv); ok2 && fnum == targetNum {
					out[docID] = boost
					break
				}
			}
		}
		if len(out) > 0 {
			return out
		}
	}

	// 3. Check inverted index term (standard ES behavior for term query on text fields).
	if tm := idx.inverted[field]; tm != nil {
		lookup := strVal
		if caseInsensitive {
			lookup = strings.ToLower(strVal)
		}
		if pl := tm[lookup]; pl != nil {
			df := len(pl.Postings)
			for docID, p := range pl.Postings {
				out[docID] = bm25TermScore(idx, field, df, docID, p.Freq) * boost
			}
		}
	}
	return out
}

func evalTermsLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("terms query requires a field")
	}
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}
	for field, val := range body {
		if field == "boost" || field == "_name" {
			continue
		}
		arr, ok := val.([]any)
		if !ok {
			return nil, fmt.Errorf("terms query value for [%s] must be an array", field)
		}
		out := make(scoredSet)
		for _, item := range arr {
			sub := matchExactTermLocked(idx, field, item, boost, false)
			for docID, sc := range sub {
				if sc > out[docID] {
					out[docID] = sc
				}
			}
		}
		return out, nil
	}
	return make(scoredSet), nil
}

type rangeMode uint8

const (
	rangeModeNumeric rangeMode = iota
	rangeModeDate
	rangeModeString
)

type rangeFilter struct {
	baseField string
	mode      rangeMode
	boost     float64

	hasGT, hasGTE, hasLT, hasLTE bool
	gtF, gteF, ltF, lteF         float64
	gtT, gteT, ltT, lteT         time.Time
	gtS, gteS, ltS, lteS         string
	impossible                   bool
}

func parseRangeFilter(idx *Index, rawBody any) (*rangeFilter, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("range query requires a field")
	}
	for field, val := range body {
		cond, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("range condition for [%s] must be an object", field)
		}
		rf := &rangeFilter{
			baseField: strings.TrimSuffix(field, ".keyword"),
			boost:     1.0,
		}
		if b, ok2 := toFloat64(cond["boost"]); ok2 {
			rf.boost = b
		}
		ftype := idx.mapping.FieldType(rf.baseField)

		gt, hasGT := cond["gt"]
		gte, hasGTE := cond["gte"]
		lt, hasLT := cond["lt"]
		lte, hasLTE := cond["lte"]

		if !hasGT && !hasGTE {
			if f, ok := cond["from"]; ok && f != nil {
				gte = f
				hasGTE = true
			}
		}
		if !hasLT && !hasLTE {
			if t, ok := cond["to"]; ok && t != nil {
				lte = t
				hasLTE = true
			}
		}

		rf.hasGT = hasGT && gt != nil
		rf.hasGTE = hasGTE && gte != nil
		rf.hasLT = hasLT && lt != nil
		rf.hasLTE = hasLTE && lte != nil

		isDate := ftype == "date"
		if !isDate {
			for _, bound := range []any{gt, gte, lt, lte} {
				if s, ok := bound.(string); ok {
					if _, dok := parseDateMath(s); dok {
						isDate = true
						break
					}
				}
			}
		}

		if isDate {
			rf.mode = rangeModeDate
			if rf.hasGT {
				if t, ok := parseDateMath(gt); ok {
					rf.gtT = t
				} else {
					rf.impossible = true
				}
			}
			if rf.hasGTE {
				if t, ok := parseDateMath(gte); ok {
					rf.gteT = t
				} else {
					rf.impossible = true
				}
			}
			if rf.hasLT {
				if t, ok := parseDateMath(lt); ok {
					rf.ltT = t
				} else {
					rf.impossible = true
				}
			}
			if rf.hasLTE {
				if t, ok := parseDateMath(lte); ok {
					rf.lteT = t
				} else {
					rf.impossible = true
				}
			}
		} else {
			// Check if bounds parse as numbers (numeric range) or strings.
			allNumeric := true
			if rf.hasGT {
				if f, ok := toFloat64(gt); ok {
					rf.gtF = f
				} else {
					allNumeric = false
				}
			}
			if rf.hasGTE {
				if f, ok := toFloat64(gte); ok {
					rf.gteF = f
				} else {
					allNumeric = false
				}
			}
			if rf.hasLT {
				if f, ok := toFloat64(lt); ok {
					rf.ltF = f
				} else {
					allNumeric = false
				}
			}
			if rf.hasLTE {
				if f, ok := toFloat64(lte); ok {
					rf.lteF = f
				} else {
					allNumeric = false
				}
			}
			if allNumeric && (rf.hasGT || rf.hasGTE || rf.hasLT || rf.hasLTE) {
				rf.mode = rangeModeNumeric
			} else {
				rf.mode = rangeModeString
				if rf.hasGT {
					rf.gtS = scalarToString(gt)
				}
				if rf.hasGTE {
					rf.gteS = scalarToString(gte)
				}
				if rf.hasLT {
					rf.ltS = scalarToString(lt)
				}
				if rf.hasLTE {
					rf.lteS = scalarToString(lte)
				}
			}
		}
		return rf, nil
	}
	return &rangeFilter{impossible: true}, nil
}

func (rf *rangeFilter) matchesDoc(doc *StoredDoc) bool {
	if doc == nil || rf.impossible {
		return false
	}
	vals := doc.Fields[rf.baseField]
	if len(vals) == 0 {
		return false
	}
	for _, fv := range vals {
		switch rf.mode {
		case rangeModeNumeric:
			fnum, ok := toFloat64(fv)
			if !ok {
				continue
			}
			if rf.hasGT && !(fnum > rf.gtF) {
				continue
			}
			if rf.hasGTE && !(fnum >= rf.gteF) {
				continue
			}
			if rf.hasLT && !(fnum < rf.ltF) {
				continue
			}
			if rf.hasLTE && !(fnum <= rf.lteF) {
				continue
			}
			return true
		case rangeModeDate:
			dt, ok := parseDateMath(fv)
			if !ok {
				continue
			}
			if rf.hasGT && !dt.After(rf.gtT) {
				continue
			}
			if rf.hasGTE && dt.Before(rf.gteT) {
				continue
			}
			if rf.hasLT && !dt.Before(rf.ltT) {
				continue
			}
			if rf.hasLTE && dt.After(rf.lteT) {
				continue
			}
			return true
		case rangeModeString:
			sv := scalarToString(fv)
			if rf.hasGT && !(sv > rf.gtS) {
				continue
			}
			if rf.hasGTE && !(sv >= rf.gteS) {
				continue
			}
			if rf.hasLT && !(sv < rf.ltS) {
				continue
			}
			if rf.hasLTE && !(sv <= rf.lteS) {
				continue
			}
			return true
		}
	}
	return false
}

func evalRangeLocked(idx *Index, rawBody any) (scoredSet, error) {
	rf, err := parseRangeFilter(idx, rawBody)
	if err != nil {
		return nil, err
	}
	out := make(scoredSet)
	if rf.impossible {
		return out, nil
	}
	for docID, doc := range idx.idToDoc {
		if rf.matchesDoc(doc) {
			out[docID] = rf.boost
		}
	}
	return out, nil
}

func evalExistsLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("exists query must be an object")
	}
	field, _ := body["field"].(string)
	if field == "" {
		return nil, fmt.Errorf("exists query requires [field]")
	}
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}
	out := make(scoredSet)
	if set := idx.fieldExists[field]; set != nil {
		for docID := range set {
			out[docID] = boost
		}
	}
	return out, nil
}

func evalIDsLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("ids query must be an object")
	}
	vals, ok := body["values"].([]any)
	if !ok {
		return nil, fmt.Errorf("ids query requires [values] array")
	}
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}
	out := make(scoredSet)
	for _, v := range vals {
		id := scalarToString(v)
		if doc, exists := idx.docs[id]; exists {
			out[doc.InternalID] = boost
		}
	}
	return out, nil
}
