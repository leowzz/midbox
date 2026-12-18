package es

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

func evalBoolLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("bool query must be an object")
	}
	mustClauses := parseClauseList(body["must"])
	filterClauses := parseClauseList(body["filter"])
	shouldClauses := parseClauseList(body["should"])
	mustNotClauses := parseClauseList(body["must_not"])

	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}

	hasPositiveConstraint := len(mustClauses) > 0 || len(filterClauses) > 0
	minShould := 0
	if len(shouldClauses) > 0 {
		if msm, exists := body["minimum_should_match"]; exists && msm != nil {
			minShould = resolveMinShouldMatch(msm, len(shouldClauses))
		} else if !hasPositiveConstraint {
			minShould = 1
		}
	}

	// Start with candidate pool.
	var candidates scoredSet
	initialized := false

	// Evaluate MUST clauses (AND intersection + sum scores).
	for _, cl := range mustClauses {
		sub, err := evalQueryLocked(idx, cl)
		if err != nil {
			return nil, err
		}
		if !initialized {
			candidates = sub
			initialized = true
		} else {
			for docID, sc := range candidates {
				if subScore, ok := sub[docID]; ok {
					candidates[docID] = sc + subScore
				} else {
					delete(candidates, docID)
				}
			}
		}
		if len(candidates) == 0 {
			return make(scoredSet), nil
		}
	}

	// Evaluate FILTER clauses (AND intersection, score = 0 contribution).
	for _, cl := range filterClauses {
		if initialized {
			// Fast in-place filtering on already narrowed candidates (zero extra map allocation).
			if rawRange, ok := cl["range"]; ok && len(cl) == 1 {
				rf, err := parseRangeFilter(idx, rawRange)
				if err != nil {
					return nil, err
				}
				if rf.impossible {
					return make(scoredSet), nil
				}
				for docID := range candidates {
					if !rf.matchesDoc(idx.idToDoc[docID]) {
						delete(candidates, docID)
					}
				}
				if len(candidates) == 0 {
					return make(scoredSet), nil
				}
				continue
			}
			if rawExists, ok := cl["exists"]; ok && len(cl) == 1 {
				if body, ok2 := rawExists.(map[string]any); ok2 {
					field, _ := body["field"].(string)
					if field == "" {
						return nil, fmt.Errorf("exists query requires [field]")
					}
					set := idx.fieldExists[field]
					if len(set) == 0 {
						return make(scoredSet), nil
					}
					for docID := range candidates {
						if _, present := set[docID]; !present {
							delete(candidates, docID)
						}
					}
					if len(candidates) == 0 {
						return make(scoredSet), nil
					}
					continue
				}
			}
		}
		sub, err := evalQueryLocked(idx, cl)
		if err != nil {
			return nil, err
		}
		if !initialized {
			candidates = make(scoredSet, len(sub))
			for docID := range sub {
				candidates[docID] = 0
			}
			initialized = true
		} else {
			for docID := range candidates {
				if _, ok := sub[docID]; !ok {
					delete(candidates, docID)
				}
			}
		}
		if len(candidates) == 0 {
			return make(scoredSet), nil
		}
	}

	// Evaluate SHOULD clauses.
	if len(shouldClauses) > 0 {
		shouldScores := make(map[uint32]float64)
		shouldCounts := make(map[uint32]int)
		for _, cl := range shouldClauses {
			sub, err := evalQueryLocked(idx, cl)
			if err != nil {
				return nil, err
			}
			for docID, sc := range sub {
				shouldScores[docID] += sc
				shouldCounts[docID]++
			}
		}

		if !initialized {
			candidates = make(scoredSet)
			if minShould <= 0 {
				for docID := range idx.idToDoc {
					candidates[docID] = shouldScores[docID]
				}
			} else {
				for docID, cnt := range shouldCounts {
					if cnt >= minShould {
						candidates[docID] = shouldScores[docID]
					}
				}
			}
			initialized = true
		} else {
			for docID := range candidates {
				if shouldCounts[docID] < minShould {
					delete(candidates, docID)
				} else {
					candidates[docID] += shouldScores[docID]
				}
			}
		}
	}

	// If only must_not (or empty bool), start from all docs.
	if !initialized {
		candidates = evalMatchAllLocked(idx, 1.0)
	}

	// Evaluate MUST_NOT exclusions.
	for _, cl := range mustNotClauses {
		sub, err := evalQueryLocked(idx, cl)
		if err != nil {
			return nil, err
		}
		for docID := range sub {
			delete(candidates, docID)
		}
	}

	if boost != 1.0 {
		for docID, sc := range candidates {
			candidates[docID] = sc * boost
		}
	}
	return candidates, nil
}

func parseClauseList(raw any) []map[string]any {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case map[string]any:
		return []map[string]any{v}
	case []any:
		out := make([]map[string]any, 0, len(v))
		for _, elem := range v {
			if m, ok := elem.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func resolveMinShouldMatch(spec any, total int) int {
	if total <= 0 {
		return 0
	}
	if s, ok := spec.(string); ok {
		s = strings.TrimSpace(s)
		if strings.HasSuffix(s, "%") {
			pct, err := strconv.ParseFloat(strings.TrimSuffix(s, "%"), 64)
			if err == nil {
				n := int(math.Floor(float64(total) * pct / 100.0))
				if pct < 0 {
					n = total + n
				}
				return clampMinShould(n, total)
			}
		}
		if n, err := strconv.Atoi(s); err == nil {
			return clampMinShould(n, total)
		}
		return 1
	}
	if f, ok := toFloat64(spec); ok {
		return clampMinShould(int(f), total)
	}
	return 1
}

func clampMinShould(n, total int) int {
	if n < 0 {
		n = total + n
	}
	if n < 0 {
		return 0
	}
	if n > total {
		return total
	}
	return n
}

// --- Lightweight Nested Query ---

func extractNestedObjects(src map[string]any, pathParts []string) []map[string]any {
	if len(pathParts) == 0 || src == nil {
		return nil
	}
	var cur []any = []any{src}
	for _, seg := range pathParts {
		var next []any
		for _, item := range cur {
			switch v := item.(type) {
			case map[string]any:
				if child, exists := v[seg]; exists && child != nil {
					if arr, isArr := child.([]any); isArr {
						next = append(next, arr...)
					} else {
						next = append(next, child)
					}
				}
			case []any:
				for _, elem := range v {
					if m, ok := elem.(map[string]any); ok {
						if child, exists := m[seg]; exists && child != nil {
							if arr, isArr := child.([]any); isArr {
								next = append(next, arr...)
							} else {
								next = append(next, child)
							}
						}
					}
				}
			}
		}
		if len(next) == 0 {
			return nil
		}
		cur = next
	}
	var out []map[string]any
	for _, item := range cur {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func wrapAtPath(pathParts []string, elem map[string]any) map[string]any {
	cur := elem
	for i := len(pathParts) - 1; i >= 0; i-- {
		cur = map[string]any{pathParts[i]: cur}
	}
	return cur
}

func evalNestedLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("parsing_exception: nested query must be an object")
	}
	path, _ := body["path"].(string)
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("parsing_exception: nested query requires [path]")
	}
	innerQuery, ok := body["query"].(map[string]any)
	if !ok || len(innerQuery) == 0 {
		return nil, fmt.Errorf("parsing_exception: nested query requires [query]")
	}
	scoreMode, _ := body["score_mode"].(string)
	if scoreMode == "" {
		scoreMode = "avg"
	}
	boost := 1.0
	if b, ok2 := toFloat64(body["boost"]); ok2 {
		boost = b
	}

	pathParts := strings.Split(path, ".")

	// Build an ephemeral index sharing the parent mapping (read-only; never mutated under RLock).
	nestedIdx := newIndex("_nested", "nested", time.Time{}, nil, idx.mapping)
	childToParent := make(map[uint32]uint32)

	seq := 0
	for parentID, doc := range idx.idToDoc {
		objs := extractNestedObjects(doc.Source, pathParts)
		for _, elem := range objs {
			seq++
			wrapped := wrapAtPath(pathParts, elem)
			childID := nestedIdx.indexDocNoInferLocked(strconv.Itoa(seq), wrapped)
			childToParent[childID] = parentID
		}
	}

	// Still evaluate innerQuery even if nestedIdx has 0 docs so invalid inner queries error cleanly.
	subScores, err := evalQueryLocked(nestedIdx, innerQuery)
	if err != nil {
		return nil, err
	}

	out := make(scoredSet)
	if len(subScores) == 0 {
		return out, nil
	}

	switch strings.ToLower(scoreMode) {
	case "none":
		for childID := range subScores {
			parentID := childToParent[childID]
			out[parentID] = 0
		}
	case "sum":
		for childID, sc := range subScores {
			parentID := childToParent[childID]
			out[parentID] += sc * boost
		}
	case "max":
		for childID, sc := range subScores {
			parentID := childToParent[childID]
			val := sc * boost
			if prev, exists := out[parentID]; !exists || val > prev {
				out[parentID] = val
			}
		}
	case "min":
		for childID, sc := range subScores {
			parentID := childToParent[childID]
			val := sc * boost
			if prev, exists := out[parentID]; !exists || val < prev {
				out[parentID] = val
			}
		}
	default: // "avg"
		counts := make(map[uint32]int)
		for childID, sc := range subScores {
			parentID := childToParent[childID]
			out[parentID] += sc
			counts[parentID]++
		}
		for parentID, sum := range out {
			out[parentID] = (sum / float64(counts[parentID])) * boost
		}
	}
	return out, nil
}
