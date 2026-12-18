package es

import (
	"fmt"
	"regexp"
	"strings"
)

func evalPrefixLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("prefix query requires a field")
	}
	for field, val := range body {
		var prefix string
		boost := 1.0
		ci := false
		if obj, ok := val.(map[string]any); ok {
			prefix = scalarToString(obj["value"])
			if b, ok2 := toFloat64(obj["boost"]); ok2 {
				boost = b
			}
			if c, ok2 := obj["case_insensitive"].(bool); ok2 {
				ci = c
			}
		} else {
			prefix = scalarToString(val)
		}
		out := make(scoredSet)
		lowerPrefix := strings.ToLower(prefix)

		if fm := idx.keywordIndex[field]; fm != nil {
			for k, set := range fm {
				match := strings.HasPrefix(k, prefix)
				if ci {
					match = strings.HasPrefix(strings.ToLower(k), lowerPrefix)
				}
				if match {
					for docID := range set {
						out[docID] = boost
					}
				}
			}
		}
		if tm := idx.inverted[field]; tm != nil {
			for term, pl := range tm {
				if strings.HasPrefix(term, lowerPrefix) {
					for docID := range pl.Postings {
						out[docID] = boost
					}
				}
			}
		}
		return out, nil
	}
	return make(scoredSet), nil
}

func evalWildcardLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("wildcard query requires a field")
	}
	for field, val := range body {
		var pat string
		boost := 1.0
		ci := false
		if obj, ok := val.(map[string]any); ok {
			if p, ok2 := obj["value"]; ok2 {
				pat = scalarToString(p)
			} else if p, ok2 := obj["wildcard"]; ok2 {
				pat = scalarToString(p)
			}
			if b, ok2 := toFloat64(obj["boost"]); ok2 {
				boost = b
			}
			if c, ok2 := obj["case_insensitive"].(bool); ok2 {
				ci = c
			}
		} else {
			pat = scalarToString(val)
		}
		re, err := compileWildcard(pat, ci)
		if err != nil {
			return nil, err
		}
		reLower, _ := compileWildcard(strings.ToLower(pat), true)
		return matchPatternLocked(idx, field, re, reLower, boost), nil
	}
	return make(scoredSet), nil
}

func evalRegexpLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("regexp query requires a field")
	}
	for field, val := range body {
		var pat string
		boost := 1.0
		ci := false
		if obj, ok := val.(map[string]any); ok {
			pat = scalarToString(obj["value"])
			if b, ok2 := toFloat64(obj["boost"]); ok2 {
				boost = b
			}
			if c, ok2 := obj["case_insensitive"].(bool); ok2 {
				ci = c
			}
		} else {
			pat = scalarToString(val)
		}
		anchored := "^(?:" + pat + ")$"
		if ci {
			anchored = "(?i)" + anchored
		}
		re, err := regexp.Compile(anchored)
		if err != nil {
			return nil, fmt.Errorf("invalid regexp [%s]: %w", pat, err)
		}
		return matchPatternLocked(idx, field, re, re, boost), nil
	}
	return make(scoredSet), nil
}

func matchPatternLocked(idx *Index, field string, re *regexp.Regexp, reTerm *regexp.Regexp, boost float64) scoredSet {
	out := make(scoredSet)
	if fm := idx.keywordIndex[field]; fm != nil {
		for k, set := range fm {
			if re.MatchString(k) {
				for docID := range set {
					out[docID] = boost
				}
			}
		}
	}
	if tm := idx.inverted[field]; tm != nil {
		for term, pl := range tm {
			if reTerm.MatchString(term) {
				for docID := range pl.Postings {
					out[docID] = boost
				}
			}
		}
	}
	return out
}

// --- Top-level Fuzzy Query ---

func evalFuzzyLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("parsing_exception: fuzzy query requires a field object")
	}
	for field, val := range body {
		var target string
		var fuzz any = "AUTO"
		boost := 1.0
		prefixLen := 0
		maxExpansions := 50
		transpositions := true

		switch v := val.(type) {
		case map[string]any:
			rawVal, hasVal := v["value"]
			if !hasVal {
				return nil, fmt.Errorf("parsing_exception: fuzzy query for [%s] requires [value]", field)
			}
			target = scalarToString(rawVal)
			if f, exists := v["fuzziness"]; exists && f != nil {
				fuzz = f
			}
			if b, ok2 := toFloat64(v["boost"]); ok2 {
				boost = b
			}
			if pl, ok2 := toFloat64(v["prefix_length"]); ok2 && pl > 0 {
				prefixLen = int(pl)
			}
			if me, ok2 := toFloat64(v["max_expansions"]); ok2 && me > 0 {
				maxExpansions = int(me)
			}
			if tr, ok2 := v["transpositions"].(bool); ok2 {
				transpositions = tr
			}
		default:
			target = scalarToString(v)
		}

		out := make(scoredSet)
		if target == "" {
			return out, nil
		}

		maxDist := resolveFuzziness(fuzz, target)
		targetRunes := []rune(target)
		lowerTarget := strings.ToLower(target)
		lowerRunes := []rune(lowerTarget)

		matchesPrefix := func(candRunes, tgtRunes []rune) bool {
			if prefixLen <= 0 {
				return true
			}
			if len(candRunes) < prefixLen || len(tgtRunes) < prefixLen {
				return false
			}
			for i := 0; i < prefixLen; i++ {
				if candRunes[i] != tgtRunes[i] {
					return false
				}
			}
			return true
		}

		// 1. Check keyword index if present for this field.
		if fm := idx.keywordIndex[field]; fm != nil {
			expansions := 0
			for k, set := range fm {
				if !matchesPrefix([]rune(k), targetRunes) {
					continue
				}
				dist := editDistanceOpt(target, k, maxDist, transpositions)
				if dist <= maxDist {
					sc := boost / float64(dist+1)
					for docID := range set {
						if sc > out[docID] {
							out[docID] = sc
						}
					}
					expansions++
					if expansions >= maxExpansions {
						break
					}
				}
			}
		}

		// 2. Check inverted index terms (lowercased).
		if tm := idx.inverted[field]; tm != nil {
			expansions := 0
			if pl := tm[lowerTarget]; pl != nil {
				bp := newBM25Params(idx, field, len(pl.Postings), boost)
				for docID, p := range pl.Postings {
					sc := bp.score(idx, field, docID, p.Freq)
					if sc > out[docID] {
						out[docID] = sc
					}
				}
				expansions++
			}
			if maxDist > 0 && expansions < maxExpansions {
				for candTerm, pl := range tm {
					if candTerm == lowerTarget {
						continue
					}
					if !matchesPrefix([]rune(candTerm), lowerRunes) {
						continue
					}
					dist := editDistanceOpt(lowerTarget, candTerm, maxDist, transpositions)
					if dist <= maxDist {
						bp := newBM25Params(idx, field, len(pl.Postings), boost/float64(dist+1))
						for docID, p := range pl.Postings {
							sc := bp.score(idx, field, docID, p.Freq)
							if sc > out[docID] {
								out[docID] = sc
							}
						}
						expansions++
						if expansions >= maxExpansions {
							break
						}
					}
				}
			}
		}
		return out, nil
	}
	return make(scoredSet), nil
}
