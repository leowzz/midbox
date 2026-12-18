package es

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// bm25Params holds precomputed per-(field, term) BM25 constants hoisted outside the posting loop.
type bm25Params struct {
	idfK1Plus1   float64
	k1OneMinusB  float64
	k1BOverAvgdl float64
}

func newBM25Params(idx *Index, field string, df int, boost float64) bm25Params {
	N := float64(len(idx.idToDoc))
	if N <= 0 {
		return bm25Params{}
	}
	idf := math.Log(1.0 + (N-float64(df)+0.5)/(float64(df)+0.5))
	if idf < 0 {
		idf = 0
	}
	avgdl := 1.0
	if cnt := idx.fieldDocCount[field]; cnt > 0 && idx.fieldTotalLen[field] > 0 {
		avgdl = float64(idx.fieldTotalLen[field]) / float64(cnt)
	}
	return bm25Params{
		idfK1Plus1:   idf * (bm25K1 + 1.0) * boost,
		k1OneMinusB:  bm25K1 * (1.0 - bm25B),
		k1BOverAvgdl: bm25K1 * bm25B / avgdl,
	}
}

func (bp bm25Params) score(idx *Index, field string, docID uint32, tf int) float64 {
	if bp.idfK1Plus1 <= 0 {
		return 0
	}
	dl := 1.0
	if doc := idx.idToDoc[docID]; doc != nil {
		if l := doc.DocLens[field]; l > 0 {
			dl = float64(l)
		}
	}
	f := float64(tf)
	denom := f + bp.k1OneMinusB + bp.k1BOverAvgdl*dl
	if denom <= 0 {
		return 0
	}
	return bp.idfK1Plus1 * f / denom
}

// bm25TermScore computes Lucene-compatible BM25 score for (field, term) on a posting.
func bm25TermScore(idx *Index, field string, df int, docID uint32, tf int) float64 {
	return newBM25Params(idx, field, df, 1.0).score(idx, field, docID, tf)
}

func evalMatchLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("match query requires a field object")
	}
	for field, val := range body {
		var queryStr string
		operator := "or"
		var fuzz any
		boost := 1.0
		var minShould any

		switch v := val.(type) {
		case map[string]any:
			queryStr = scalarToString(v["query"])
			if op, ok := v["operator"].(string); ok && strings.EqualFold(op, "and") {
				operator = "and"
			}
			fuzz = v["fuzziness"]
			if b, ok := toFloat64(v["boost"]); ok {
				boost = b
			}
			minShould = v["minimum_should_match"]
		default:
			queryStr = scalarToString(v)
		}

		return matchFieldLocked(idx, field, queryStr, operator, fuzz, boost, minShould), nil
	}
	return make(scoredSet), nil
}

func matchFieldLocked(idx *Index, field, queryStr, operator string, fuzz any, boost float64, minShould any) scoredSet {
	out := make(scoredSet)
	if strings.TrimSpace(queryStr) == "" {
		return out
	}

	// If field is keyword/date/numeric/boolean, match exact keyword index.
	ftype := idx.mapping.FieldType(field)
	if ftype != "" && ftype != "text" {
		if fm := idx.keywordIndex[field]; fm != nil {
			if set := fm[queryStr]; set != nil {
				for docID := range set {
					out[docID] = boost
				}
			}
		}
		return out
	}

	qTokens := AnalyzeQuery(queryStr)
	if len(qTokens) == 0 {
		return out
	}

	// Deduplicate query terms while keeping order.
	seen := make(map[string]struct{}, len(qTokens))
	terms := make([]string, 0, len(qTokens))
	for _, t := range qTokens {
		if _, ok := seen[t.Term]; !ok {
			seen[t.Term] = struct{}{}
			terms = append(terms, t.Term)
		}
	}

	termMap := idx.inverted[field]
	if len(termMap) == 0 {
		return out
	}

	if len(terms) == 1 && resolveFuzziness(fuzz, terms[0]) == 0 {
		pl := termMap[terms[0]]
		if pl == nil {
			return out
		}
		bp := newBM25Params(idx, field, len(pl.Postings), boost)
		out = make(scoredSet, len(pl.Postings))
		for docID, p := range pl.Postings {
			out[docID] = bp.score(idx, field, docID, p.Freq)
		}
		return out
	}

	required := 1
	if operator == "and" {
		required = len(terms)
	} else if minShould != nil {
		required = resolveMinShouldMatch(minShould, len(terms))
	}

	// Fast path: default OR match (required <= 1) with no fuzziness accumulates directly into one pre-sized scoredSet.
	if required <= 1 {
		allExact := true
		estCap := 0
		for _, qt := range terms {
			if resolveFuzziness(fuzz, qt) > 0 {
				allExact = false
				break
			}
			if pl := termMap[qt]; pl != nil && len(pl.Postings) > estCap {
				estCap = len(pl.Postings)
			}
		}
		if allExact {
			out = make(scoredSet, estCap)
			for _, qt := range terms {
				if pl := termMap[qt]; pl != nil {
					bp := newBM25Params(idx, field, len(pl.Postings), boost)
					for docID, p := range pl.Postings {
						out[docID] += bp.score(idx, field, docID, p.Freq)
					}
				}
			}
			return out
		}
	}

	estCap := 0
	for _, qt := range terms {
		if pl := termMap[qt]; pl != nil && len(pl.Postings) > estCap {
			estCap = len(pl.Postings)
		}
	}
	docScores := make(map[uint32]float64, estCap)
	docMatchedTerms := make(map[uint32]int, estCap)

	for _, qt := range terms {
		maxDist := resolveFuzziness(fuzz, qt)
		if maxDist == 0 {
			if pl := termMap[qt]; pl != nil {
				bp := newBM25Params(idx, field, len(pl.Postings), 1.0)
				for docID, p := range pl.Postings {
					docScores[docID] += bp.score(idx, field, docID, p.Freq)
					docMatchedTerms[docID]++
				}
			}
			continue
		}

		// Collect matching postings (exact + fuzzy expansion).
		matchedInTerm := make(map[uint32]float64)
		if pl := termMap[qt]; pl != nil {
			bp := newBM25Params(idx, field, len(pl.Postings), 1.0)
			for docID, p := range pl.Postings {
				sc := bp.score(idx, field, docID, p.Freq)
				if sc > matchedInTerm[docID] {
					matchedInTerm[docID] = sc
				}
			}
		}
		for candTerm, pl := range termMap {
			if candTerm == qt {
				continue
			}
			dist := editDistance(qt, candTerm, maxDist)
			if dist <= maxDist {
				bp := newBM25Params(idx, field, len(pl.Postings), 1.0/float64(dist+1))
				for docID, p := range pl.Postings {
					sc := bp.score(idx, field, docID, p.Freq)
					if sc > matchedInTerm[docID] {
						matchedInTerm[docID] = sc
					}
				}
			}
		}

		for docID, sc := range matchedInTerm {
			docScores[docID] += sc
			docMatchedTerms[docID]++
		}
	}

	out = make(scoredSet, len(docScores))
	for docID, sc := range docScores {
		if docMatchedTerms[docID] >= required {
			out[docID] = sc * boost
		}
	}
	return out
}

func evalMatchPhraseLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok || len(body) == 0 {
		return nil, fmt.Errorf("match_phrase requires a field object")
	}
	for field, val := range body {
		var queryStr string
		slop := 0
		boost := 1.0
		switch v := val.(type) {
		case map[string]any:
			queryStr = scalarToString(v["query"])
			if s, ok := toFloat64(v["slop"]); ok && s > 0 {
				slop = int(s)
			}
			if b, ok := toFloat64(v["boost"]); ok {
				boost = b
			}
		default:
			queryStr = scalarToString(v)
		}
		return matchPhraseFieldLocked(idx, field, queryStr, slop, boost), nil
	}
	return make(scoredSet), nil
}

func matchPhraseFieldLocked(idx *Index, field, queryStr string, slop int, boost float64) scoredSet {
	out := make(scoredSet)
	qTokens := AnalyzeQuery(queryStr)
	if len(qTokens) == 0 {
		return out
	}
	termMap := idx.inverted[field]
	if len(termMap) == 0 {
		return out
	}

	// Single-token phrase behaves like exact term BM25.
	if len(qTokens) == 1 {
		pl := termMap[qTokens[0].Term]
		if pl == nil {
			return out
		}
		df := len(pl.Postings)
		for docID, p := range pl.Postings {
			out[docID] = bm25TermScore(idx, field, df, docID, p.Freq) * boost
		}
		return out
	}

	// Gather posting lists for all phrase tokens; every token must exist in the doc.
	pls := make([]*PostingList, len(qTokens))
	for i, qt := range qTokens {
		pl := termMap[qt.Term]
		if pl == nil || len(pl.Postings) == 0 {
			return out
		}
		pls[i] = pl
	}

	// Iterate over docs in the rarest posting list for speed.
	rarestIdx := 0
	for i := 1; i < len(pls); i++ {
		if len(pls[i].Postings) < len(pls[rarestIdx].Postings) {
			rarestIdx = i
		}
	}

	for docID := range pls[rarestIdx].Postings {
		allPresent := true
		posLists := make([][]int, len(qTokens))
		for i, pl := range pls {
			p, ok := pl.Postings[docID]
			if !ok {
				allPresent = false
				break
			}
			posLists[i] = p.Positions
		}
		if !allPresent {
			continue
		}

		// Verify sequential positions (allowing optional slop).
		if phrasePositionsMatch(posLists, qTokens, slop) {
			var score float64
			for _, pl := range pls {
				p := pl.Postings[docID]
				score += bm25TermScore(idx, field, len(pl.Postings), docID, p.Freq)
			}
			out[docID] = score * boost
		}
	}
	return out
}

func phrasePositionsMatch(posLists [][]int, qTokens []Token, slop int) bool {
	// DFS over starting positions of token 0.
	var matchFrom func(idx int, prevPos int, prevQPos int) bool
	matchFrom = func(tokIdx int, prevPos int, prevQPos int) bool {
		if tokIdx == len(posLists) {
			return true
		}
		expectedDelta := qTokens[tokIdx].Pos - prevQPos
		for _, pos := range posLists[tokIdx] {
			actualDelta := pos - prevPos
			if slop == 0 {
				if actualDelta == expectedDelta {
					if matchFrom(tokIdx+1, pos, qTokens[tokIdx].Pos) {
						return true
					}
				}
			} else {
				diff := actualDelta - expectedDelta
				if diff < 0 {
					diff = -diff
				}
				if actualDelta >= 0 && diff <= slop {
					if matchFrom(tokIdx+1, pos, qTokens[tokIdx].Pos) {
						return true
					}
				}
			}
		}
		return false
	}

	for _, startPos := range posLists[0] {
		if matchFrom(1, startPos, qTokens[0].Pos) {
			return true
		}
	}
	return false
}

type fieldBoost struct {
	field string
	boost float64
}

func resolveFieldPatterns(idx *Index, rawFields []string) []fieldBoost {
	if len(rawFields) == 0 {
		// Default: all indexed text fields.
		res := make([]fieldBoost, 0, len(idx.inverted))
		for f := range idx.inverted {
			res = append(res, fieldBoost{field: f, boost: 1.0})
		}
		return res
	}
	var out []fieldBoost
	seen := make(map[string]float64)
	for _, spec := range rawFields {
		field := spec
		boost := 1.0
		if caret := strings.IndexByte(spec, '^'); caret >= 0 {
			field = spec[:caret]
			if b, err := strconv.ParseFloat(spec[caret+1:], 64); err == nil && b > 0 {
				boost = b
			}
		}
		if strings.ContainsAny(field, "*?") {
			for f := range idx.inverted {
				if matchGlob(field, f) {
					if prev, ok := seen[f]; !ok || boost > prev {
						seen[f] = boost
					}
				}
			}
		} else {
			if prev, ok := seen[field]; !ok || boost > prev {
				seen[field] = boost
			}
		}
	}
	for f, b := range seen {
		out = append(out, fieldBoost{field: f, boost: b})
	}
	return out
}

func evalMultiMatchLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("multi_match must be an object")
	}
	queryStr := scalarToString(body["query"])
	if strings.TrimSpace(queryStr) == "" {
		return make(scoredSet), nil
	}
	var rawFields []string
	if fl, ok := body["fields"].([]any); ok {
		for _, item := range fl {
			if s, ok2 := item.(string); ok2 {
				rawFields = append(rawFields, s)
			}
		}
	}
	matchType, _ := body["type"].(string)
	if matchType == "" {
		matchType = "best_fields"
	}
	operator := "or"
	if op, ok := body["operator"].(string); ok && strings.EqualFold(op, "and") {
		operator = "and"
	}
	fuzz := body["fuzziness"]
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}
	tieBreaker := 0.0
	if tb, ok := toFloat64(body["tie_breaker"]); ok {
		tieBreaker = tb
	}

	fields := resolveFieldPatterns(idx, rawFields)
	if len(fields) == 0 {
		return make(scoredSet), nil
	}

	out := make(scoredSet)
	maxPerDoc := make(map[uint32]float64)
	sumOther := make(map[uint32]float64)

	for _, fb := range fields {
		var sub scoredSet
		switch matchType {
		case "phrase", "phrase_prefix":
			sub = matchPhraseFieldLocked(idx, fb.field, queryStr, 0, fb.boost)
		default:
			sub = matchFieldLocked(idx, fb.field, queryStr, operator, fuzz, fb.boost, nil)
		}
		for docID, sc := range sub {
			if matchType == "most_fields" || matchType == "cross_fields" {
				out[docID] += sc
			} else {
				if prev, ok := maxPerDoc[docID]; ok {
					if sc > prev {
						sumOther[docID] += prev
						maxPerDoc[docID] = sc
					} else {
						sumOther[docID] += sc
					}
				} else {
					maxPerDoc[docID] = sc
				}
			}
		}
	}

	if matchType != "most_fields" && matchType != "cross_fields" {
		for docID, m := range maxPerDoc {
			out[docID] = (m + tieBreaker*sumOther[docID]) * boost
		}
	} else {
		for docID, s := range out {
			out[docID] = s * boost
		}
	}
	return out, nil
}
