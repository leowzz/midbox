package es

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// SearchRequest represents an Elasticsearch _search JSON payload.
type SearchRequest struct {
	Query          map[string]any `json:"query,omitempty"`
	From           int            `json:"from,omitempty"`
	Size           *int           `json:"size,omitempty"`
	Sort           any            `json:"sort,omitempty"`
	Source         any            `json:"_source,omitempty"`
	Highlight      map[string]any `json:"highlight,omitempty"`
	Aggs           map[string]any `json:"aggs,omitempty"`
	Aggregations   map[string]any `json:"aggregations,omitempty"`
	TrackTotalHits any            `json:"track_total_hits,omitempty"`
}

type matchedDoc struct {
	indexName string
	doc       *StoredDoc
	score     float64
}

type scoredSet map[uint32]float64

// ExecuteSearch executes a search request across one or more indices.
func ExecuteSearch(indices []*Index, req SearchRequest, defaultSize int) (map[string]any, error) {
	start := time.Now()

	size := defaultSize
	if size <= 0 {
		size = 10
	}
	if req.Size != nil {
		size = *req.Size
		if size < 0 {
			size = 0
		}
	}
	from := req.From
	if from < 0 {
		from = 0
	}

	query := req.Query
	if len(query) == 0 {
		query = map[string]any{"match_all": map[string]any{}}
	}

	var allMatches []matchedDoc
	isSimpleMatchAll := isPlainMatchAll(query)
	for _, idx := range indices {
		idx.mu.RLock()
		if isSimpleMatchAll {
			if allMatches == nil {
				allMatches = make([]matchedDoc, 0, len(idx.idToDoc))
			}
			for _, doc := range idx.idToDoc {
				allMatches = append(allMatches, matchedDoc{
					indexName: idx.name,
					doc:       doc,
					score:     1.0,
				})
			}
			idx.mu.RUnlock()
			continue
		}
		scores, err := evalQueryLocked(idx, query)
		if err != nil {
			idx.mu.RUnlock()
			return nil, err
		}
		if allMatches == nil {
			allMatches = make([]matchedDoc, 0, len(scores))
		}
		for internalID, sc := range scores {
			if doc, ok := idx.idToDoc[internalID]; ok {
				allMatches = append(allMatches, matchedDoc{
					indexName: idx.name,
					doc:       doc,
					score:     sc,
				})
			}
		}
		idx.mu.RUnlock()
	}

	totalHits := len(allMatches)
	var maxScore any
	if totalHits > 0 {
		if isSimpleMatchAll {
			maxScore = 1.0
		} else {
			ms := allMatches[0].score
			for _, m := range allMatches[1:] {
				if m.score > ms {
					ms = m.score
				}
			}
			maxScore = roundScore(ms)
		}
	}

	// Execute aggregations over all matched documents before pagination.
	aggSpecs := req.Aggs
	if len(aggSpecs) == 0 {
		aggSpecs = req.Aggregations
	}
	var aggResults map[string]any
	if len(aggSpecs) > 0 {
		aggResults = executeAggs(allMatches, aggSpecs)
	}

	// Sort and slice only when hits are requested.
	var sortSpecs []sortSpec
	var page []matchedDoc
	if size > 0 && from < len(allMatches) {
		sortSpecs = parseSortSpecs(req.Sort)
		sortMatches(allMatches, sortSpecs)
		end := from + size
		if end > len(allMatches) {
			end = len(allMatches)
		}
		page = allMatches[from:end]
	}

	// Prepare highlight terms if requested.
	var hlSpec *highlightConfig
	if len(req.Highlight) > 0 {
		hlSpec = parseHighlightConfig(req.Highlight, query)
	}

	// Build hits array.
	hitsList := make([]map[string]any, 0, len(page))
	for _, m := range page {
		hit := map[string]any{
			"_index": m.indexName,
			"_id":    m.doc.ID,
			"_score": roundScore(m.score),
		}
		if src, include := applySourceFilter(m.doc.Source, req.Source); include {
			hit["_source"] = src
		}
		if hlSpec != nil {
			if hl := buildHighlight(m.doc, hlSpec); len(hl) > 0 {
				hit["highlight"] = hl
			}
		}
		if len(sortSpecs) > 0 && !(len(sortSpecs) == 1 && sortSpecs[0].field == "_score") {
			sortVals := make([]any, len(sortSpecs))
			for i, sp := range sortSpecs {
				sortVals[i] = extractSortDisplayValue(m, sp)
			}
			hit["sort"] = sortVals
		}
		hitsList = append(hitsList, hit)
	}

	relation := "eq"
	reportedTotal := totalHits
	if b, ok := req.TrackTotalHits.(bool); ok && !b && totalHits > 10000 {
		reportedTotal = 10000
		relation = "gte"
	} else if lim, ok := toFloat64(req.TrackTotalHits); ok && lim > 0 && totalHits > int(lim) {
		reportedTotal = int(lim)
		relation = "gte"
	}

	resp := map[string]any{
		"took":      time.Since(start).Milliseconds(),
		"timed_out": false,
		"_shards": map[string]any{
			"total":      max(1, len(indices)),
			"successful": max(1, len(indices)),
			"skipped":    0,
			"failed":     0,
		},
		"hits": map[string]any{
			"total": map[string]any{
				"value":    reportedTotal,
				"relation": relation,
			},
			"max_score": maxScore,
			"hits":      hitsList,
		},
	}
	if len(aggResults) > 0 {
		resp["aggregations"] = aggResults
	}
	return resp, nil
}

func isPlainMatchAll(q map[string]any) bool {
	if len(q) != 1 {
		return false
	}
	raw, ok := q["match_all"]
	if !ok {
		return false
	}
	if obj, ok := raw.(map[string]any); ok {
		if b, hasBoost := obj["boost"]; hasBoost {
			if fv, ok2 := toFloat64(b); ok2 && fv != 1.0 {
				return false
			}
		}
	}
	return true
}

func roundScore(s float64) float64 {
	if math.IsNaN(s) || math.IsInf(s, 0) {
		return 0
	}
	return math.Round(s*1e6) / 1e6
}

// evalQueryLocked evaluates a single ES query clause against an index (caller holds idx.mu.RLock).
func evalQueryLocked(idx *Index, q map[string]any) (scoredSet, error) {
	if len(q) == 0 {
		return evalMatchAllLocked(idx, 1.0), nil
	}

	for qType, rawBody := range q {
		switch qType {
		case "match_all":
			boost := 1.0
			if obj, ok := rawBody.(map[string]any); ok {
				if b, ok2 := toFloat64(obj["boost"]); ok2 {
					boost = b
				}
			}
			return evalMatchAllLocked(idx, boost), nil

		case "match_none":
			return make(scoredSet), nil

		case "match":
			return evalMatchLocked(idx, rawBody)

		case "match_phrase":
			return evalMatchPhraseLocked(idx, rawBody)

		case "multi_match":
			return evalMultiMatchLocked(idx, rawBody)

		case "term":
			return evalTermLocked(idx, rawBody)

		case "terms":
			return evalTermsLocked(idx, rawBody)

		case "range":
			return evalRangeLocked(idx, rawBody)

		case "prefix":
			return evalPrefixLocked(idx, rawBody)

		case "wildcard":
			return evalWildcardLocked(idx, rawBody)

		case "regexp":
			return evalRegexpLocked(idx, rawBody)

		case "exists":
			return evalExistsLocked(idx, rawBody)

		case "ids":
			return evalIDsLocked(idx, rawBody)

		case "query_string":
			return evalQueryStringLocked(idx, rawBody)

		case "bool":
			return evalBoolLocked(idx, rawBody)

		case "constant_score":
			obj, ok := rawBody.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("constant_score must be an object")
			}
			boost := 1.0
			if b, ok2 := toFloat64(obj["boost"]); ok2 {
				boost = b
			}
			filterQ, _ := obj["filter"].(map[string]any)
			res, err := evalQueryLocked(idx, filterQ)
			if err != nil {
				return nil, err
			}
			for id := range res {
				res[id] = boost
			}
			return res, nil

		default:
			return nil, fmt.Errorf("parsing_exception: unknown query [%s]", qType)
		}
	}
	return make(scoredSet), nil
}

func evalMatchAllLocked(idx *Index, boost float64) scoredSet {
	out := make(scoredSet, len(idx.idToDoc))
	for id := range idx.idToDoc {
		out[id] = boost
	}
	return out
}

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

// evalQueryStringLocked parses Lucene-style query_string expressions (and ?q= URL parameter).
func evalQueryStringLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("query_string must be an object")
	}
	qStr, _ := body["query"].(string)
	qStr = strings.TrimSpace(qStr)
	if qStr == "" || qStr == "*" || qStr == "*:*" {
		return evalMatchAllLocked(idx, 1.0), nil
	}

	defaultField, _ := body["default_field"].(string)
	var fields []string
	if fl, ok := body["fields"].([]any); ok {
		for _, item := range fl {
			if s, ok2 := item.(string); ok2 {
				fields = append(fields, s)
			}
		}
	}
	if len(fields) == 0 && defaultField != "" && defaultField != "*" {
		fields = []string{defaultField}
	}
	defaultOp := "OR"
	if op, ok := body["default_operator"].(string); ok && strings.EqualFold(op, "AND") {
		defaultOp = "AND"
	}

	built := parseQueryStringToDSL(qStr, fields, defaultOp)
	return evalQueryLocked(idx, built)
}

// parseQueryStringToDSL translates a Lucene query string into an equivalent ES Query DSL map.
func parseQueryStringToDSL(input string, defaultFields []string, defaultOp string) map[string]any {
	tokens := tokenizeQueryString(input)
	if len(tokens) == 0 {
		return map[string]any{"match_all": map[string]any{}}
	}

	var must []any
	var should []any
	var mustNot []any

	nextOp := defaultOp
	negateNext := false
	requireNext := false
	prevMustFromDefault := false

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if tok == "AND" {
			nextOp = "AND"
			prevMustFromDefault = false
			continue
		}
		if tok == "OR" {
			nextOp = "OR"
			// With default_operator=AND, `a OR b` must demote `a` from must -> should so either matches.
			if prevMustFromDefault && len(must) > 0 {
				should = append(should, must[len(must)-1])
				must = must[:len(must)-1]
				prevMustFromDefault = false
			}
			continue
		}
		if tok == "NOT" {
			negateNext = true
			prevMustFromDefault = false
			continue
		}

		prefix := byte(0)
		if len(tok) > 1 && (tok[0] == '+' || tok[0] == '-') {
			prefix = tok[0]
			tok = tok[1:]
		}

		clause := buildQueryStringClause(tok, defaultFields)
		if negateNext || prefix == '-' {
			mustNot = append(mustNot, clause)
			negateNext = false
			prevMustFromDefault = false
		} else if requireNext || prefix == '+' || nextOp == "AND" {
			// If previous clause was put into should and we just saw AND, promote it to must.
			if nextOp == "AND" && len(should) > 0 && len(must) == 0 {
				must = append(must, should[len(should)-1])
				should = should[:len(should)-1]
			}
			must = append(must, clause)
			prevMustFromDefault = !requireNext && prefix != '+' && defaultOp == "AND"
			requireNext = false
		} else {
			should = append(should, clause)
			prevMustFromDefault = false
		}
		nextOp = defaultOp
	}

	if len(must) == 1 && len(should) == 0 && len(mustNot) == 0 {
		return must[0].(map[string]any)
	}
	if len(should) == 1 && len(must) == 0 && len(mustNot) == 0 {
		return should[0].(map[string]any)
	}

	boolMap := make(map[string]any)
	if len(must) > 0 {
		boolMap["must"] = must
	}
	if len(should) > 0 {
		boolMap["should"] = should
	}
	if len(mustNot) > 0 {
		boolMap["must_not"] = mustNot
	}
	return map[string]any{"bool": boolMap}
}

func buildQueryStringClause(tok string, defaultFields []string) map[string]any {
	if tok == "*" || tok == "*:*" {
		return map[string]any{"match_all": map[string]any{}}
	}

	// Check field:value syntax (only if colon isn't inside quotes).
	if colon := strings.IndexByte(tok, ':'); colon > 0 && tok[0] != '"' {
		field := tok[:colon]
		val := tok[colon+1:]

		// Range syntax: [a TO b] or {a TO b}
		if len(val) >= 2 && (val[0] == '[' || val[0] == '{') && (val[len(val)-1] == ']' || val[len(val)-1] == '}') {
			incLow := val[0] == '['
			incHigh := val[len(val)-1] == ']'
			inner := strings.TrimSpace(val[1 : len(val)-1])
			parts := strings.Split(inner, " TO ")
			if len(parts) == 2 {
				cond := make(map[string]any)
				lo := strings.TrimSpace(parts[0])
				hi := strings.TrimSpace(parts[1])
				if lo != "*" && lo != "" {
					if incLow {
						cond["gte"] = parseAutoScalar(lo)
					} else {
						cond["gt"] = parseAutoScalar(lo)
					}
				}
				if hi != "*" && hi != "" {
					if incHigh {
						cond["lte"] = parseAutoScalar(hi)
					} else {
						cond["lt"] = parseAutoScalar(hi)
					}
				}
				return map[string]any{"range": map[string]any{field: cond}}
			}
		}

		// Comparison syntax: >=, <=, >, <
		for _, op := range []struct {
			pfx string
			key string
		}{
			{">=", "gte"}, {"<=", "lte"}, {">", "gt"}, {"<", "lt"},
		} {
			if strings.HasPrefix(val, op.pfx) {
				v := strings.TrimPrefix(val, op.pfx)
				return map[string]any{"range": map[string]any{field: map[string]any{op.key: parseAutoScalar(v)}}}
			}
		}

		if len(val) >= 2 && val[0] == '"' && val[len(val)-1] == '"' {
			phrase := val[1 : len(val)-1]
			return map[string]any{"match_phrase": map[string]any{field: phrase}}
		}
		if strings.ContainsAny(val, "*?") {
			return map[string]any{"wildcard": map[string]any{field: map[string]any{"value": val, "case_insensitive": true}}}
		}
		return map[string]any{"match": map[string]any{field: val}}
	}

	// Bare phrase
	if len(tok) >= 2 && tok[0] == '"' && tok[len(tok)-1] == '"' {
		phrase := tok[1 : len(tok)-1]
		mm := map[string]any{"query": phrase, "type": "phrase"}
		if len(defaultFields) > 0 {
			fs := make([]any, len(defaultFields))
			for i, f := range defaultFields {
				fs[i] = f
			}
			mm["fields"] = fs
		}
		return map[string]any{"multi_match": mm}
	}

	mm := map[string]any{"query": tok}
	if len(defaultFields) > 0 {
		fs := make([]any, len(defaultFields))
		for i, f := range defaultFields {
			fs[i] = f
		}
		mm["fields"] = fs
	}
	return map[string]any{"multi_match": mm}
}

func parseAutoScalar(s string) any {
	s = strings.Trim(s, `"`)
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return f
	}
	return s
}

func tokenizeQueryString(input string) []string {
	var tokens []string
	var cur strings.Builder
	inQuote := false
	bracketDepth := 0

	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}

	for i := 0; i < len(input); i++ {
		ch := input[i]
		if ch == '"' {
			inQuote = !inQuote
			cur.WriteByte(ch)
			continue
		}
		if !inQuote {
			if ch == '[' || ch == '{' {
				bracketDepth++
				cur.WriteByte(ch)
				continue
			}
			if ch == ']' || ch == '}' {
				if bracketDepth > 0 {
					bracketDepth--
				}
				cur.WriteByte(ch)
				continue
			}
			if bracketDepth == 0 && (ch == '(' || ch == ')') {
				flush()
				continue
			}
			if bracketDepth == 0 && unicode.IsSpace(rune(ch)) {
				flush()
				continue
			}
		}
		cur.WriteByte(ch)
	}
	flush()
	return tokens
}

// --- Sorting ---

type sortSpec struct {
	field     string
	baseField string
	desc      bool
	missing   string // _last | _first
}

func parseSortSpecs(raw any) []sortSpec {
	if raw == nil {
		return []sortSpec{{field: "_score", baseField: "_score", desc: true, missing: "_last"}}
	}
	var items []any
	switch v := raw.(type) {
	case []any:
		items = v
	default:
		items = []any{v}
	}
	specs := make([]sortSpec, 0, len(items))
	for _, it := range items {
		switch s := it.(type) {
		case string:
			desc := s == "_score"
			specs = append(specs, sortSpec{field: s, baseField: strings.TrimSuffix(s, ".keyword"), desc: desc, missing: "_last"})
		case map[string]any:
			for field, cfg := range s {
				sp := sortSpec{field: field, baseField: strings.TrimSuffix(field, ".keyword"), desc: field == "_score", missing: "_last"}
				switch c := cfg.(type) {
				case string:
					sp.desc = strings.EqualFold(c, "desc")
				case map[string]any:
					if ord, ok := c["order"].(string); ok {
						sp.desc = strings.EqualFold(ord, "desc")
					}
					if miss, ok := c["missing"].(string); ok {
						sp.missing = miss
					}
				}
				specs = append(specs, sp)
			}
		}
	}
	if len(specs) == 0 {
		return []sortSpec{{field: "_score", baseField: "_score", desc: true, missing: "_last"}}
	}
	return specs
}

func sortMatches(matches []matchedDoc, specs []sortSpec) {
	sort.SliceStable(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		for _, sp := range specs {
			cmp := compareMatchField(a, b, sp)
			if cmp != 0 {
				return cmp < 0
			}
		}
		return a.doc.ID < b.doc.ID
	})
}

func compareMatchField(a, b matchedDoc, sp sortSpec) int {
	switch sp.field {
	case "_score":
		if a.score != b.score {
			if sp.desc {
				if a.score > b.score {
					return -1
				}
				return 1
			}
			if a.score < b.score {
				return -1
			}
			return 1
		}
		return 0
	case "_id":
		if a.doc.ID != b.doc.ID {
			if sp.desc {
				if a.doc.ID > b.doc.ID {
					return -1
				}
				return 1
			}
			if a.doc.ID < b.doc.ID {
				return -1
			}
			return 1
		}
		return 0
	case "_doc":
		if a.doc.InternalID != b.doc.InternalID {
			if sp.desc {
				if a.doc.InternalID > b.doc.InternalID {
					return -1
				}
				return 1
			}
			if a.doc.InternalID < b.doc.InternalID {
				return -1
			}
			return 1
		}
		return 0
	}

	va, oka := firstFieldValue(a.doc, sp.baseField)
	vb, okb := firstFieldValue(b.doc, sp.baseField)
	if !oka && !okb {
		return 0
	}
	if !oka {
		if sp.missing == "_first" {
			return -1
		}
		return 1
	}
	if !okb {
		if sp.missing == "_first" {
			return 1
		}
		return -1
	}

	cmp := compareScalars(va, vb)
	if sp.desc {
		return -cmp
	}
	return cmp
}

func firstFieldValue(doc *StoredDoc, field string) (any, bool) {
	vals := doc.Fields[field]
	if len(vals) == 0 {
		return nil, false
	}
	return vals[0], true
}

func extractSortDisplayValue(m matchedDoc, sp sortSpec) any {
	switch sp.field {
	case "_score":
		return roundScore(m.score)
	case "_id":
		return m.doc.ID
	case "_doc":
		return m.doc.InternalID
	}
	baseField := strings.TrimSuffix(sp.field, ".keyword")
	if v, ok := firstFieldValue(m.doc, baseField); ok {
		return v
	}
	return nil
}

func compareScalars(a, b any) int {
	if fa, oka := toFloat64(a); oka {
		if fb, okb := toFloat64(b); okb {
			if fa < fb {
				return -1
			}
			if fa > fb {
				return 1
			}
			return 0
		}
	}
	if sa, oka := a.(string); oka {
		if sb, okb := b.(string); okb {
			if ta, doka := parseDateValue(sa); doka {
				if tb, dokb := parseDateValue(sb); dokb {
					if ta.Before(tb) {
						return -1
					}
					if ta.After(tb) {
						return 1
					}
					return 0
				}
			}
			return strings.Compare(sa, sb)
		}
	}
	return strings.Compare(scalarToString(a), scalarToString(b))
}

// --- _source filtering ---

func applySourceFilter(source map[string]any, filter any) (map[string]any, bool) {
	if filter == nil {
		return deepCloneMap(source), true
	}
	switch f := filter.(type) {
	case bool:
		if !f {
			return nil, false
		}
		return deepCloneMap(source), true
	case string:
		return filterSourceMap(source, []string{f}, nil), true
	case []any:
		inc := toStringSlice(f)
		return filterSourceMap(source, inc, nil), true
	case map[string]any:
		inc := toStringSlice(f["includes"])
		exc := toStringSlice(f["excludes"])
		return filterSourceMap(source, inc, exc), true
	}
	return deepCloneMap(source), true
}

func toStringSlice(v any) []string {
	if v == nil {
		return nil
	}
	switch s := v.(type) {
	case string:
		return []string{s}
	case []any:
		out := make([]string, 0, len(s))
		for _, it := range s {
			if str, ok := it.(string); ok {
				out = append(out, str)
			}
		}
		return out
	case []string:
		return s
	}
	return nil
}

func filterSourceMap(src map[string]any, includes, excludes []string) map[string]any {
	out := make(map[string]any)
	var walk func(prefix string, m map[string]any) map[string]any
	walk = func(prefix string, m map[string]any) map[string]any {
		res := make(map[string]any)
		for k, v := range m {
			full := k
			if prefix != "" {
				full = prefix + "." + k
			}
			if sub, ok := v.(map[string]any); ok {
				if matchesAnyGlob(excludes, full) {
					continue
				}
				child := walk(full, sub)
				if len(child) > 0 {
					res[k] = child
				}
				continue
			}
			if len(includes) > 0 && !matchesAnyGlob(includes, full) {
				continue
			}
			if len(excludes) > 0 && matchesAnyGlob(excludes, full) {
				continue
			}
			res[k] = deepCloneAny(v)
		}
		return res
	}
	out = walk("", src)
	return out
}

func matchesAnyGlob(patterns []string, path string) bool {
	for _, p := range patterns {
		if matchGlob(p, path) {
			return true
		}
		// Allow top-level object name include to match its children.
		if strings.HasPrefix(path, p+".") {
			return true
		}
	}
	return false
}

// --- Highlighting ---

type highlightConfig struct {
	preTag        string
	postTag       string
	fragmentSize  int
	numFragments  int
	fields        []string
	termsByField  map[string]map[string]struct{}
	wildcardTerms map[string]struct{}
}

func parseHighlightConfig(raw map[string]any, query map[string]any) *highlightConfig {
	cfg := &highlightConfig{
		preTag:        "<em>",
		postTag:       "</em>",
		fragmentSize:  150,
		numFragments:  5,
		termsByField:  make(map[string]map[string]struct{}),
		wildcardTerms: make(map[string]struct{}),
	}
	if pre := toStringSlice(raw["pre_tags"]); len(pre) > 0 {
		cfg.preTag = pre[0]
	}
	if post := toStringSlice(raw["post_tags"]); len(post) > 0 {
		cfg.postTag = post[0]
	}
	if fs, ok := toFloat64(raw["fragment_size"]); ok && fs > 0 {
		cfg.fragmentSize = int(fs)
	}
	if nf, ok := toFloat64(raw["number_of_fragments"]); ok && nf > 0 {
		cfg.numFragments = int(nf)
	}
	if fields, ok := raw["fields"].(map[string]any); ok {
		for f := range fields {
			cfg.fields = append(cfg.fields, f)
		}
		sort.Strings(cfg.fields)
	}
	collectQueryTerms(query, cfg.termsByField, cfg.wildcardTerms)
	return cfg
}

func collectQueryTerms(q map[string]any, byField map[string]map[string]struct{}, wild map[string]struct{}) {
	if len(q) == 0 {
		return
	}
	addTerms := func(field string, text string) {
		toks := AnalyzeQuery(text)
		for _, t := range toks {
			if field == "" || strings.ContainsAny(field, "*?") {
				wild[t.Term] = struct{}{}
			} else {
				if byField[field] == nil {
					byField[field] = make(map[string]struct{})
				}
				byField[field][t.Term] = struct{}{}
			}
		}
	}

	for qType, raw := range q {
		switch qType {
		case "match", "match_phrase":
			if obj, ok := raw.(map[string]any); ok {
				for f, v := range obj {
					if m, ok2 := v.(map[string]any); ok2 {
						addTerms(f, scalarToString(m["query"]))
					} else {
						addTerms(f, scalarToString(v))
					}
				}
			}
		case "multi_match":
			if obj, ok := raw.(map[string]any); ok {
				qs := scalarToString(obj["query"])
				fl := toStringSlice(obj["fields"])
				if len(fl) == 0 {
					addTerms("*", qs)
				} else {
					for _, spec := range fl {
						f := spec
						if caret := strings.IndexByte(f, '^'); caret >= 0 {
							f = f[:caret]
						}
						addTerms(f, qs)
					}
				}
			}
		case "term":
			if obj, ok := raw.(map[string]any); ok {
				for f, v := range obj {
					if m, ok2 := v.(map[string]any); ok2 {
						addTerms(f, scalarToString(m["value"]))
					} else {
						addTerms(f, scalarToString(v))
					}
				}
			}
		case "query_string":
			if obj, ok := raw.(map[string]any); ok {
				qs, _ := obj["query"].(string)
				df, _ := obj["default_field"].(string)
				var fields []string
				if fl := toStringSlice(obj["fields"]); len(fl) > 0 {
					fields = fl
				} else if df != "" && df != "*" {
					fields = []string{df}
				}
				dsl := parseQueryStringToDSL(qs, fields, "OR")
				collectQueryTerms(dsl, byField, wild)
			}
		case "bool":
			if obj, ok := raw.(map[string]any); ok {
				for _, key := range []string{"must", "should", "filter"} {
					for _, cl := range parseClauseList(obj[key]) {
						collectQueryTerms(cl, byField, wild)
					}
				}
			}
		}
	}
}

type byteSpan struct {
	start int
	end   int
}

func buildHighlight(doc *StoredDoc, cfg *highlightConfig) map[string][]string {
	out := make(map[string][]string)

	targetFields := make([]string, 0)
	seenField := make(map[string]struct{})
	for _, spec := range cfg.fields {
		if strings.ContainsAny(spec, "*?") {
			for f := range doc.Fields {
				if matchGlob(spec, f) {
					if _, ok := seenField[f]; !ok {
						seenField[f] = struct{}{}
						targetFields = append(targetFields, f)
					}
				}
			}
		} else {
			if _, ok := seenField[spec]; !ok {
				seenField[spec] = struct{}{}
				targetFields = append(targetFields, spec)
			}
		}
	}

	for _, field := range targetFields {
		termSet := make(map[string]struct{})
		for t := range cfg.wildcardTerms {
			termSet[t] = struct{}{}
		}
		for t := range cfg.termsByField[field] {
			termSet[t] = struct{}{}
		}
		if len(termSet) == 0 {
			continue
		}

		var fragments []string
		for _, v := range doc.Fields[field] {
			str, ok := v.(string)
			if !ok || str == "" {
				continue
			}
			toks, _ := AnalyzeIndex(str)
			var spans []byteSpan
			for _, tok := range toks {
				if _, matched := termSet[tok.Term]; matched {
					spans = append(spans, byteSpan{start: tok.Start, end: tok.End})
				}
			}
			if len(spans) == 0 {
				continue
			}

			// Sort and merge overlapping/adjacent spans so CJK bigrams highlight cleanly as one unit.
			sort.Slice(spans, func(i, j int) bool {
				if spans[i].start == spans[j].start {
					return spans[i].end < spans[j].end
				}
				return spans[i].start < spans[j].start
			})
			merged := []byteSpan{spans[0]}
			for _, sp := range spans[1:] {
				last := &merged[len(merged)-1]
				if sp.start <= last.end {
					if sp.end > last.end {
						last.end = sp.end
					}
				} else {
					merged = append(merged, sp)
				}
			}

			// Render highlighted string.
			var sb strings.Builder
			cursor := 0
			for _, sp := range merged {
				if sp.start > cursor {
					sb.WriteString(str[cursor:sp.start])
				}
				sb.WriteString(cfg.preTag)
				sb.WriteString(str[sp.start:sp.end])
				sb.WriteString(cfg.postTag)
				cursor = sp.end
			}
			if cursor < len(str) {
				sb.WriteString(str[cursor:])
			}
			fragments = append(fragments, sb.String())
			if len(fragments) >= cfg.numFragments {
				break
			}
		}
		if len(fragments) > 0 {
			out[field] = fragments
		}
	}

	return out
}

// --- Aggregations ---

func executeAggs(docs []matchedDoc, specs map[string]any) map[string]any {
	out := make(map[string]any, len(specs))
	for name, rawSpec := range specs {
		spec, ok := rawSpec.(map[string]any)
		if !ok {
			continue
		}
		subSpecs, _ := spec["aggs"].(map[string]any)
		if len(subSpecs) == 0 {
			subSpecs, _ = spec["aggregations"].(map[string]any)
		}

		for aggType, rawBody := range spec {
			if aggType == "aggs" || aggType == "aggregations" || aggType == "meta" {
				continue
			}
			body, ok := rawBody.(map[string]any)
			if !ok {
				continue
			}
			switch aggType {
			case "terms":
				out[name] = aggTerms(docs, body, subSpecs)
			case "avg":
				out[name] = aggAvg(docs, body)
			case "sum":
				out[name] = aggSum(docs, body)
			case "min":
				out[name] = aggMin(docs, body)
			case "max":
				out[name] = aggMax(docs, body)
			case "stats":
				out[name] = aggStats(docs, body)
			case "cardinality":
				out[name] = aggCardinality(docs, body)
			case "histogram":
				out[name] = aggHistogram(docs, body, subSpecs)
			case "range":
				out[name] = aggRange(docs, body, subSpecs)
			}
			break
		}
	}
	return out
}

func aggFieldValues(doc *StoredDoc, field string) []any {
	if vals := doc.Fields[field]; len(vals) > 0 {
		return vals
	}
	base := strings.TrimSuffix(field, ".keyword")
	return doc.Fields[base]
}

func aggFieldValuesBase(doc *StoredDoc, field, base string) []any {
	if vals := doc.Fields[field]; len(vals) > 0 {
		return vals
	}
	if base != field {
		return doc.Fields[base]
	}
	return nil
}

func aggTerms(docs []matchedDoc, body map[string]any, subSpecs map[string]any) map[string]any {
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
			for k, v := range executeAggs(b.docs, subSpecs) {
				entry[k] = v
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{
		"doc_count_error_upper_bound": 0,
		"sum_other_doc_count":         sumOther,
		"buckets":                     resBuckets,
	}
}

func streamNumericStats(docs []matchedDoc, field string) (count int, minVal, maxVal, sum float64) {
	base := strings.TrimSuffix(field, ".keyword")
	for _, m := range docs {
		for _, v := range aggFieldValuesBase(m.doc, field, base) {
			f, ok := toFloat64(v)
			if !ok {
				continue
			}
			if count == 0 {
				minVal = f
				maxVal = f
			} else {
				if f < minVal {
					minVal = f
				}
				if f > maxVal {
					maxVal = f
				}
			}
			sum += f
			count++
		}
	}
	return count, minVal, maxVal, sum
}

func aggAvg(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	cnt, _, _, sum := streamNumericStats(docs, field)
	if cnt == 0 {
		return map[string]any{"value": nil}
	}
	return map[string]any{"value": sum / float64(cnt)}
}

func aggSum(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	_, _, _, sum := streamNumericStats(docs, field)
	return map[string]any{"value": sum}
}

func aggMin(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	cnt, mn, _, _ := streamNumericStats(docs, field)
	if cnt == 0 {
		return map[string]any{"value": nil}
	}
	return map[string]any{"value": mn}
}

func aggMax(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	cnt, _, mx, _ := streamNumericStats(docs, field)
	if cnt == 0 {
		return map[string]any{"value": nil}
	}
	return map[string]any{"value": mx}
}

func aggStats(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	cnt, mn, mx, sum := streamNumericStats(docs, field)
	if cnt == 0 {
		return map[string]any{
			"count": 0,
			"min":   nil,
			"max":   nil,
			"avg":   nil,
			"sum":   0.0,
		}
	}
	return map[string]any{
		"count": cnt,
		"min":   mn,
		"max":   mx,
		"avg":   sum / float64(cnt),
		"sum":   sum,
	}
}

func aggCardinality(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	seen := make(map[string]struct{})
	for _, m := range docs {
		for _, v := range aggFieldValues(m.doc, field) {
			seen[scalarToString(v)] = struct{}{}
		}
	}
	return map[string]any{"value": len(seen)}
}

func aggHistogram(docs []matchedDoc, body map[string]any, subSpecs map[string]any) map[string]any {
	field, _ := body["field"].(string)
	interval, ok := toFloat64(body["interval"])
	if !ok || interval <= 0 {
		return map[string]any{"buckets": []any{}}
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
		return map[string]any{"buckets": []any{}}
	}

	var keys []float64
	if minDocCount == 0 && (maxKey-minKey)/interval <= 1000 {
		for k := minKey; k <= maxKey+interval*1e-9; k += interval {
			// Normalize floating rounding error.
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
			for sk, sv := range executeAggs(bdocs, subSpecs) {
				entry[sk] = sv
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{"buckets": resBuckets}
}

func aggRange(docs []matchedDoc, body map[string]any, subSpecs map[string]any) map[string]any {
	field, _ := body["field"].(string)
	rawRanges, ok := body["ranges"].([]any)
	if !ok {
		return map[string]any{"buckets": []any{}}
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
			for sk, sv := range executeAggs(bdocs, subSpecs) {
				entry[sk] = sv
			}
		}
		resBuckets = append(resBuckets, entry)
	}

	return map[string]any{"buckets": resBuckets}
}
