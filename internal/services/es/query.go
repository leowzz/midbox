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
	"unicode/utf8"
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
	SearchAfter    []any          `json:"search_after,omitempty"`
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

type searchExecutionResult struct {
	response  map[string]any
	allHits   []map[string]any
	batchSize int
	totalHits int
	relation  string
	maxScore  any
	shards    int
}

// ExecuteSearch executes a search request across one or more indices.
func ExecuteSearch(indices []*Index, req SearchRequest, defaultSize int) (map[string]any, error) {
	res, err := executeSearchCore(indices, req, defaultSize, false)
	if err != nil {
		return nil, err
	}
	return res.response, nil
}

func executeSearchCore(indices []*Index, req SearchRequest, defaultSize int, materializeAll bool) (*searchExecutionResult, error) {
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

	// Validate search_after constraints upfront.
	var sortSpecs []sortSpec
	if req.Sort != nil {
		sortSpecs = parseSortSpecs(req.Sort)
	}
	if len(req.SearchAfter) > 0 {
		if req.From > 0 {
			return nil, fmt.Errorf("illegal_argument_exception: [from] parameter cannot be used in conjunction with [search_after]")
		}
		if req.Sort == nil || len(sortSpecs) == 0 {
			return nil, fmt.Errorf("illegal_argument_exception: [search_after] requires [sort] to be specified")
		}
		if len(req.SearchAfter) != len(sortSpecs) {
			return nil, fmt.Errorf("illegal_argument_exception: [search_after] has %d values but [sort] has %d fields", len(req.SearchAfter), len(sortSpecs))
		}
	}

	// Validate aggregation definitions upfront (catches unknown aggs even when totalHits == 0).
	aggSpecs := req.Aggs
	if len(aggSpecs) == 0 {
		aggSpecs = req.Aggregations
	}
	if len(aggSpecs) > 0 {
		if err := validateAggSpecs(aggSpecs); err != nil {
			return nil, err
		}
	}

	query := req.Query
	if len(query) == 0 {
		query = map[string]any{"match_all": map[string]any{}}
	}

	idxMap := make(map[string]*Index, len(indices))
	var allMatches []matchedDoc
	isSimpleMatchAll := isPlainMatchAll(query)
	for _, idx := range indices {
		idxMap[idx.name] = idx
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

	// Execute aggregations over all matched documents before pagination/search_after.
	var aggResults map[string]any
	if len(aggSpecs) > 0 {
		var err error
		aggResults, err = executeAggs(allMatches, aggSpecs, idxMap)
		if err != nil {
			return nil, err
		}
	}

	// Prepare highlight terms if requested.
	var hlSpec *highlightConfig
	if len(req.Highlight) > 0 {
		hlSpec = parseHighlightConfig(req.Highlight, query)
	}

	emitSort := req.Sort != nil
	buildHit := func(m matchedDoc) map[string]any {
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
		if emitSort && len(sortSpecs) > 0 {
			sortVals := make([]any, len(sortSpecs))
			for i, sp := range sortSpecs {
				sortVals[i] = extractSortDisplayValue(m, sp)
			}
			hit["sort"] = sortVals
		}
		return hit
	}

	// Sort and slice when hits are requested or when materializing all hits for scroll.
	var hitsList []map[string]any
	var allHits []map[string]any
	if (size > 0 || materializeAll) && len(allMatches) > 0 {
		if len(sortSpecs) == 0 {
			sortSpecs = parseSortSpecs(req.Sort)
		}
		sortMatches(allMatches, sortSpecs)

		candidates := allMatches
		if len(req.SearchAfter) > 0 {
			after := make([]matchedDoc, 0, len(candidates))
			for _, m := range candidates {
				if compareMatchToSearchAfter(m, sortSpecs, req.SearchAfter) > 0 {
					after = append(after, m)
				}
			}
			candidates = after
		}

		if materializeAll {
			if from < len(candidates) {
				rem := candidates[from:]
				allHits = make([]map[string]any, len(rem))
				for i, m := range rem {
					allHits[i] = buildHit(m)
				}
			} else {
				allHits = []map[string]any{}
			}
			end := size
			if end > len(allHits) {
				end = len(allHits)
			}
			hitsList = allHits[:end]
		} else if size > 0 && from < len(candidates) {
			end := from + size
			if end > len(candidates) {
				end = len(candidates)
			}
			page := candidates[from:end]
			hitsList = make([]map[string]any, len(page))
			for i, m := range page {
				hitsList[i] = buildHit(m)
			}
		}
	}
	if hitsList == nil {
		hitsList = []map[string]any{}
	}
	if materializeAll && allHits == nil {
		allHits = []map[string]any{}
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

	shards := max(1, len(indices))
	resp := map[string]any{
		"took":      time.Since(start).Milliseconds(),
		"timed_out": false,
		"_shards": map[string]any{
			"total":      shards,
			"successful": shards,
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
	return &searchExecutionResult{
		response:  resp,
		allHits:   allHits,
		batchSize: size,
		totalHits: reportedTotal,
		relation:  relation,
		maxScore:  maxScore,
		shards:    shards,
	}, nil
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

		case "simple_query_string":
			return evalSimpleQueryStringLocked(idx, rawBody)

		case "fuzzy":
			return evalFuzzyLocked(idx, rawBody)

		case "nested":
			return evalNestedLocked(idx, rawBody)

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

// --- simple_query_string ---

type sqsTokenKind uint8

const (
	sqsTokTerm sqsTokenKind = iota
	sqsTokPhrase
	sqsTokPrefix
	sqsTokOr
	sqsTokAnd
	sqsTokLParen
	sqsTokRParen
)

type sqsToken struct {
	kind      sqsTokenKind
	text      string
	unaryPlus bool
	unaryNot  bool
}

func tokenizeSimpleQueryString(input string) []sqsToken {
	var tokens []sqsToken
	i := 0
	n := len(input)

	peekIsOpBreak := func(pos int) bool {
		if pos >= n {
			return true
		}
		r, _ := utf8.DecodeRuneInString(input[pos:])
		return unicode.IsSpace(r) || r == '|' || r == ')'
	}

	for i < n {
		// Skip whitespace (decoding full UTF-8 runes so CJK continuation bytes like 0xA0/0x85 are never corrupted).
		for i < n {
			r, sz := utf8.DecodeRuneInString(input[i:])
			if !unicode.IsSpace(r) {
				break
			}
			i += sz
		}
		if i >= n {
			break
		}

		ch := input[i]
		if ch == '|' {
			tokens = append(tokens, sqsToken{kind: sqsTokOr})
			i++
			continue
		}
		if ch == ')' {
			tokens = append(tokens, sqsToken{kind: sqsTokRParen})
			i++
			continue
		}
		if ch == '(' {
			tokens = append(tokens, sqsToken{kind: sqsTokLParen})
			i++
			continue
		}

		// Check standalone binary '+' vs unary prefix '+' / '-'
		unaryPlus := false
		unaryNot := false
		if ch == '+' {
			if peekIsOpBreak(i + 1) {
				tokens = append(tokens, sqsToken{kind: sqsTokAnd})
				i++
				continue
			}
			unaryPlus = true
			i++
		} else if ch == '-' {
			if peekIsOpBreak(i + 1) {
				// Standalone '-' is ignored in simple_query_string.
				i++
				continue
			}
			unaryNot = true
			i++
		}

		if i >= n {
			break
		}

		// Group with optional prefix modifier: +( ... ) or -( ... )
		if input[i] == '(' {
			tokens = append(tokens, sqsToken{kind: sqsTokLParen, unaryPlus: unaryPlus, unaryNot: unaryNot})
			i++
			continue
		}

		// Quoted phrase: "..."
		if input[i] == '"' {
			i++
			start := i
			for i < n && input[i] != '"' {
				i++
			}
			phrase := input[start:i]
			if i < n && input[i] == '"' {
				i++
			}
			if strings.TrimSpace(phrase) != "" {
				tokens = append(tokens, sqsToken{
					kind:      sqsTokPhrase,
					text:      phrase,
					unaryPlus: unaryPlus,
					unaryNot:  unaryNot,
				})
			}
			continue
		}

		// Word or prefix* (decoding full UTF-8 runes).
		start := i
		for i < n {
			r, sz := utf8.DecodeRuneInString(input[i:])
			if unicode.IsSpace(r) || r == '|' || r == '(' || r == ')' || r == '"' {
				break
			}
			i += sz
		}
		word := input[start:i]
		if word == "" {
			continue
		}
		if strings.HasSuffix(word, "*") && len(word) > 1 {
			pfx := strings.TrimRight(word, "*")
			if pfx != "" {
				tokens = append(tokens, sqsToken{
					kind:      sqsTokPrefix,
					text:      pfx,
					unaryPlus: unaryPlus,
					unaryNot:  unaryNot,
				})
				continue
			}
		}
		tokens = append(tokens, sqsToken{
			kind:      sqsTokTerm,
			text:      word,
			unaryPlus: unaryPlus,
			unaryNot:  unaryNot,
		})
	}
	return tokens
}

func resolveAllSearchableFieldsLocked(idx *Index, rawFields []string) []fieldBoost {
	if len(rawFields) > 0 {
		return resolveFieldPatterns(idx, rawFields)
	}
	seen := make(map[string]struct{}, len(idx.inverted)+len(idx.keywordIndex))
	var out []fieldBoost
	for f := range idx.inverted {
		seen[f] = struct{}{}
		out = append(out, fieldBoost{field: f, boost: 1.0})
	}
	for f := range idx.keywordIndex {
		if _, ok := seen[f]; !ok {
			seen[f] = struct{}{}
			out = append(out, fieldBoost{field: f, boost: 1.0})
		}
	}
	return out
}

func parseSimpleQueryStringToDSL(input string, rawFields []string, prefixFields []fieldBoost, defaultOp string) map[string]any {
	tokens := tokenizeSimpleQueryString(input)
	if len(tokens) == 0 {
		return map[string]any{"match_all": map[string]any{}}
	}

	buildAtom := func(tok sqsToken) map[string]any {
		switch tok.kind {
		case sqsTokPhrase:
			mm := map[string]any{"query": tok.text, "type": "phrase"}
			if len(rawFields) > 0 {
				fs := make([]any, len(rawFields))
				for i, f := range rawFields {
					fs[i] = f
				}
				mm["fields"] = fs
			}
			return map[string]any{"multi_match": mm}

		case sqsTokPrefix:
			if len(prefixFields) == 0 {
				return map[string]any{"match_none": map[string]any{}}
			}
			if len(prefixFields) == 1 {
				fb := prefixFields[0]
				return map[string]any{
					"prefix": map[string]any{
						fb.field: map[string]any{"value": tok.text, "case_insensitive": true, "boost": fb.boost},
					},
				}
			}
			shoulds := make([]any, 0, len(prefixFields))
			for _, fb := range prefixFields {
				shoulds = append(shoulds, map[string]any{
					"prefix": map[string]any{
						fb.field: map[string]any{"value": tok.text, "case_insensitive": true, "boost": fb.boost},
					},
				})
			}
			return map[string]any{"bool": map[string]any{"should": shoulds}}

		default:
			if tok.text == "*" {
				return map[string]any{"match_all": map[string]any{}}
			}
			mm := map[string]any{"query": tok.text}
			if len(rawFields) > 0 {
				fs := make([]any, len(rawFields))
				for i, f := range rawFields {
					fs[i] = f
				}
				mm["fields"] = fs
			}
			return map[string]any{"multi_match": mm}
		}
	}

	type sqsItem struct {
		clause    map[string]any
		unaryPlus bool
		unaryNot  bool
		andBefore bool // preceded by standalone binary '+'
	}

	buildAndBranch := func(items []sqsItem) map[string]any {
		if len(items) == 0 {
			return nil
		}

		// Group consecutive binary-'+' linked positive items into AND conjunctions so
		// `a + b c` (default OR) becomes `(a AND b) OR c`, and `a + b` becomes `a AND b`.
		var must []any
		var should []any
		var mustNot []any

		for i := 0; i < len(items); {
			it := items[i]
			if it.unaryNot {
				mustNot = append(mustNot, it.clause)
				i++
				continue
			}

			// Collect any binary-'+' chain starting at i (e.g. a + b + c).
			if i+1 < len(items) && items[i+1].andBefore && !items[i+1].unaryNot {
				conj := []any{it.clause}
				hasUnaryPlus := it.unaryPlus
				j := i + 1
				for j < len(items) && items[j].andBefore && !items[j].unaryNot {
					conj = append(conj, items[j].clause)
					if items[j].unaryPlus {
						hasUnaryPlus = true
					}
					j++
				}
				conjClause := map[string]any{"bool": map[string]any{"must": conj}}
				if hasUnaryPlus || defaultOp == "AND" {
					must = append(must, conjClause)
				} else {
					should = append(should, conjClause)
				}
				i = j
				continue
			}

			if it.unaryPlus || defaultOp == "AND" {
				must = append(must, it.clause)
			} else {
				should = append(should, it.clause)
			}
			i++
		}

		if len(must) == 0 && len(should) == 0 && len(mustNot) == 0 {
			return nil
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

	pos := 0
	var parseGroup func(stopAtRParen bool) map[string]any
	parseGroup = func(stopAtRParen bool) map[string]any {
		// Split on lowest-precedence '|' (OR) into AND-branches.
		var branches [][]sqsItem
		var curBranch []sqsItem
		pendingAnd := false

		for pos < len(tokens) {
			tok := tokens[pos]
			if tok.kind == sqsTokRParen {
				pos++
				if stopAtRParen {
					break
				}
				continue
			}
			if tok.kind == sqsTokOr {
				pos++
				if len(curBranch) > 0 {
					branches = append(branches, curBranch)
					curBranch = nil
				}
				pendingAnd = false
				continue
			}
			if tok.kind == sqsTokAnd {
				pos++
				if len(curBranch) > 0 {
					pendingAnd = true
				}
				continue
			}

			var clause map[string]any
			unaryPlus := tok.unaryPlus
			unaryNot := tok.unaryNot
			if tok.kind == sqsTokLParen {
				pos++
				clause = parseGroup(true)
			} else {
				pos++
				clause = buildAtom(tok)
			}
			if clause == nil {
				pendingAnd = false
				continue
			}
			curBranch = append(curBranch, sqsItem{
				clause:    clause,
				unaryPlus: unaryPlus,
				unaryNot:  unaryNot,
				andBefore: pendingAnd,
			})
			pendingAnd = false
		}
		if len(curBranch) > 0 {
			branches = append(branches, curBranch)
		}

		branchClauses := make([]any, 0, len(branches))
		for _, br := range branches {
			if cl := buildAndBranch(br); cl != nil {
				branchClauses = append(branchClauses, cl)
			}
		}
		if len(branchClauses) == 0 {
			return nil
		}
		if len(branchClauses) == 1 {
			return branchClauses[0].(map[string]any)
		}
		return map[string]any{"bool": map[string]any{"should": branchClauses}}
	}

	res := parseGroup(false)
	if res == nil {
		return map[string]any{"match_all": map[string]any{}}
	}
	return res
}

func evalSimpleQueryStringLocked(idx *Index, rawBody any) (scoredSet, error) {
	body, ok := rawBody.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("parsing_exception: simple_query_string must be an object")
	}
	qStr, _ := body["query"].(string)
	qStr = strings.TrimSpace(qStr)
	if qStr == "" {
		return make(scoredSet), nil
	}
	if qStr == "*" {
		return evalMatchAllLocked(idx, 1.0), nil
	}

	rawFields := toStringSlice(body["fields"])
	defaultOp := "OR"
	if op, ok := body["default_operator"].(string); ok && strings.EqualFold(op, "AND") {
		defaultOp = "AND"
	}
	boost := 1.0
	if b, ok := toFloat64(body["boost"]); ok {
		boost = b
	}

	prefixFields := resolveAllSearchableFieldsLocked(idx, rawFields)
	built := parseSimpleQueryStringToDSL(qStr, rawFields, prefixFields, defaultOp)
	res, err := evalQueryLocked(idx, built)
	if err != nil {
		return nil, err
	}
	if boost != 1.0 {
		for docID, sc := range res {
			res[docID] = sc * boost
		}
	}
	return res, nil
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
		sa := roundScore(a.score)
		sb := roundScore(b.score)
		if sa != sb {
			if sp.desc {
				if sa > sb {
					return -1
				}
				return 1
			}
			if sa < sb {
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

// compareMatchToSearchAfter returns > 0 if m comes strictly after the given search_after sort values,
// 0 if equal, and < 0 if before, according to specs.
func compareMatchToSearchAfter(m matchedDoc, specs []sortSpec, after []any) int {
	for i, sp := range specs {
		target := after[i]
		var cmp int
		switch sp.field {
		case "_score":
			mv := roundScore(m.score)
			if tv, ok := toFloat64(target); ok {
				if mv < tv {
					cmp = -1
				} else if mv > tv {
					cmp = 1
				}
			} else {
				cmp = compareScalars(mv, target)
			}
			if sp.desc {
				cmp = -cmp
			}
		case "_id":
			cmp = strings.Compare(m.doc.ID, scalarToString(target))
			if sp.desc {
				cmp = -cmp
			}
		case "_doc":
			mv := float64(m.doc.InternalID)
			if tv, ok := toFloat64(target); ok {
				if mv < tv {
					cmp = -1
				} else if mv > tv {
					cmp = 1
				}
			} else {
				cmp = compareScalars(mv, target)
			}
			if sp.desc {
				cmp = -cmp
			}
		default:
			mv, hasVal := firstFieldValue(m.doc, sp.baseField)
			if !hasVal && target == nil {
				cmp = 0
			} else if !hasVal {
				if sp.missing == "_first" {
					cmp = -1
				} else {
					cmp = 1
				}
			} else if target == nil {
				if sp.missing == "_first" {
					cmp = 1
				} else {
					cmp = -1
				}
			} else {
				cmp = compareScalars(mv, target)
				if sp.desc {
					cmp = -cmp
				}
			}
		}
		if cmp != 0 {
			return cmp
		}
	}
	return 0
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
		case "term", "fuzzy":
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
		case "simple_query_string":
			if obj, ok := raw.(map[string]any); ok {
				qs, _ := obj["query"].(string)
				fields := toStringSlice(obj["fields"])
				toks := tokenizeSimpleQueryString(qs)
				for _, tok := range toks {
					if tok.unaryNot || tok.text == "" {
						continue
					}
					if len(fields) == 0 {
						addTerms("*", tok.text)
					} else {
						for _, spec := range fields {
							f := spec
							if caret := strings.IndexByte(f, '^'); caret >= 0 {
								f = f[:caret]
							}
							addTerms(f, tok.text)
						}
					}
				}
			}
		case "nested":
			if obj, ok := raw.(map[string]any); ok {
				if inner, ok2 := obj["query"].(map[string]any); ok2 {
					collectQueryTerms(inner, byField, wild)
				}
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

var knownAggTypes = map[string]struct{}{
	"terms":          {},
	"avg":            {},
	"sum":            {},
	"min":            {},
	"max":            {},
	"stats":          {},
	"extended_stats": {},
	"percentiles":    {},
	"cardinality":    {},
	"histogram":      {},
	"date_histogram": {},
	"range":          {},
	"date_range":     {},
	"top_hits":       {},
	"filter":         {},
	"filters":        {},
}

func validateAggSpecs(specs map[string]any) error {
	for name, rawSpec := range specs {
		spec, ok := rawSpec.(map[string]any)
		if !ok {
			return fmt.Errorf("parsing_exception: invalid aggregation definition for [%s]", name)
		}
		aggCount := 0
		for aggType, rawBody := range spec {
			if aggType == "aggs" || aggType == "aggregations" || aggType == "meta" {
				continue
			}
			if _, known := knownAggTypes[aggType]; !known {
				return fmt.Errorf("parsing_exception: unknown aggregation [%s]", aggType)
			}
			if _, ok := rawBody.(map[string]any); !ok {
				return fmt.Errorf("parsing_exception: aggregation [%s] body must be an object", aggType)
			}
			aggCount++
		}
		if aggCount == 0 {
			return fmt.Errorf("parsing_exception: missing aggregation type for [%s]", name)
		}
		if aggCount > 1 {
			return fmt.Errorf("parsing_exception: aggregation [%s] must define a single aggregation type", name)
		}
		subSpecs, _ := spec["aggs"].(map[string]any)
		if len(subSpecs) == 0 {
			subSpecs, _ = spec["aggregations"].(map[string]any)
		}
		if len(subSpecs) > 0 {
			if err := validateAggSpecs(subSpecs); err != nil {
				return err
			}
		}
	}
	return nil
}

func executeAggs(docs []matchedDoc, specs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	out := make(map[string]any, len(specs))
	for name, rawSpec := range specs {
		spec, ok := rawSpec.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("parsing_exception: invalid aggregation definition for [%s]", name)
		}
		subSpecs, _ := spec["aggs"].(map[string]any)
		if len(subSpecs) == 0 {
			subSpecs, _ = spec["aggregations"].(map[string]any)
		}

		foundType := false
		for aggType, rawBody := range spec {
			if aggType == "aggs" || aggType == "aggregations" || aggType == "meta" {
				continue
			}
			body, ok := rawBody.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: aggregation [%s] body must be an object", aggType)
			}
			foundType = true
			var (
				res map[string]any
				err error
			)
			switch aggType {
			case "terms":
				res, err = aggTerms(docs, body, subSpecs, idxMap)
			case "avg":
				res = aggAvg(docs, body)
			case "sum":
				res = aggSum(docs, body)
			case "min":
				res = aggMin(docs, body)
			case "max":
				res = aggMax(docs, body)
			case "stats":
				res = aggStats(docs, body)
			case "extended_stats":
				res = aggExtendedStats(docs, body)
			case "percentiles":
				res = aggPercentiles(docs, body)
			case "cardinality":
				res = aggCardinality(docs, body)
			case "histogram":
				res, err = aggHistogram(docs, body, subSpecs, idxMap)
			case "date_histogram":
				res, err = aggDateHistogram(docs, body, subSpecs, idxMap)
			case "range":
				res, err = aggRange(docs, body, subSpecs, idxMap)
			case "date_range":
				res, err = aggDateRange(docs, body, subSpecs, idxMap)
			case "top_hits":
				res = aggTopHits(docs, body)
			case "filter":
				res, err = aggFilter(docs, body, subSpecs, idxMap)
			case "filters":
				res, err = aggFilters(docs, body, subSpecs, idxMap)
			default:
				return nil, fmt.Errorf("parsing_exception: unknown aggregation [%s]", aggType)
			}
			if err != nil {
				return nil, err
			}
			out[name] = res
			break
		}
		if !foundType {
			return nil, fmt.Errorf("parsing_exception: missing aggregation type for [%s]", name)
		}
	}
	return out, nil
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

func collectNumericValues(docs []matchedDoc, field string) []float64 {
	base := strings.TrimSuffix(field, ".keyword")
	vals := make([]float64, 0, len(docs))
	for _, m := range docs {
		for _, v := range aggFieldValuesBase(m.doc, field, base) {
			if f, ok := toFloat64(v); ok {
				vals = append(vals, f)
			}
		}
	}
	return vals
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

func aggExtendedStats(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	sigma := 2.0
	if s, ok := toFloat64(body["sigma"]); ok && s >= 0 {
		sigma = s
	}
	vals := collectNumericValues(docs, field)
	cnt := len(vals)
	if cnt == 0 {
		return map[string]any{
			"count":          0,
			"min":            nil,
			"max":            nil,
			"avg":            nil,
			"sum":            0.0,
			"sum_of_squares": nil,
			"variance":       nil,
			"std_deviation":  nil,
			"std_deviation_bounds": map[string]any{
				"upper": nil,
				"lower": nil,
			},
		}
	}
	mn, mx := vals[0], vals[0]
	var sum, sumSq float64
	for _, f := range vals {
		if f < mn {
			mn = f
		}
		if f > mx {
			mx = f
		}
		sum += f
		sumSq += f * f
	}
	avg := sum / float64(cnt)
	var sqDiffSum float64
	for _, f := range vals {
		d := f - avg
		sqDiffSum += d * d
	}
	variance := sqDiffSum / float64(cnt)
	if variance < 0 {
		variance = 0
	}
	stdDev := math.Sqrt(variance)
	return map[string]any{
		"count":          cnt,
		"min":            mn,
		"max":            mx,
		"avg":            avg,
		"sum":            sum,
		"sum_of_squares": sumSq,
		"variance":       variance,
		"std_deviation":  stdDev,
		"std_deviation_bounds": map[string]any{
			"upper": avg + sigma*stdDev,
			"lower": avg - sigma*stdDev,
		},
	}
}

func formatPercentKey(p float64) string {
	if math.Trunc(p) == p {
		return fmt.Sprintf("%.1f", p)
	}
	return strconv.FormatFloat(p, 'f', -1, 64)
}

func aggPercentiles(docs []matchedDoc, body map[string]any) map[string]any {
	field, _ := body["field"].(string)
	percents := []float64{1, 5, 25, 50, 75, 95, 99}
	if rawP, ok := body["percents"].([]any); ok && len(rawP) > 0 {
		parsed := make([]float64, 0, len(rawP))
		for _, item := range rawP {
			if f, ok2 := toFloat64(item); ok2 && f >= 0 && f <= 100 {
				parsed = append(parsed, f)
			}
		}
		if len(parsed) > 0 {
			percents = parsed
		}
	}
	keyed := true
	if k, ok := body["keyed"].(bool); ok {
		keyed = k
	}

	vals := collectNumericValues(docs, field)
	sort.Float64s(vals)

	computePct := func(p float64) any {
		n := len(vals)
		if n == 0 {
			return nil
		}
		if n == 1 {
			return vals[0]
		}
		rank := (p / 100.0) * float64(n-1)
		lo := int(math.Floor(rank))
		hi := int(math.Ceil(rank))
		if lo < 0 {
			lo = 0
		}
		if hi >= n {
			hi = n - 1
		}
		frac := rank - float64(lo)
		return vals[lo] + frac*(vals[hi]-vals[lo])
	}

	if !keyed {
		arr := make([]map[string]any, 0, len(percents))
		for _, p := range percents {
			arr = append(arr, map[string]any{
				"key":   p,
				"value": computePct(p),
			})
		}
		return map[string]any{"values": arr}
	}

	res := make(map[string]any, len(percents))
	for _, p := range percents {
		res[formatPercentKey(p)] = computePct(p)
	}
	return map[string]any{"values": res}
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

// --- date_histogram ---

type dateIntervalKind uint8

const (
	dateIntervalFixed dateIntervalKind = iota
	dateIntervalWeek
	dateIntervalMonth
	dateIntervalYear
)

type dateInterval struct {
	kind dateIntervalKind
	dur  time.Duration
	step int
}

func parseDateInterval(spec string, isFixed bool) (dateInterval, error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return dateInterval{}, fmt.Errorf("parsing_exception: date_histogram requires [calendar_interval], [fixed_interval], or [interval]")
	}
	switch strings.ToLower(s) {
	case "second":
		return dateInterval{kind: dateIntervalFixed, dur: time.Second}, nil
	case "minute":
		return dateInterval{kind: dateIntervalFixed, dur: time.Minute}, nil
	case "hour":
		return dateInterval{kind: dateIntervalFixed, dur: time.Hour}, nil
	case "day":
		return dateInterval{kind: dateIntervalFixed, dur: 24 * time.Hour}, nil
	case "week":
		return dateInterval{kind: dateIntervalWeek, step: 1}, nil
	case "month":
		return dateInterval{kind: dateIntervalMonth, step: 1}, nil
	case "quarter":
		return dateInterval{kind: dateIntervalMonth, step: 3}, nil
	case "year":
		return dateInterval{kind: dateIntervalYear, step: 1}, nil
	}

	// Parse <N><unit> (case-sensitive for m=minute vs M=month).
	if strings.HasSuffix(s, "ms") {
		num, err := strconv.Atoi(s[:len(s)-2])
		if err != nil || num <= 0 {
			return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
		}
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Millisecond}, nil
	}

	unit := s[len(s)-1]
	numStr := s[:len(s)-1]
	num := 1
	if numStr != "" {
		parsed, err := strconv.Atoi(numStr)
		if err != nil || parsed <= 0 {
			return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
		}
		num = parsed
	}
	switch unit {
	case 's':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Second}, nil
	case 'm':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Minute}, nil
	case 'h':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * time.Hour}, nil
	case 'd':
		return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * 24 * time.Hour}, nil
	case 'w':
		if isFixed {
			return dateInterval{kind: dateIntervalFixed, dur: time.Duration(num) * 7 * 24 * time.Hour}, nil
		}
		return dateInterval{kind: dateIntervalWeek, step: num}, nil
	case 'M':
		return dateInterval{kind: dateIntervalMonth, step: num}, nil
	case 'q', 'Q':
		return dateInterval{kind: dateIntervalMonth, step: num * 3}, nil
	case 'y':
		return dateInterval{kind: dateIntervalYear, step: num}, nil
	default:
		return dateInterval{}, fmt.Errorf("parsing_exception: invalid date_histogram interval [%s]", spec)
	}
}

func floorDivInt64(a, b int64) int64 {
	q := a / b
	r := a % b
	if r != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func (di dateInterval) floor(t time.Time) time.Time {
	u := t.UTC()
	switch di.kind {
	case dateIntervalFixed:
		stepMs := di.dur.Milliseconds()
		if stepMs <= 0 {
			return u
		}
		ms := u.UnixMilli()
		floored := floorDivInt64(ms, stepMs) * stepMs
		return time.UnixMilli(floored).UTC()
	case dateIntervalWeek:
		daysSinceMon := (int(u.Weekday()) + 6) % 7
		monday := time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -daysSinceMon)
		if di.step <= 1 {
			return monday
		}
		// Align multi-week calendar intervals to epoch Monday (1969-12-29).
		epochMon := time.Date(1969, 12, 29, 0, 0, 0, 0, time.UTC)
		weeks := floorDivInt64(int64(monday.Sub(epochMon)/(24*time.Hour)), int64(7*di.step))
		return epochMon.AddDate(0, 0, int(weeks)*7*di.step)
	case dateIntervalMonth:
		if di.step <= 1 {
			return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
		}
		mIdx := ((int(u.Month()) - 1) / di.step) * di.step
		return time.Date(u.Year(), time.Month(mIdx+1), 1, 0, 0, 0, 0, time.UTC)
	case dateIntervalYear:
		yr := u.Year()
		if di.step > 1 {
			yr = (yr / di.step) * di.step
		}
		return time.Date(yr, time.January, 1, 0, 0, 0, 0, time.UTC)
	}
	return u
}

func (di dateInterval) next(t time.Time) time.Time {
	u := t.UTC()
	switch di.kind {
	case dateIntervalFixed:
		return u.Add(di.dur)
	case dateIntervalWeek:
		return u.AddDate(0, 0, 7*di.step)
	case dateIntervalMonth:
		return u.AddDate(0, di.step, 0)
	case dateIntervalYear:
		return u.AddDate(di.step, 0, 0)
	}
	return u.Add(time.Second)
}

func formatESDate(t time.Time, format string) string {
	u := t.UTC()
	switch format {
	case "", "strict_date_optional_time", "date_optional_time":
		return u.Format("2006-01-02T15:04:05.000Z")
	case "epoch_millis":
		return strconv.FormatInt(u.UnixMilli(), 10)
	case "epoch_second":
		return strconv.FormatInt(u.Unix(), 10)
	case "basic_date":
		return u.Format("20060102")
	case "date", "strict_date":
		return u.Format("2006-01-02")
	}

	// Convert common Java/ES date pattern tokens to Go time layout.
	var sb strings.Builder
	i := 0
	n := len(format)
	for i < n {
		if format[i] == '\'' {
			i++
			for i < n && format[i] != '\'' {
				sb.WriteByte(format[i])
				i++
			}
			if i < n {
				i++
			}
			continue
		}
		switch {
		case strings.HasPrefix(format[i:], "yyyy"):
			sb.WriteString("2006")
			i += 4
		case strings.HasPrefix(format[i:], "yy"):
			sb.WriteString("06")
			i += 2
		case strings.HasPrefix(format[i:], "MM"):
			sb.WriteString("01")
			i += 2
		case strings.HasPrefix(format[i:], "dd"):
			sb.WriteString("02")
			i += 2
		case strings.HasPrefix(format[i:], "HH"):
			sb.WriteString("15")
			i += 2
		case strings.HasPrefix(format[i:], "mm"):
			sb.WriteString("04")
			i += 2
		case strings.HasPrefix(format[i:], "ss"):
			sb.WriteString("05")
			i += 2
		case strings.HasPrefix(format[i:], "SSS"):
			sb.WriteString("000")
			i += 3
		case strings.HasPrefix(format[i:], "XXX"):
			sb.WriteString("Z07:00")
			i += 3
		case strings.HasPrefix(format[i:], "XX"):
			sb.WriteString("Z0700")
			i += 2
		case format[i] == 'Z':
			sb.WriteString("Z0700")
			i++
		default:
			sb.WriteByte(format[i])
			i++
		}
	}
	return u.Format(sb.String())
}

func aggDateHistogram(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	if field == "" {
		return nil, fmt.Errorf("parsing_exception: date_histogram requires [field]")
	}

	var intervalSpec string
	isFixed := false
	if v, ok := body["calendar_interval"].(string); ok && v != "" {
		intervalSpec = v
	} else if v, ok := body["fixed_interval"].(string); ok && v != "" {
		intervalSpec = v
		isFixed = true
	} else if v, ok := body["interval"].(string); ok && v != "" {
		intervalSpec = v
	}
	di, err := parseDateInterval(intervalSpec, isFixed)
	if err != nil {
		return nil, err
	}

	minDocCount := 0
	if mdc, ok := toFloat64(body["min_doc_count"]); ok && mdc >= 0 {
		minDocCount = int(mdc)
	}
	format, _ := body["format"].(string)

	bucketsMap := make(map[int64][]matchedDoc)
	bucketTimes := make(map[int64]time.Time)
	var minKey, maxKey int64
	var minTime, maxTime time.Time
	hasAny := false

	for _, m := range docs {
		seen := make(map[int64]struct{})
		for _, v := range aggFieldValues(m.doc, field) {
			dt, ok := parseDateMath(v)
			if !ok {
				continue
			}
			bt := di.floor(dt)
			keyMs := bt.UnixMilli()
			if _, dup := seen[keyMs]; dup {
				continue
			}
			seen[keyMs] = struct{}{}
			bucketsMap[keyMs] = append(bucketsMap[keyMs], m)
			bucketTimes[keyMs] = bt
			if !hasAny || keyMs < minKey {
				minKey = keyMs
				minTime = bt
			}
			if !hasAny || keyMs > maxKey {
				maxKey = keyMs
				maxTime = bt
			}
			hasAny = true
		}
	}

	if !hasAny {
		return map[string]any{"buckets": []any{}}, nil
	}

	var orderedTimes []time.Time
	if minDocCount == 0 {
		// Generate contiguous buckets from minTime to maxTime (capped safely at 10000).
		cur := minTime
		const maxFillBuckets = 10000
		filled := make([]time.Time, 0)
		exceeded := false
		for !cur.After(maxTime) {
			filled = append(filled, cur)
			if len(filled) > maxFillBuckets {
				exceeded = true
				break
			}
			next := di.next(cur)
			if !next.After(cur) {
				break
			}
			cur = next
		}
		if !exceeded {
			orderedTimes = filled
		}
	}
	if orderedTimes == nil {
		keys := make([]int64, 0, len(bucketsMap))
		for k := range bucketsMap {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		orderedTimes = make([]time.Time, len(keys))
		for i, k := range keys {
			orderedTimes[i] = bucketTimes[k]
		}
	}

	resBuckets := make([]map[string]any, 0, len(orderedTimes))
	for _, bt := range orderedTimes {
		keyMs := bt.UnixMilli()
		bdocs := bucketsMap[keyMs]
		if len(bdocs) < minDocCount {
			continue
		}
		entry := map[string]any{
			"key_as_string": formatESDate(bt, format),
			"key":           keyMs,
			"doc_count":     len(bdocs),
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

// --- date_range ---

func aggDateRange(docs []matchedDoc, body map[string]any, subSpecs map[string]any, idxMap map[string]*Index) (map[string]any, error) {
	field, _ := body["field"].(string)
	if field == "" {
		return nil, fmt.Errorf("parsing_exception: date_range requires [field]")
	}
	rawRanges, ok := body["ranges"].([]any)
	if !ok {
		return nil, fmt.Errorf("parsing_exception: date_range requires [ranges] array")
	}
	format, _ := body["format"].(string)
	keyed, _ := body["keyed"].(bool)

	resBuckets := make([]map[string]any, 0, len(rawRanges))
	keyedBuckets := make(map[string]any, len(rawRanges))

	for _, rr := range rawRanges {
		rm, ok := rr.(map[string]any)
		if !ok {
			continue
		}
		var fromT, toT time.Time
		hasFrom, hasTo := false, false
		if rawFrom, exists := rm["from"]; exists && rawFrom != nil {
			t, ok := parseDateMath(rawFrom)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: invalid date_range [from] value [%v]", rawFrom)
			}
			fromT = t
			hasFrom = true
		}
		if rawTo, exists := rm["to"]; exists && rawTo != nil {
			t, ok := parseDateMath(rawTo)
			if !ok {
				return nil, fmt.Errorf("parsing_exception: invalid date_range [to] value [%v]", rawTo)
			}
			toT = t
			hasTo = true
		}

		var bdocs []matchedDoc
		for _, m := range docs {
			matched := false
			for _, v := range aggFieldValues(m.doc, field) {
				dt, ok := parseDateMath(v)
				if !ok {
					continue
				}
				if hasFrom && dt.Before(fromT) {
					continue
				}
				if hasTo && !dt.Before(toT) {
					continue
				}
				matched = true
				break
			}
			if matched {
				bdocs = append(bdocs, m)
			}
		}

		fromStr := "*"
		if hasFrom {
			fromStr = formatESDate(fromT, format)
		}
		toStr := "*"
		if hasTo {
			toStr = formatESDate(toT, format)
		}

		key, _ := rm["key"].(string)
		if key == "" {
			key = fromStr + "-" + toStr
		}

		entry := map[string]any{
			"doc_count": len(bdocs),
		}
		if !keyed {
			entry["key"] = key
		}
		if hasFrom {
			entry["from"] = fromT.UnixMilli()
			entry["from_as_string"] = fromStr
		}
		if hasTo {
			entry["to"] = toT.UnixMilli()
			entry["to_as_string"] = toStr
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
		if keyed {
			keyedBuckets[key] = entry
		} else {
			resBuckets = append(resBuckets, entry)
		}
	}

	if keyed {
		return map[string]any{"buckets": keyedBuckets}, nil
	}
	return map[string]any{"buckets": resBuckets}, nil
}

// --- top_hits ---

func aggTopHits(docs []matchedDoc, body map[string]any) map[string]any {
	size := 3
	if s, ok := toFloat64(body["size"]); ok {
		size = int(s)
		if size < 0 {
			size = 0
		}
	}
	from := 0
	if f, ok := toFloat64(body["from"]); ok && f > 0 {
		from = int(f)
	}
	rawSort := body["sort"]
	sourceFilter := body["_source"]

	total := len(docs)
	var maxScore any
	if total > 0 {
		ms := docs[0].score
		for _, m := range docs[1:] {
			if m.score > ms {
				ms = m.score
			}
		}
		maxScore = roundScore(ms)
	}

	hitsList := make([]map[string]any, 0)
	if size > 0 && from < total {
		cloned := make([]matchedDoc, total)
		copy(cloned, docs)
		sortSpecs := parseSortSpecs(rawSort)
		sortMatches(cloned, sortSpecs)

		end := from + size
		if end > len(cloned) {
			end = len(cloned)
		}
		page := cloned[from:end]
		hitsList = make([]map[string]any, 0, len(page))
		for _, m := range page {
			hit := map[string]any{
				"_index": m.indexName,
				"_id":    m.doc.ID,
				"_score": roundScore(m.score),
			}
			if src, include := applySourceFilter(m.doc.Source, sourceFilter); include {
				hit["_source"] = src
			}
			if rawSort != nil && len(sortSpecs) > 0 {
				sortVals := make([]any, len(sortSpecs))
				for i, sp := range sortSpecs {
					sortVals[i] = extractSortDisplayValue(m, sp)
				}
				hit["sort"] = sortVals
			}
			hitsList = append(hitsList, hit)
		}
	}

	return map[string]any{
		"hits": map[string]any{
			"total": map[string]any{
				"value":    total,
				"relation": "eq",
			},
			"max_score": maxScore,
			"hits":      hitsList,
		},
	}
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
