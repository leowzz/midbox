package es

import (
	"fmt"
	"math"
	"time"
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
	KNN            any            `json:"knn,omitempty"`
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

	if req.KNN != nil {
		return nil, fmt.Errorf("parsing_exception: [knn] vector search is not supported")
	}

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
