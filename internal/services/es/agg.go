package es

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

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
