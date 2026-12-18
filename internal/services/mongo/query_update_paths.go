package mongo

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// --- Positional Array Path Expansion ---

func isPositionalSeg(seg string) bool {
	if seg == "$" || seg == "$[]" {
		return true
	}
	return strings.HasPrefix(seg, "$[") && strings.HasSuffix(seg, "]") && len(seg) > 3
}

func hasPositionalParts(parts []string) bool {
	for _, p := range parts {
		if isPositionalSeg(p) {
			return true
		}
	}
	return false
}

func joinPath(prefix, seg string) string {
	if prefix == "" {
		return seg
	}
	return prefix + "." + seg
}

func expandUpdatePaths(doc Doc, path string, opts UpdateOptions) ([]string, error) {
	parts := strings.Split(path, ".")
	if !hasPositionalParts(parts) {
		return []string{path}, nil
	}
	return expandPositionalParts(doc, parts, "", opts.Filter, opts.ArrayFilters)
}

func expandPositionalParts(curr any, parts []string, prefix string, filter Doc, arrayFilters []Doc) ([]string, error) {
	if len(parts) == 0 {
		return []string{prefix}, nil
	}
	seg := parts[0]
	rest := parts[1:]

	switch {
	case seg == "$":
		arr, ok := curr.([]any)
		if !ok {
			return nil, fmt.Errorf("cannot apply positional '$' operator to non-array field %q", prefix)
		}
		idx, foundClause, err := findPositionalMatchIndex(arr, prefix, filter)
		if err != nil {
			return nil, err
		}
		if !foundClause || idx < 0 {
			return nil, fmt.Errorf("the positional operator did not find the match needed from the query")
		}
		return expandPositionalParts(arr[idx], rest, joinPath(prefix, strconv.Itoa(idx)), filter, arrayFilters)

	case seg == "$[]":
		if curr == nil {
			return nil, nil
		}
		arr, ok := curr.([]any)
		if !ok {
			return nil, fmt.Errorf("cannot apply '$[]' operator to non-array field %q", prefix)
		}
		var out []string
		for i, elem := range arr {
			sub, err := expandPositionalParts(elem, rest, joinPath(prefix, strconv.Itoa(i)), filter, arrayFilters)
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
		}
		return out, nil

	case strings.HasPrefix(seg, "$[") && strings.HasSuffix(seg, "]") && len(seg) > 3:
		ident := seg[2 : len(seg)-1]
		var matchedFilters []Doc
		for _, af := range arrayFilters {
			if arrayFilterReferencesIdent(af, ident) {
				matchedFilters = append(matchedFilters, af)
			}
		}
		if len(matchedFilters) == 0 {
			return nil, fmt.Errorf("no array filter found for identifier %q in path", ident)
		}
		if curr == nil {
			return nil, nil
		}
		arr, ok := curr.([]any)
		if !ok {
			return nil, fmt.Errorf("cannot apply '$[%s]' operator to non-array field %q", ident, prefix)
		}
		var out []string
		for i, elem := range arr {
			wrapped := Doc{{Key: ident, Value: elem}}
			okAll := true
			for _, af := range matchedFilters {
				m, err := MatchFilter(wrapped, af)
				if err != nil {
					return nil, err
				}
				if !m {
					okAll = false
					break
				}
			}
			if okAll {
				sub, err := expandPositionalParts(elem, rest, joinPath(prefix, strconv.Itoa(i)), filter, arrayFilters)
				if err != nil {
					return nil, err
				}
				out = append(out, sub...)
			}
		}
		return out, nil

	default:
		nextPrefix := joinPath(prefix, seg)
		if len(rest) == 0 {
			return []string{nextPrefix}, nil
		}
		switch node := curr.(type) {
		case Doc:
			v, exists := node.Get(seg)
			if !exists {
				if !hasPositionalParts(rest) {
					return []string{joinPath(nextPrefix, strings.Join(rest, "."))}, nil
				}
				return expandPositionalParts(nil, rest, nextPrefix, filter, arrayFilters)
			}
			return expandPositionalParts(v, rest, nextPrefix, filter, arrayFilters)
		case []any:
			if idx, err := strconv.Atoi(seg); err == nil && idx >= 0 && idx < len(node) {
				return expandPositionalParts(node[idx], rest, nextPrefix, filter, arrayFilters)
			}
			return nil, nil
		default:
			if !hasPositionalParts(rest) {
				return []string{joinPath(nextPrefix, strings.Join(rest, "."))}, nil
			}
			return nil, fmt.Errorf("cannot traverse path %q through non-document value", nextPrefix)
		}
	}
}

func arrayFilterReferencesIdent(af Doc, ident string) bool {
	prefix := ident + "."
	for _, e := range af {
		if e.Key == ident || strings.HasPrefix(e.Key, prefix) {
			return true
		}
		if e.Key == "$and" || e.Key == "$or" || e.Key == "$nor" {
			if arr, ok := e.Value.([]any); ok {
				for _, item := range arr {
					if sub, ok := item.(Doc); ok && arrayFilterReferencesIdent(sub, ident) {
						return true
					}
				}
			}
		}
	}
	return false
}

func findPositionalMatchIndex(arr []any, arrayPath string, filter Doc) (int, bool, error) {
	if len(filter) == 0 {
		return -1, false, nil
	}
	var directConds []any
	var subFilter Doc
	var orBranches []Doc

	var collect func(f Doc)
	collect = func(f Doc) {
		subPrefix := arrayPath + "."
		for _, e := range f {
			switch e.Key {
			case "$and":
				if list, ok := e.Value.([]any); ok {
					for _, item := range list {
						if sub, ok := item.(Doc); ok {
							collect(sub)
						}
					}
				}
			case "$or":
				if list, ok := e.Value.([]any); ok {
					for _, item := range list {
						if sub, ok := item.(Doc); ok {
							orBranches = append(orBranches, sub)
						}
					}
				}
			case arrayPath:
				directConds = append(directConds, e.Value)
			default:
				if strings.HasPrefix(e.Key, subPrefix) {
					subFilter = append(subFilter, Elem{Key: e.Key[len(subPrefix):], Value: e.Value})
				}
			}
		}
	}
	collect(filter)

	if len(directConds) > 0 || len(subFilter) > 0 {
		for i, elem := range arr {
			ok, err := elemMatchesPositionalConds(elem, directConds, subFilter)
			if err != nil {
				return -1, true, err
			}
			if ok {
				return i, true, nil
			}
		}
		// Fallback when filter had multiple dotted sub-clauses satisfied by different array elements
		if len(subFilter) > 1 && len(directConds) == 0 {
			for i, elem := range arr {
				if subDoc, ok := elem.(Doc); ok {
					for _, clause := range subFilter {
						m, err := MatchFilter(subDoc, Doc{clause})
						if err != nil {
							return -1, true, err
						}
						if m {
							return i, true, nil
						}
					}
				}
			}
		}
		return -1, true, nil
	}

	for _, br := range orBranches {
		idx, found, err := findPositionalMatchIndex(arr, arrayPath, br)
		if err != nil {
			return -1, found, err
		}
		if found && idx >= 0 {
			return idx, true, nil
		}
	}
	return -1, false, nil
}

func elemMatchesPositionalConds(elem any, directConds []any, subFilter Doc) (bool, error) {
	for _, cond := range directConds {
		if condDoc, ok := cond.(Doc); ok && isOperatorDoc(condDoc) {
			if emVal, hasEM := condDoc.Get("$elemMatch"); hasEM {
				emDoc, ok := emVal.(Doc)
				if !ok {
					return false, fmt.Errorf("$elemMatch requires a document")
				}
				if isOperatorDoc(emDoc) {
					m, err := matchOperators([]any{elem}, true, elem, emDoc)
					if err != nil || !m {
						return false, err
					}
				} else if subDoc, ok := elem.(Doc); ok {
					m, err := MatchFilter(subDoc, emDoc)
					if err != nil || !m {
						return false, err
					}
				} else {
					return false, nil
				}
			}
			var otherOps Doc
			for _, op := range condDoc {
				if op.Key == "$elemMatch" || op.Key == "$size" || op.Key == "$all" {
					continue
				}
				otherOps = append(otherOps, op)
			}
			if len(otherOps) > 0 {
				m, err := matchOperators([]any{elem}, true, elem, otherOps)
				if err != nil || !m {
					return false, err
				}
			}
		} else if rx, ok := cond.(Regex); ok {
			m, err := matchRegexOnValues([]any{elem}, true, rx.Pattern, rx.Options)
			if err != nil || !m {
				return false, err
			}
		} else {
			if !matchDirectEqual([]any{elem}, true, cond) {
				return false, nil
			}
		}
	}

	if len(subFilter) > 0 {
		subDoc, ok := elem.(Doc)
		if !ok {
			return false, nil
		}
		return MatchFilter(subDoc, subFilter)
	}
	return true, nil
}

func addNumbers(cur, delta any, deltaF float64) (any, error) {
	switch c := cur.(type) {
	case int32:
		if d, ok := delta.(int32); ok {
			sum := int64(c) + int64(d)
			if sum >= math.MinInt32 && sum <= math.MaxInt32 {
				return int32(sum), nil
			}
			return sum, nil
		}
		if d, ok := delta.(int64); ok {
			return int64(c) + d, nil
		}
		return float64(c) + deltaF, nil
	case int64:
		if d, ok := toExactInt64(delta); ok {
			return c + d, nil
		}
		return float64(c) + deltaF, nil
	case float64:
		return c + deltaF, nil
	default:
		return nil, fmt.Errorf("field is not numeric (%T)", cur)
	}
}

func mulNumbers(cur, factor any, factorF float64) (any, error) {
	switch c := cur.(type) {
	case int32:
		if d, ok := factor.(int32); ok {
			prod := int64(c) * int64(d)
			if prod >= math.MinInt32 && prod <= math.MaxInt32 {
				return int32(prod), nil
			}
			return prod, nil
		}
		if d, ok := factor.(int64); ok {
			return int64(c) * d, nil
		}
		return float64(c) * factorF, nil
	case int64:
		if d, ok := toExactInt64(factor); ok {
			return c * d, nil
		}
		return float64(c) * factorF, nil
	case float64:
		return c * factorF, nil
	default:
		return nil, fmt.Errorf("field is not numeric (%T)", cur)
	}
}

func sortArrayValues(arr []any, sortSpec any) {
	if n, ok := asInt64(sortSpec); ok {
		sort.SliceStable(arr, func(i, j int) bool {
			c := CompareBSON(arr[i], arr[j])
			if n < 0 {
				return c > 0
			}
			return c < 0
		})
		return
	}
	if specDoc, ok := sortSpec.(Doc); ok {
		sort.SliceStable(arr, func(i, j int) bool {
			di, okI := arr[i].(Doc)
			dj, okJ := arr[j].(Doc)
			if !okI || !okJ {
				return CompareBSON(arr[i], arr[j]) < 0
			}
			for _, s := range specDoc {
				dir, _ := asInt64(s.Value)
				va := sortKeyValue(di, s.Key, dir)
				vb := sortKeyValue(dj, s.Key, dir)
				c := CompareBSON(va, vb)
				if c != 0 {
					if dir < 0 {
						return c > 0
					}
					return c < 0
				}
			}
			return false
		})
	}
}

func sliceArray(arr []any, n int) []any {
	if n == 0 {
		return []any{}
	}
	if n > 0 {
		if n >= len(arr) {
			return arr
		}
		return arr[:n]
	}
	// negative: keep last -n elements
	keep := -n
	if keep >= len(arr) {
		return arr
	}
	return arr[len(arr)-keep:]
}

// setPath sets a dot-notation path in doc, creating intermediate Docs as needed.
func setPath(doc *Doc, path string, val any) {
	parts := strings.Split(path, ".")
	setPathParts(doc, parts, val)
}

func setPathParts(doc *Doc, parts []string, val any) {
	if len(parts) == 1 {
		doc.Set(parts[0], val)
		return
	}
	key := parts[0]
	cur, ok := doc.Get(key)
	if !ok {
		sub := Doc{}
		setPathParts(&sub, parts[1:], val)
		doc.Set(key, sub)
		return
	}
	if sub, ok := cur.(Doc); ok {
		setPathParts(&sub, parts[1:], val)
		doc.Set(key, sub)
		return
	}
	if arr, ok := cur.([]any); ok {
		if idx, err := strconv.Atoi(parts[1]); err == nil && idx >= 0 && idx < len(arr) {
			if len(parts) == 2 {
				arr[idx] = val
			} else {
				arr[idx] = setPathValue(arr[idx], parts[2:], val)
			}
			doc.Set(key, arr)
			return
		}
	}
	sub := Doc{}
	setPathParts(&sub, parts[1:], val)
	doc.Set(key, sub)
}

func setPathValue(curr any, parts []string, val any) any {
	switch node := curr.(type) {
	case Doc:
		cp := node
		setPathParts(&cp, parts, val)
		return cp
	case []any:
		if idx, err := strconv.Atoi(parts[0]); err == nil && idx >= 0 && idx < len(node) {
			if len(parts) == 1 {
				node[idx] = val
			} else {
				node[idx] = setPathValue(node[idx], parts[1:], val)
			}
		}
		return node
	default:
		sub := Doc{}
		setPathParts(&sub, parts, val)
		return sub
	}
}

// unsetPath deletes a dot-notation path from doc.
func unsetPath(doc *Doc, path string) {
	parts := strings.Split(path, ".")
	unsetPathParts(doc, parts)
}

func unsetPathParts(doc *Doc, parts []string) {
	if len(parts) == 1 {
		doc.Delete(parts[0])
		return
	}
	cur, ok := doc.Get(parts[0])
	if !ok {
		return
	}
	if sub, ok := cur.(Doc); ok {
		unsetPathParts(&sub, parts[1:])
		doc.Set(parts[0], sub)
		return
	}
	if arr, ok := cur.([]any); ok {
		if idx, err := strconv.Atoi(parts[1]); err == nil && idx >= 0 && idx < len(arr) {
			if len(parts) == 2 {
				arr[idx] = nil
			} else {
				arr[idx] = unsetPathValue(arr[idx], parts[2:])
			}
			doc.Set(parts[0], arr)
		}
	}
}

func unsetPathValue(curr any, parts []string) any {
	switch node := curr.(type) {
	case Doc:
		cp := node
		unsetPathParts(&cp, parts)
		return cp
	case []any:
		if idx, err := strconv.Atoi(parts[0]); err == nil && idx >= 0 && idx < len(node) {
			if len(parts) == 1 {
				node[idx] = nil
			} else {
				node[idx] = unsetPathValue(node[idx], parts[1:])
			}
		}
		return node
	default:
		return curr
	}
}

// buildUpsertBase extracts equality criteria from a query filter to seed a newly upserted document.
func buildUpsertBase(filter Doc) Doc {
	base := Doc{}
	for _, e := range filter {
		if strings.HasPrefix(e.Key, "$") {
			if e.Key == "$and" {
				if arr, ok := e.Value.([]any); ok {
					for _, item := range arr {
						if sub, ok := item.(Doc); ok {
							for _, se := range buildUpsertBase(sub) {
								setPath(&base, se.Key, se.Value)
							}
						}
					}
				}
			}
			continue
		}
		if subDoc, ok := e.Value.(Doc); ok && isOperatorDoc(subDoc) {
			if eqVal, hasEq := subDoc.Get("$eq"); hasEq {
				setPath(&base, e.Key, CloneValue(eqVal))
			}
			continue
		}
		if _, isRx := e.Value.(Regex); isRx {
			continue
		}
		setPath(&base, e.Key, CloneValue(e.Value))
	}
	return base
}
