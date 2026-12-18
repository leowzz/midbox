package mongo

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// extractFieldValues resolves a dot-notation path against doc.
// It returns:
//   - values: all matched leaf values (including traversing into arrays of subdocs)
//   - exists: whether the field path existed anywhere in doc
//   - rawVal: the direct value at the path (useful for $size, $all, $elemMatch, sort)
func extractFieldValues(doc Doc, path string) (values []any, exists bool, rawVal any) {
	parts := strings.Split(path, ".")
	return extractParts(doc, parts)
}

func extractParts(curr any, parts []string) ([]any, bool, any) {
	if len(parts) == 0 {
		return []any{curr}, true, curr
	}
	key := parts[0]
	rest := parts[1:]

	switch node := curr.(type) {
	case Doc:
		v, ok := node.Get(key)
		if !ok {
			return nil, false, nil
		}
		if len(rest) == 0 {
			return []any{v}, true, v
		}
		return extractParts(v, rest)

	case []any:
		// First check explicit numeric array index (e.g. items.0.name).
		if idx, err := strconv.Atoi(key); err == nil && idx >= 0 && idx < len(node) {
			if len(rest) == 0 {
				return []any{node[idx]}, true, node[idx]
			}
			vals, ok, rv := extractParts(node[idx], rest)
			if ok {
				return vals, true, rv
			}
		}
		// Otherwise traverse into array elements (e.g. items.sku matches [{sku: "a"}, {sku: "b"}]).
		var out []any
		found := false
		for _, elem := range node {
			if subDoc, ok := elem.(Doc); ok {
				vals, ok2, _ := extractParts(subDoc, parts)
				if ok2 {
					found = true
					out = append(out, vals...)
				}
			} else if subArr, ok := elem.([]any); ok {
				vals, ok2, _ := extractParts(subArr, parts)
				if ok2 {
					found = true
					out = append(out, vals...)
				}
			}
		}
		if !found {
			return nil, false, nil
		}
		return out, true, out
	default:
		return nil, false, nil
	}
}

// --- Sorting ---

// SortDocs sorts docs in-place according to a MongoDB sort specification (e.g. [{age, -1}, {name, 1}]).
func SortDocs(docs []Doc, sortSpec Doc) {
	if len(sortSpec) == 0 || len(docs) <= 1 {
		return
	}
	sort.SliceStable(docs, func(i, j int) bool {
		for _, spec := range sortSpec {
			dir := int64(1)
			if n, ok := asInt64(spec.Value); ok && n < 0 {
				dir = -1
			}
			va := sortKeyValue(docs[i], spec.Key, dir)
			vb := sortKeyValue(docs[j], spec.Key, dir)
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

func sortKeyValue(doc Doc, path string, dir int64) any {
	vals, exists, raw := extractFieldValues(doc, path)
	if !exists {
		return nil
	}
	if arr, ok := raw.([]any); ok && len(arr) > 0 {
		best := arr[0]
		for _, item := range arr[1:] {
			c := CompareBSON(item, best)
			if (dir >= 0 && c < 0) || (dir < 0 && c > 0) {
				best = item
			}
		}
		return best
	}
	if len(vals) > 0 {
		return vals[0]
	}
	return nil
}

// --- Projection ---

// ApplyProjection applies MongoDB find/aggregate projection rules to doc.
func ApplyProjection(doc Doc, proj Doc) (Doc, error) {
	return ApplyProjectionWithVars(doc, proj, nil)
}

// ApplyProjectionWithVars applies MongoDB projection rules with optional $$var bindings.
func ApplyProjectionWithVars(doc Doc, proj Doc, vars map[string]any) (Doc, error) {
	if len(proj) == 0 {
		return doc.Clone(), nil
	}

	hasInclude := false
	hasExclude := false
	includeID := true
	explicitID := false

	for _, e := range proj {
		if e.Key == "_id" {
			explicitID = true
			includeID = isTruthyProj(e.Value)
			continue
		}
		if isTruthyProj(e.Value) {
			hasInclude = true
		} else {
			hasExclude = true
		}
	}

	if hasInclude && hasExclude {
		return nil, fmt.Errorf("cannot do exclusion on field in inclusion projection")
	}

	if !hasInclude && !hasExclude {
		// Only _id was specified
		out := doc.Clone()
		if explicitID && !includeID {
			out.Delete("_id")
		}
		return out, nil
	}

	if hasInclude {
		out := Doc{}
		if includeID {
			if id, ok := doc.Get("_id"); ok {
				out.Set("_id", CloneValue(id))
			}
		}
		for _, e := range proj {
			if e.Key == "_id" {
				continue
			}
			if !isTruthyProj(e.Value) {
				continue
			}
			// Support expression / rename in projection if value is string starting with "$" or Doc
			if s, ok := e.Value.(string); ok && strings.HasPrefix(s, "$") {
				if val, exists := evalFieldRefWithVars(doc, s, vars); exists {
					out.Set(e.Key, CloneValue(val))
				}
				continue
			}
			if subExpr, ok := e.Value.(Doc); ok && isOperatorDoc(subExpr) {
				out.Set(e.Key, evalExprWithVars(doc, subExpr, vars))
				continue
			}
			_, exists, raw := extractFieldValues(doc, e.Key)
			if exists {
				setPath(&out, e.Key, CloneValue(raw))
			}
		}
		return out, nil
	}

	// Exclusion mode
	out := doc.Clone()
	if explicitID && !includeID {
		out.Delete("_id")
	}
	for _, e := range proj {
		if e.Key == "_id" {
			continue
		}
		if !isTruthyProj(e.Value) {
			unsetPath(&out, e.Key)
		}
	}
	return out, nil
}

func isTruthyProj(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int32:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	case string, Doc:
		return true
	default:
		return false
	}
}
