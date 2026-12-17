package mongo

import (
	"fmt"
	"strings"
)

// CollectionLookup resolves all documents in a sibling collection within the same database for $lookup.
type CollectionLookup func(collName string) []Doc

// RunPipeline executes a MongoDB aggregation pipeline over docs.
func RunPipeline(docs []Doc, pipeline []any, lookup CollectionLookup) ([]Doc, error) {
	curr := make([]Doc, len(docs))
	for i, d := range docs {
		curr[i] = d.Clone()
	}

	for idx, rawStage := range pipeline {
		stageDoc, ok := rawStage.(Doc)
		if !ok || len(stageDoc) != 1 {
			return nil, fmt.Errorf("pipeline stage %d must be a single-key document", idx)
		}
		stageName := stageDoc[0].Key
		stageSpec := stageDoc[0].Value

		var err error
		switch stageName {
		case "$match":
			filter, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$match requires a document")
			}
			var matched []Doc
			for _, d := range curr {
				ok, err := MatchFilter(d, filter)
				if err != nil {
					return nil, err
				}
				if ok {
					matched = append(matched, d)
				}
			}
			curr = matched

		case "$project":
			proj, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$project requires a document")
			}
			next := make([]Doc, 0, len(curr))
			for _, d := range curr {
				p, err := ApplyProjection(d, proj)
				if err != nil {
					return nil, err
				}
				next = append(next, p)
			}
			curr = next

		case "$addFields", "$set":
			fields, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("%s requires a document", stageName)
			}
			for i := range curr {
				d := curr[i]
				for _, f := range fields {
					val := evalExpr(d, f.Value)
					setPath(&d, f.Key, CloneValue(val))
				}
				curr[i] = d
			}

		case "$unset":
			var fields []string
			switch u := stageSpec.(type) {
			case string:
				fields = []string{u}
			case []any:
				for _, item := range u {
					if s, ok := item.(string); ok {
						fields = append(fields, s)
					}
				}
			default:
				return nil, fmt.Errorf("$unset requires string or array of strings")
			}
			for i := range curr {
				d := curr[i]
				for _, f := range fields {
					unsetPath(&d, f)
				}
				curr[i] = d
			}

		case "$sort":
			sortSpec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$sort requires a document")
			}
			SortDocs(curr, sortSpec)

		case "$skip":
			n, ok := asInt64(stageSpec)
			if !ok || n < 0 {
				return nil, fmt.Errorf("$skip requires a non-negative integer")
			}
			if int(n) >= len(curr) {
				curr = nil
			} else {
				curr = curr[int(n):]
			}

		case "$limit":
			n, ok := asInt64(stageSpec)
			if !ok || n < 0 {
				return nil, fmt.Errorf("$limit requires a non-negative integer")
			}
			if int(n) < len(curr) {
				curr = curr[:int(n)]
			}

		case "$count":
			fieldName, ok := stageSpec.(string)
			if !ok || fieldName == "" {
				return nil, fmt.Errorf("$count requires a non-empty string")
			}
			if len(curr) == 0 {
				curr = nil
			} else {
				curr = []Doc{{{Key: fieldName, Value: int32(len(curr))}}}
			}

		case "$unwind":
			curr, err = stageUnwind(curr, stageSpec)
			if err != nil {
				return nil, err
			}

		case "$group":
			groupSpec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$group requires a document")
			}
			curr, err = stageGroup(curr, groupSpec)
			if err != nil {
				return nil, err
			}

		case "$sortByCount":
			grouped, err := stageGroup(curr, Doc{
				{Key: "_id", Value: stageSpec},
				{Key: "count", Value: Doc{{Key: "$sum", Value: int32(1)}}},
			})
			if err != nil {
				return nil, err
			}
			SortDocs(grouped, Doc{{Key: "count", Value: int32(-1)}})
			curr = grouped

		case "$lookup":
			spec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$lookup requires a document")
			}
			curr, err = stageLookup(curr, spec, lookup)
			if err != nil {
				return nil, err
			}

		default:
			return nil, fmt.Errorf("unrecognized pipeline stage name: %q", stageName)
		}
	}

	if curr == nil {
		curr = []Doc{}
	}
	return curr, nil
}

func stageUnwind(docs []Doc, spec any) ([]Doc, error) {
	var path string
	preserveNull := false
	includeIdx := ""

	switch s := spec.(type) {
	case string:
		path = s
	case Doc:
		path = s.String("path", "")
		preserveNull = s.Bool("preserveNullAndEmptyArrays", false)
		includeIdx = s.String("includeArrayIndex", "")
	default:
		return nil, fmt.Errorf("$unwind requires a string or document")
	}
	if !strings.HasPrefix(path, "$") || len(path) < 2 {
		return nil, fmt.Errorf("$unwind path must start with '$'")
	}
	fieldPath := path[1:]

	var out []Doc
	for _, d := range docs {
		_, exists, raw := extractFieldValues(d, fieldPath)
		if !exists || raw == nil {
			if preserveNull {
				cp := d.Clone()
				if includeIdx != "" {
					setPath(&cp, includeIdx, nil)
				}
				out = append(out, cp)
			}
			continue
		}
		arr, isArr := raw.([]any)
		if !isArr {
			cp := d.Clone()
			if includeIdx != "" {
				setPath(&cp, includeIdx, nil)
			}
			out = append(out, cp)
			continue
		}
		if len(arr) == 0 {
			if preserveNull {
				cp := d.Clone()
				unsetPath(&cp, fieldPath)
				if includeIdx != "" {
					setPath(&cp, includeIdx, nil)
				}
				out = append(out, cp)
			}
			continue
		}
		for i, elem := range arr {
			cp := d.Clone()
			setPath(&cp, fieldPath, CloneValue(elem))
			if includeIdx != "" {
				setPath(&cp, includeIdx, int64(i))
			}
			out = append(out, cp)
		}
	}
	return out, nil
}

type groupBucket struct {
	id   any
	docs []Doc
}

func stageGroup(docs []Doc, spec Doc) ([]Doc, error) {
	idExpr, hasID := spec.Get("_id")
	if !hasID {
		return nil, fmt.Errorf("$group requires an _id field")
	}

	buckets := make(map[string]*groupBucket)
	var order []string

	for _, d := range docs {
		groupID := evalExpr(d, idExpr)
		k := canonicalKey(groupID)
		b, ok := buckets[k]
		if !ok {
			b = &groupBucket{id: CloneValue(groupID)}
			buckets[k] = b
			order = append(order, k)
		}
		b.docs = append(b.docs, d)
	}

	out := make([]Doc, 0, len(order))
	for _, k := range order {
		b := buckets[k]
		res := Doc{{Key: "_id", Value: b.id}}
		for _, field := range spec {
			if field.Key == "_id" {
				continue
			}
			accDoc, ok := field.Value.(Doc)
			if !ok || len(accDoc) != 1 {
				return nil, fmt.Errorf("accumulator for %q must be a single-key document", field.Key)
			}
			val, err := evalAccumulator(accDoc[0].Key, accDoc[0].Value, b.docs)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", field.Key, err)
			}
			res = append(res, Elem{Key: field.Key, Value: val})
		}
		out = append(out, res)
	}
	return out, nil
}

func evalAccumulator(op string, expr any, docs []Doc) (any, error) {
	switch op {
	case "$sum":
		var intSum int64
		var floatSum float64
		hasFloat := false
		for _, d := range docs {
			v := evalExpr(d, expr)
			if iv, ok := toExactInt64(v); ok {
				intSum += iv
			} else if fv, ok := asFloat64(v); ok {
				hasFloat = true
				floatSum += fv
			}
		}
		if hasFloat {
			return float64(intSum) + floatSum, nil
		}
		return intSum, nil

	case "$avg":
		var sum float64
		var count int64
		for _, d := range docs {
			v := evalExpr(d, expr)
			if fv, ok := asFloat64(v); ok {
				sum += fv
				count++
			}
		}
		if count == 0 {
			return nil, nil
		}
		return sum / float64(count), nil

	case "$min":
		var best any
		found := false
		for _, d := range docs {
			v := evalExpr(d, expr)
			if v == nil {
				continue
			}
			if !found || CompareBSON(v, best) < 0 {
				best = v
				found = true
			}
		}
		return CloneValue(best), nil

	case "$max":
		var best any
		found := false
		for _, d := range docs {
			v := evalExpr(d, expr)
			if v == nil {
				continue
			}
			if !found || CompareBSON(v, best) > 0 {
				best = v
				found = true
			}
		}
		return CloneValue(best), nil

	case "$push":
		arr := make([]any, 0, len(docs))
		for _, d := range docs {
			v := evalExpr(d, expr)
			if v != nil {
				arr = append(arr, CloneValue(v))
			}
		}
		return arr, nil

	case "$addToSet":
		seen := make(map[string]struct{})
		arr := make([]any, 0)
		for _, d := range docs {
			v := evalExpr(d, expr)
			if v == nil {
				continue
			}
			ck := canonicalKey(v)
			if _, ok := seen[ck]; !ok {
				seen[ck] = struct{}{}
				arr = append(arr, CloneValue(v))
			}
		}
		return arr, nil

	case "$first":
		if len(docs) == 0 {
			return nil, nil
		}
		return CloneValue(evalExpr(docs[0], expr)), nil

	case "$last":
		if len(docs) == 0 {
			return nil, nil
		}
		return CloneValue(evalExpr(docs[len(docs)-1], expr)), nil

	case "$count":
		return int32(len(docs)), nil

	default:
		return nil, fmt.Errorf("unknown accumulator %q", op)
	}
}

func stageLookup(docs []Doc, spec Doc, lookup CollectionLookup) ([]Doc, error) {
	from := spec.String("from", "")
	localField := spec.String("localField", "")
	foreignField := spec.String("foreignField", "")
	asField := spec.String("as", "")
	if from == "" || asField == "" {
		return nil, fmt.Errorf("$lookup requires 'from' and 'as'")
	}

	var foreignDocs []Doc
	if lookup != nil {
		foreignDocs = lookup(from)
	}

	// Build a hash map on foreignField for O(N + M) join performance!
	foreignIdx := make(map[string][]Doc, len(foreignDocs))
	for _, fd := range foreignDocs {
		vals, exists, _ := extractFieldValues(fd, foreignField)
		if !exists {
			foreignIdx[canonicalKey(nil)] = append(foreignIdx[canonicalKey(nil)], fd)
			continue
		}
		seenKeys := make(map[string]struct{})
		for _, v := range expandCandidateValues(vals) {
			ck := canonicalKey(v)
			if _, dup := seenKeys[ck]; !dup {
				seenKeys[ck] = struct{}{}
				foreignIdx[ck] = append(foreignIdx[ck], fd)
			}
		}
	}

	out := make([]Doc, len(docs))
	for i, d := range docs {
		cp := d.Clone()
		vals, exists, _ := extractFieldValues(d, localField)
		var joined []any
		if !exists {
			for _, m := range foreignIdx[canonicalKey(nil)] {
				joined = append(joined, m.Clone())
			}
		} else {
			// Deduplicate joined foreign docs by pointer/index if localField is an array
			added := make(map[string]struct{})
			for _, v := range expandCandidateValues(vals) {
				for _, m := range foreignIdx[canonicalKey(v)] {
					if id, hasID := m.Get("_id"); hasID {
						ik := canonicalKey(id)
						if _, dup := added[ik]; dup {
							continue
						}
						added[ik] = struct{}{}
					}
					joined = append(joined, m.Clone())
				}
			}
		}
		if joined == nil {
			joined = []any{}
		}
		setPath(&cp, asField, joined)
		out[i] = cp
	}
	return out, nil
}

// --- Expression Evaluator ---

func evalFieldRef(doc Doc, ref string) (any, bool) {
	if !strings.HasPrefix(ref, "$") || len(ref) < 2 {
		return nil, false
	}
	if ref == "$$ROOT" {
		return doc.Clone(), true
	}
	_, exists, raw := extractFieldValues(doc, ref[1:])
	return raw, exists
}

func evalExpr(doc Doc, expr any) any {
	switch e := expr.(type) {
	case string:
		if strings.HasPrefix(e, "$") {
			val, exists := evalFieldRef(doc, e)
			if !exists {
				return nil
			}
			return val
		}
		return e

	case []any:
		out := make([]any, len(e))
		for i, item := range e {
			out[i] = evalExpr(doc, item)
		}
		return out

	case Doc:
		if len(e) == 1 && strings.HasPrefix(e[0].Key, "$") {
			return evalOperatorExpr(doc, e[0].Key, e[0].Value)
		}
		out := make(Doc, len(e))
		for i, elem := range e {
			out[i] = Elem{Key: elem.Key, Value: evalExpr(doc, elem.Value)}
		}
		return out

	default:
		return expr
	}
}

func evalOperatorExpr(doc Doc, op string, arg any) any {
	switch op {
	case "$literal":
		return CloneValue(arg)

	case "$add":
		arr, ok := arg.([]any)
		if !ok {
			return nil
		}
		var sum float64
		allInt := true
		var intSum int64
		for _, item := range arr {
			v := evalExpr(doc, item)
			if iv, ok := toExactInt64(v); ok {
				intSum += iv
				sum += float64(iv)
			} else if fv, ok := asFloat64(v); ok {
				allInt = false
				sum += fv
			} else {
				return nil
			}
		}
		if allInt {
			return intSum
		}
		return sum

	case "$subtract":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return nil
		}
		a := evalExpr(doc, arr[0])
		b := evalExpr(doc, arr[1])
		if ai, okA := toExactInt64(a); okA {
			if bi, okB := toExactInt64(b); okB {
				return ai - bi
			}
		}
		af, okA := asFloat64(a)
		bf, okB := asFloat64(b)
		if okA && okB {
			return af - bf
		}
		return nil

	case "$multiply":
		arr, ok := arg.([]any)
		if !ok || len(arr) == 0 {
			return nil
		}
		prod := float64(1)
		intProd := int64(1)
		allInt := true
		for _, item := range arr {
			v := evalExpr(doc, item)
			if iv, ok := toExactInt64(v); ok {
				intProd *= iv
				prod *= float64(iv)
			} else if fv, ok := asFloat64(v); ok {
				allInt = false
				prod *= fv
			} else {
				return nil
			}
		}
		if allInt {
			return intProd
		}
		return prod

	case "$divide":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return nil
		}
		af, okA := asFloat64(evalExpr(doc, arr[0]))
		bf, okB := asFloat64(evalExpr(doc, arr[1]))
		if !okA || !okB || bf == 0 {
			return nil
		}
		return af / bf

	case "$concat":
		arr, ok := arg.([]any)
		if !ok {
			return nil
		}
		var sb strings.Builder
		for _, item := range arr {
			v := evalExpr(doc, item)
			if v == nil {
				return nil
			}
			s, ok := v.(string)
			if !ok {
				sb.WriteString(fmt.Sprint(v))
			} else {
				sb.WriteString(s)
			}
		}
		return sb.String()

	case "$toLower":
		v := evalExpr(doc, arg)
		if s, ok := v.(string); ok {
			return strings.ToLower(s)
		}
		return ""

	case "$toUpper":
		v := evalExpr(doc, arg)
		if s, ok := v.(string); ok {
			return strings.ToUpper(s)
		}
		return ""

	case "$size":
		v := evalExpr(doc, arg)
		if arr, ok := v.([]any); ok {
			return int32(len(arr))
		}
		return int32(0)

	case "$ifNull":
		arr, ok := arg.([]any)
		if !ok || len(arr) < 2 {
			return nil
		}
		for _, item := range arr[:len(arr)-1] {
			if v := evalExpr(doc, item); v != nil {
				return v
			}
		}
		return evalExpr(doc, arr[len(arr)-1])

	case "$cond":
		switch c := arg.(type) {
		case []any:
			if len(c) == 3 {
				if isTruthyExpr(evalExpr(doc, c[0])) {
					return evalExpr(doc, c[1])
				}
				return evalExpr(doc, c[2])
			}
		case Doc:
			condV, _ := c.Get("if")
			thenV, _ := c.Get("then")
			elseV, _ := c.Get("else")
			if isTruthyExpr(evalExpr(doc, condV)) {
				return evalExpr(doc, thenV)
			}
			return evalExpr(doc, elseV)
		}
		return nil

	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return false
		}
		cmp := CompareBSON(evalExpr(doc, arr[0]), evalExpr(doc, arr[1]))
		switch op {
		case "$eq":
			return cmp == 0
		case "$ne":
			return cmp != 0
		case "$gt":
			return cmp > 0
		case "$gte":
			return cmp >= 0
		case "$lt":
			return cmp < 0
		case "$lte":
			return cmp <= 0
		}
	}
	return nil
}

func isTruthyExpr(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case int32:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	default:
		return true
	}
}
