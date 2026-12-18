package mongo

import (
	"fmt"
	"math/rand/v2"
	"strings"
)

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

func stageGroup(docs []Doc, spec Doc, vars map[string]any) ([]Doc, error) {
	idExpr, hasID := spec.Get("_id")
	if !hasID {
		return nil, fmt.Errorf("$group requires an _id field")
	}

	buckets := make(map[string]*groupBucket)
	var order []string

	for _, d := range docs {
		groupID := evalExprWithVars(d, idExpr, vars)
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
			val, err := evalAccumulatorWithVars(accDoc[0].Key, accDoc[0].Value, b.docs, vars)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", field.Key, err)
			}
			res = append(res, Elem{Key: field.Key, Value: val})
		}
		out = append(out, res)
	}
	return out, nil
}

func evalAccumulatorWithVars(op string, expr any, docs []Doc, vars map[string]any) (any, error) {
	switch op {
	case "$sum":
		var intSum int64
		var floatSum float64
		hasFloat := false
		for _, d := range docs {
			v := evalExprWithVars(d, expr, vars)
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
			v := evalExprWithVars(d, expr, vars)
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
			v := evalExprWithVars(d, expr, vars)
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
			v := evalExprWithVars(d, expr, vars)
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
			v := evalExprWithVars(d, expr, vars)
			if v != nil {
				arr = append(arr, CloneValue(v))
			}
		}
		return arr, nil

	case "$addToSet":
		seen := make(map[string]struct{})
		arr := make([]any, 0)
		for _, d := range docs {
			v := evalExprWithVars(d, expr, vars)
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
		return CloneValue(evalExprWithVars(docs[0], expr, vars)), nil

	case "$last":
		if len(docs) == 0 {
			return nil, nil
		}
		return CloneValue(evalExprWithVars(docs[len(docs)-1], expr, vars)), nil

	case "$count":
		return int32(len(docs)), nil

	default:
		return nil, fmt.Errorf("unknown accumulator %q", op)
	}
}

func stageFacet(docs []Doc, spec Doc, lookup CollectionLookup, vars map[string]any) ([]Doc, error) {
	res := make(Doc, 0, len(spec))
	for _, elem := range spec {
		subPipe, ok := elem.Value.([]any)
		if !ok {
			return nil, fmt.Errorf("$facet field %q must be a pipeline array", elem.Key)
		}
		subDocs, err := runPipeline(docs, subPipe, lookup, vars, nil)
		if err != nil {
			return nil, fmt.Errorf("$facet %q: %w", elem.Key, err)
		}
		arr := make([]any, len(subDocs))
		for i, sd := range subDocs {
			arr[i] = sd
		}
		res = append(res, Elem{Key: elem.Key, Value: arr})
	}
	return []Doc{res}, nil
}

func stageBucket(docs []Doc, spec Doc, vars map[string]any) ([]Doc, error) {
	groupBy, hasGB := spec.Get("groupBy")
	if !hasGB {
		return nil, fmt.Errorf("$bucket requires a 'groupBy' expression")
	}
	boundaries, hasB := spec.Array("boundaries")
	if !hasB || len(boundaries) < 2 {
		return nil, fmt.Errorf("$bucket requires 'boundaries' array with at least 2 elements")
	}
	for i := 1; i < len(boundaries); i++ {
		if CompareBSON(boundaries[i-1], boundaries[i]) >= 0 {
			return nil, fmt.Errorf("$bucket boundaries must be in strictly ascending order")
		}
	}

	defaultVal, hasDefault := spec.Get("default")
	outputSpec, hasOutput := spec.SubDoc("output")
	if !hasOutput {
		outputSpec = Doc{{Key: "count", Value: Doc{{Key: "$sum", Value: int32(1)}}}}
	}

	buckets := make([][]Doc, len(boundaries)-1)
	var defaultBucket []Doc

	for _, d := range docs {
		v := evalExprWithVars(d, groupBy, vars)
		placed := false
		if v != nil && CompareBSON(v, boundaries[0]) >= 0 && CompareBSON(v, boundaries[len(boundaries)-1]) < 0 {
			for i := 0; i < len(boundaries)-1; i++ {
				if CompareBSON(v, boundaries[i]) >= 0 && CompareBSON(v, boundaries[i+1]) < 0 {
					buckets[i] = append(buckets[i], d)
					placed = true
					break
				}
			}
		}
		if !placed {
			if !hasDefault {
				return nil, fmt.Errorf("$bucket could not find a matching branch for an input, and no default was specified")
			}
			defaultBucket = append(defaultBucket, d)
		}
	}

	emitBucket := func(id any, bdocs []Doc) (Doc, error) {
		res := Doc{{Key: "_id", Value: CloneValue(id)}}
		for _, field := range outputSpec {
			accDoc, ok := field.Value.(Doc)
			if !ok || len(accDoc) != 1 {
				return nil, fmt.Errorf("$bucket output accumulator for %q must be a single-key document", field.Key)
			}
			val, err := evalAccumulatorWithVars(accDoc[0].Key, accDoc[0].Value, bdocs, vars)
			if err != nil {
				return nil, fmt.Errorf("$bucket output %q: %w", field.Key, err)
			}
			res = append(res, Elem{Key: field.Key, Value: val})
		}
		return res, nil
	}

	var out []Doc
	for i, bdocs := range buckets {
		if len(bdocs) == 0 {
			continue
		}
		doc, err := emitBucket(boundaries[i], bdocs)
		if err != nil {
			return nil, err
		}
		out = append(out, doc)
	}
	if len(defaultBucket) > 0 {
		doc, err := emitBucket(defaultVal, defaultBucket)
		if err != nil {
			return nil, err
		}
		out = append(out, doc)
	}
	return out, nil
}

func stageUnionWith(docs []Doc, spec any, lookup CollectionLookup, vars map[string]any) ([]Doc, error) {
	var collName string
	var subPipe []any
	switch s := spec.(type) {
	case string:
		collName = s
	case Doc:
		collName = s.String("coll", "")
		if p, ok := s.Array("pipeline"); ok {
			subPipe = p
		}
	default:
		return nil, fmt.Errorf("$unionWith requires a collection string or document")
	}
	if collName == "" {
		return nil, fmt.Errorf("$unionWith requires a non-empty 'coll' name")
	}

	var otherDocs []Doc
	if lookup != nil {
		otherDocs = lookup(collName)
	}
	if len(subPipe) > 0 {
		var err error
		otherDocs, err = runPipeline(otherDocs, subPipe, lookup, vars, nil)
		if err != nil {
			return nil, fmt.Errorf("$unionWith %q: %w", collName, err)
		}
	} else {
		cloned := make([]Doc, len(otherDocs))
		for i, od := range otherDocs {
			cloned[i] = od.Clone()
		}
		otherDocs = cloned
	}
	return append(docs, otherDocs...), nil
}

func stageReplaceRoot(docs []Doc, newRootExpr any, vars map[string]any) ([]Doc, error) {
	out := make([]Doc, 0, len(docs))
	for _, d := range docs {
		val := evalExprWithVars(d, newRootExpr, vars)
		newDoc, ok := val.(Doc)
		if !ok {
			return nil, fmt.Errorf("$replaceRoot/$replaceWith expression must evaluate to a document")
		}
		out = append(out, newDoc.Clone())
	}
	return out, nil
}

func stageSample(docs []Doc, spec Doc) ([]Doc, error) {
	sizeVal, has := spec.Get("size")
	if !has {
		return nil, fmt.Errorf("$sample requires a 'size' field")
	}
	size, ok := asInt64(sizeVal)
	if !ok || size < 0 {
		return nil, fmt.Errorf("$sample size must be a non-negative integer")
	}
	if size == 0 || len(docs) == 0 {
		return []Doc{}, nil
	}
	n := len(docs)
	k := int(size)
	if k > n {
		k = n
	}
	// Partial Fisher-Yates shuffle without replacement on a copy of indices
	indices := make([]int, n)
	for i := range indices {
		indices[i] = i
	}
	out := make([]Doc, k)
	for i := 0; i < k; i++ {
		j := i + rand.IntN(n-i)
		indices[i], indices[j] = indices[j], indices[i]
		out[i] = docs[indices[i]]
	}
	return out, nil
}

func stageLookup(docs []Doc, spec Doc, lookup CollectionLookup, vars map[string]any) ([]Doc, error) {
	from := spec.String("from", "")
	localField := spec.String("localField", "")
	foreignField := spec.String("foreignField", "")
	asField := spec.String("as", "")
	letDoc, hasLet := spec.SubDoc("let")
	subPipe, hasPipe := spec.Array("pipeline")

	if from == "" || asField == "" {
		return nil, fmt.Errorf("$lookup requires 'from' and 'as'")
	}
	hasFieldJoin := localField != "" || foreignField != ""
	if hasFieldJoin && (localField == "" || foreignField == "") {
		return nil, fmt.Errorf("$lookup requires both 'localField' and 'foreignField'")
	}
	if !hasFieldJoin && !hasPipe {
		return nil, fmt.Errorf("$lookup requires either 'localField'/'foreignField' or 'pipeline'")
	}

	var foreignDocs []Doc
	if lookup != nil {
		foreignDocs = lookup(from)
	}

	buildSubVars := func(d Doc) map[string]any {
		if !hasLet && len(vars) == 0 {
			return nil
		}
		sv := make(map[string]any, len(vars)+len(letDoc))
		for k, v := range vars {
			sv[k] = v
		}
		for _, elem := range letDoc {
			sv[elem.Key] = CloneValue(evalExprWithVars(d, elem.Value, vars))
		}
		return sv
	}

	// Sub-pipeline without localField/foreignField
	if !hasFieldJoin {
		out := make([]Doc, len(docs))
		for i, d := range docs {
			cp := d.Clone()
			subVars := buildSubVars(d)
			matched, err := runPipeline(foreignDocs, subPipe, lookup, subVars, nil)
			if err != nil {
				return nil, fmt.Errorf("$lookup pipeline: %w", err)
			}
			joined := make([]any, len(matched))
			for j, m := range matched {
				joined[j] = m
			}
			setPath(&cp, asField, joined)
			out[i] = cp
		}
		return out, nil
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
		var matchedDocs []Doc
		if !exists {
			for _, m := range foreignIdx[canonicalKey(nil)] {
				matchedDocs = append(matchedDocs, m.Clone())
			}
		} else {
			// Deduplicate joined foreign docs by _id if localField is an array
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
					matchedDocs = append(matchedDocs, m.Clone())
				}
			}
		}
		if hasPipe {
			subVars := buildSubVars(d)
			var err error
			matchedDocs, err = runPipeline(matchedDocs, subPipe, lookup, subVars, nil)
			if err != nil {
				return nil, fmt.Errorf("$lookup pipeline: %w", err)
			}
		}
		joined := make([]any, len(matchedDocs))
		for j, m := range matchedDocs {
			joined[j] = m
		}
		setPath(&cp, asField, joined)
		out[i] = cp
	}
	return out, nil
}
