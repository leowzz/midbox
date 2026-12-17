package mongo

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
)

// CollectionLookup resolves all documents in a sibling collection within the same database for $lookup / $unionWith.
type CollectionLookup func(collName string) []Doc

type mergeSpec struct {
	TargetDB       string
	TargetColl     string
	On             []string
	WhenMatched    string // "merge" (default), "replace", "keepExisting", "fail"
	WhenNotMatched string // "insert" (default), "discard", "fail"
}

type pipelineWriteHooks struct {
	defaultDB string
	out       func(targetDB, targetColl string, docs []Doc) error
	merge     func(spec mergeSpec, docs []Doc) error
}

// RunPipeline executes a MongoDB aggregation pipeline over docs.
func RunPipeline(docs []Doc, pipeline []any, lookup CollectionLookup) ([]Doc, error) {
	return runPipeline(docs, pipeline, lookup, nil, nil)
}

func runPipeline(docs []Doc, pipeline []any, lookup CollectionLookup, vars map[string]any, hooks *pipelineWriteHooks) ([]Doc, error) {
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
				ok, err := MatchFilterWithVars(d, filter, vars)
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
				p, err := ApplyProjectionWithVars(d, proj, vars)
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
					val := evalExprWithVars(d, f.Value, vars)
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
			curr, err = stageGroup(curr, groupSpec, vars)
			if err != nil {
				return nil, err
			}

		case "$sortByCount":
			grouped, err := stageGroup(curr, Doc{
				{Key: "_id", Value: stageSpec},
				{Key: "count", Value: Doc{{Key: "$sum", Value: int32(1)}}},
			}, vars)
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
			curr, err = stageLookup(curr, spec, lookup, vars)
			if err != nil {
				return nil, err
			}

		case "$facet":
			spec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$facet requires a document")
			}
			curr, err = stageFacet(curr, spec, lookup, vars)
			if err != nil {
				return nil, err
			}

		case "$bucket":
			spec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$bucket requires a document")
			}
			curr, err = stageBucket(curr, spec, vars)
			if err != nil {
				return nil, err
			}

		case "$unionWith":
			curr, err = stageUnionWith(curr, stageSpec, lookup, vars)
			if err != nil {
				return nil, err
			}

		case "$replaceRoot":
			spec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$replaceRoot requires a document")
			}
			newRootExpr, has := spec.Get("newRoot")
			if !has {
				return nil, fmt.Errorf("$replaceRoot requires a 'newRoot' field")
			}
			curr, err = stageReplaceRoot(curr, newRootExpr, vars)
			if err != nil {
				return nil, err
			}

		case "$replaceWith":
			curr, err = stageReplaceRoot(curr, stageSpec, vars)
			if err != nil {
				return nil, err
			}

		case "$sample":
			spec, ok := stageSpec.(Doc)
			if !ok {
				return nil, fmt.Errorf("$sample requires a document")
			}
			curr, err = stageSample(curr, spec)
			if err != nil {
				return nil, err
			}

		case "$out":
			if idx != len(pipeline)-1 {
				return nil, fmt.Errorf("$out can only be the final stage in the pipeline")
			}
			if hooks == nil || hooks.out == nil {
				return nil, fmt.Errorf("$out is not allowed in this pipeline context")
			}
			targetDB, targetColl, err := parseOutTarget(hooks.defaultDB, stageSpec)
			if err != nil {
				return nil, err
			}
			if err := hooks.out(targetDB, targetColl, curr); err != nil {
				return nil, err
			}
			curr = []Doc{}

		case "$merge":
			if idx != len(pipeline)-1 {
				return nil, fmt.Errorf("$merge can only be the final stage in the pipeline")
			}
			if hooks == nil || hooks.merge == nil {
				return nil, fmt.Errorf("$merge is not allowed in this pipeline context")
			}
			ms, err := parseMergeSpec(hooks.defaultDB, stageSpec)
			if err != nil {
				return nil, err
			}
			if err := hooks.merge(ms, curr); err != nil {
				return nil, err
			}
			curr = []Doc{}

		default:
			return nil, fmt.Errorf("unrecognized pipeline stage name: %q", stageName)
		}
	}

	if curr == nil {
		curr = []Doc{}
	}
	return curr, nil
}

func pipelineHasWriteStage(pipeline []any) bool {
	if len(pipeline) == 0 {
		return false
	}
	last, ok := pipeline[len(pipeline)-1].(Doc)
	if !ok || len(last) != 1 {
		return false
	}
	return last[0].Key == "$out" || last[0].Key == "$merge"
}

func parseOutTarget(defaultDB string, spec any) (string, string, error) {
	switch s := spec.(type) {
	case string:
		if s == "" {
			return "", "", fmt.Errorf("$out target collection name cannot be empty")
		}
		return defaultDB, s, nil
	case Doc:
		db := s.String("db", defaultDB)
		coll := s.String("coll", "")
		if db == "" || coll == "" {
			return "", "", fmt.Errorf("$out requires non-empty 'db' and 'coll'")
		}
		return db, coll, nil
	default:
		return "", "", fmt.Errorf("$out requires a collection name string or {db, coll} document")
	}
}

func parseMergeSpec(defaultDB string, spec any) (mergeSpec, error) {
	ms := mergeSpec{
		TargetDB:       defaultDB,
		On:             []string{"_id"},
		WhenMatched:    "merge",
		WhenNotMatched: "insert",
	}
	switch s := spec.(type) {
	case string:
		if s == "" {
			return ms, fmt.Errorf("$merge target collection cannot be empty")
		}
		ms.TargetColl = s
		return ms, nil
	case Doc:
		intoVal, hasInto := s.Get("into")
		if !hasInto {
			return ms, fmt.Errorf("$merge requires an 'into' field")
		}
		switch iv := intoVal.(type) {
		case string:
			if iv == "" {
				return ms, fmt.Errorf("$merge 'into' cannot be empty")
			}
			ms.TargetColl = iv
		case Doc:
			ms.TargetDB = iv.String("db", defaultDB)
			ms.TargetColl = iv.String("coll", "")
			if ms.TargetDB == "" || ms.TargetColl == "" {
				return ms, fmt.Errorf("$merge 'into' requires non-empty 'db' and 'coll'")
			}
		default:
			return ms, fmt.Errorf("$merge 'into' must be a string or {db, coll} document")
		}

		if onVal, hasOn := s.Get("on"); hasOn {
			switch ov := onVal.(type) {
			case string:
				if ov == "" {
					return ms, fmt.Errorf("$merge 'on' cannot be empty")
				}
				ms.On = []string{ov}
			case []any:
				if len(ov) == 0 {
					return ms, fmt.Errorf("$merge 'on' array cannot be empty")
				}
				ms.On = make([]string, 0, len(ov))
				for _, item := range ov {
					str, ok := item.(string)
					if !ok || str == "" {
						return ms, fmt.Errorf("$merge 'on' elements must be non-empty strings")
					}
					ms.On = append(ms.On, str)
				}
			default:
				return ms, fmt.Errorf("$merge 'on' must be a string or array of strings")
			}
		}

		if wm := s.String("whenMatched", ""); wm != "" {
			switch wm {
			case "replace", "merge", "keepExisting", "fail":
				ms.WhenMatched = wm
			default:
				return ms, fmt.Errorf("unsupported $merge whenMatched value %q", wm)
			}
		}
		if wnm := s.String("whenNotMatched", ""); wnm != "" {
			switch wnm {
			case "insert", "discard", "fail":
				ms.WhenNotMatched = wnm
			default:
				return ms, fmt.Errorf("unsupported $merge whenNotMatched value %q", wnm)
			}
		}
		return ms, nil
	default:
		return ms, fmt.Errorf("$merge requires a string or document")
	}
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

// --- Expression Evaluator ---

func evalFieldRef(doc Doc, ref string) (any, bool) {
	return evalFieldRefWithVars(doc, ref, nil)
}

func evalFieldRefWithVars(doc Doc, ref string, vars map[string]any) (any, bool) {
	if !strings.HasPrefix(ref, "$") || len(ref) < 2 {
		return nil, false
	}
	if ref == "$$ROOT" || ref == "$$CURRENT" {
		return doc.Clone(), true
	}
	if strings.HasPrefix(ref, "$$") {
		if vars == nil {
			return nil, false
		}
		varPath := ref[2:]
		varName, subPath, hasSub := strings.Cut(varPath, ".")
		val, ok := vars[varName]
		if !ok {
			return nil, false
		}
		if !hasSub {
			return CloneValue(val), true
		}
		_, exists, raw := extractParts(val, strings.Split(subPath, "."))
		return CloneValue(raw), exists
	}
	_, exists, raw := extractFieldValues(doc, ref[1:])
	return raw, exists
}

func evalExpr(doc Doc, expr any) any {
	return evalExprWithVars(doc, expr, nil)
}

func evalExprWithVars(doc Doc, expr any, vars map[string]any) any {
	switch e := expr.(type) {
	case string:
		if strings.HasPrefix(e, "$") {
			val, exists := evalFieldRefWithVars(doc, e, vars)
			if !exists {
				return nil
			}
			return val
		}
		return e

	case []any:
		out := make([]any, len(e))
		for i, item := range e {
			out[i] = evalExprWithVars(doc, item, vars)
		}
		return out

	case Doc:
		if len(e) == 1 && strings.HasPrefix(e[0].Key, "$") {
			return evalOperatorExprWithVars(doc, e[0].Key, e[0].Value, vars)
		}
		out := make(Doc, len(e))
		for i, elem := range e {
			out[i] = Elem{Key: elem.Key, Value: evalExprWithVars(doc, elem.Value, vars)}
		}
		return out

	default:
		return expr
	}
}

func evalOperatorExprWithVars(doc Doc, op string, arg any, vars map[string]any) any {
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
			v := evalExprWithVars(doc, item, vars)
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
		a := evalExprWithVars(doc, arr[0], vars)
		b := evalExprWithVars(doc, arr[1], vars)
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
			v := evalExprWithVars(doc, item, vars)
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
		af, okA := asFloat64(evalExprWithVars(doc, arr[0], vars))
		bf, okB := asFloat64(evalExprWithVars(doc, arr[1], vars))
		if !okA || !okB || bf == 0 {
			return nil
		}
		return af / bf

	case "$mod":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return nil
		}
		a := evalExprWithVars(doc, arr[0], vars)
		b := evalExprWithVars(doc, arr[1], vars)
		if ai, okA := toExactInt64(a); okA {
			if bi, okB := toExactInt64(b); okB && bi != 0 {
				return ai % bi
			}
		}
		af, okA := asFloat64(a)
		bf, okB := asFloat64(b)
		if !okA || !okB || bf == 0 {
			return nil
		}
		return math.Mod(af, bf)

	case "$abs":
		v := evalExprWithVars(doc, arg, vars)
		if iv, ok := toExactInt64(v); ok {
			if iv < 0 {
				return -iv
			}
			return iv
		}
		if fv, ok := asFloat64(v); ok {
			return math.Abs(fv)
		}
		return nil

	case "$ceil":
		if fv, ok := asFloat64(evalExprWithVars(doc, arg, vars)); ok {
			return math.Ceil(fv)
		}
		return nil

	case "$floor":
		if fv, ok := asFloat64(evalExprWithVars(doc, arg, vars)); ok {
			return math.Floor(fv)
		}
		return nil

	case "$concat":
		arr, ok := arg.([]any)
		if !ok {
			return nil
		}
		var sb strings.Builder
		for _, item := range arr {
			v := evalExprWithVars(doc, item, vars)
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
		v := evalExprWithVars(doc, arg, vars)
		if s, ok := v.(string); ok {
			return strings.ToLower(s)
		}
		return ""

	case "$toUpper":
		v := evalExprWithVars(doc, arg, vars)
		if s, ok := v.(string); ok {
			return strings.ToUpper(s)
		}
		return ""

	case "$size":
		v := evalExprWithVars(doc, arg, vars)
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
			if v := evalExprWithVars(doc, item, vars); v != nil {
				return v
			}
		}
		return evalExprWithVars(doc, arr[len(arr)-1], vars)

	case "$cond":
		switch c := arg.(type) {
		case []any:
			if len(c) == 3 {
				if isTruthyExpr(evalExprWithVars(doc, c[0], vars)) {
					return evalExprWithVars(doc, c[1], vars)
				}
				return evalExprWithVars(doc, c[2], vars)
			}
		case Doc:
			condV, _ := c.Get("if")
			thenV, _ := c.Get("then")
			elseV, _ := c.Get("else")
			if isTruthyExpr(evalExprWithVars(doc, condV, vars)) {
				return evalExprWithVars(doc, thenV, vars)
			}
			return evalExprWithVars(doc, elseV, vars)
		}
		return nil

	case "$and":
		arr, ok := arg.([]any)
		if !ok {
			return isTruthyExpr(evalExprWithVars(doc, arg, vars))
		}
		for _, item := range arr {
			if !isTruthyExpr(evalExprWithVars(doc, item, vars)) {
				return false
			}
		}
		return true

	case "$or":
		arr, ok := arg.([]any)
		if !ok {
			return isTruthyExpr(evalExprWithVars(doc, arg, vars))
		}
		for _, item := range arr {
			if isTruthyExpr(evalExprWithVars(doc, item, vars)) {
				return true
			}
		}
		return false

	case "$not":
		if arr, ok := arg.([]any); ok && len(arr) == 1 {
			return !isTruthyExpr(evalExprWithVars(doc, arr[0], vars))
		}
		return !isTruthyExpr(evalExprWithVars(doc, arg, vars))

	case "$in":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return false
		}
		val := evalExprWithVars(doc, arr[0], vars)
		listVal := evalExprWithVars(doc, arr[1], vars)
		list, ok := listVal.([]any)
		if !ok {
			return false
		}
		for _, item := range list {
			if EqualBSON(item, val) {
				return true
			}
		}
		return false

	case "$mergeObjects":
		merged := Doc{}
		var items []any
		if arr, ok := arg.([]any); ok {
			items = arr
		} else {
			items = []any{arg}
		}
		for _, item := range items {
			v := evalExprWithVars(doc, item, vars)
			if sub, ok := v.(Doc); ok {
				for _, e := range sub {
					merged.Set(e.Key, CloneValue(e.Value))
				}
			}
		}
		return merged

	case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte":
		arr, ok := arg.([]any)
		if !ok || len(arr) != 2 {
			return false
		}
		cmp := CompareBSON(evalExprWithVars(doc, arr[0], vars), evalExprWithVars(doc, arr[1], vars))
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
