package mongo

import "fmt"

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
