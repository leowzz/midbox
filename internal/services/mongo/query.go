package mongo

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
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

// MatchFilter evaluates a MongoDB query filter against doc.
func MatchFilter(doc Doc, filter Doc) (bool, error) {
	return MatchFilterWithVars(doc, filter, nil)
}

// MatchFilterWithVars evaluates a MongoDB query filter against doc with optional $$var bindings.
func MatchFilterWithVars(doc Doc, filter Doc, vars map[string]any) (bool, error) {
	if len(filter) == 0 {
		return true, nil
	}
	for _, elem := range filter {
		ok, err := matchClauseWithVars(doc, elem.Key, elem.Value, vars)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func matchClauseWithVars(doc Doc, key string, cond any, vars map[string]any) (bool, error) {
	switch key {
	case "$and":
		arr, ok := cond.([]any)
		if !ok {
			return false, fmt.Errorf("$and must be an array")
		}
		for _, item := range arr {
			sub, ok := item.(Doc)
			if !ok {
				return false, fmt.Errorf("$and elements must be objects")
			}
			m, err := MatchFilterWithVars(doc, sub, vars)
			if err != nil {
				return false, err
			}
			if !m {
				return false, nil
			}
		}
		return true, nil

	case "$or":
		arr, ok := cond.([]any)
		if !ok {
			return false, fmt.Errorf("$or must be an array")
		}
		for _, item := range arr {
			sub, ok := item.(Doc)
			if !ok {
				return false, fmt.Errorf("$or elements must be objects")
			}
			m, err := MatchFilterWithVars(doc, sub, vars)
			if err != nil {
				return false, err
			}
			if m {
				return true, nil
			}
		}
		return false, nil

	case "$nor":
		arr, ok := cond.([]any)
		if !ok {
			return false, fmt.Errorf("$nor must be an array")
		}
		for _, item := range arr {
			sub, ok := item.(Doc)
			if !ok {
				return false, fmt.Errorf("$nor elements must be objects")
			}
			m, err := MatchFilterWithVars(doc, sub, vars)
			if err != nil {
				return false, err
			}
			if m {
				return false, nil
			}
		}
		return true, nil

	case "$expr":
		val := evalExprWithVars(doc, cond, vars)
		return isTruthyExpr(val), nil

	case "$comment":
		return true, nil
	}

	vals, exists, rawVal := extractFieldValues(doc, key)

	// Operator document?
	if condDoc, ok := cond.(Doc); ok && isOperatorDoc(condDoc) {
		return matchOperators(vals, exists, rawVal, condDoc)
	}

	// Direct Regex match
	if rx, ok := cond.(Regex); ok {
		return matchRegexOnValues(vals, exists, rx.Pattern, rx.Options)
	}

	// Direct equality match (with MongoDB array-flattening semantics)
	return matchDirectEqual(vals, exists, cond), nil
}

func isOperatorDoc(d Doc) bool {
	if len(d) == 0 {
		return false
	}
	for _, e := range d {
		if strings.HasPrefix(e.Key, "$") {
			return true
		}
	}
	return false
}

// expandCandidateValues flattens top-level arrays so {tags: "go"} matches {tags: ["go", "db"]}
// while also checking the array itself when comparing against an array target.
func expandCandidateValues(vals []any) []any {
	var out []any
	for _, v := range vals {
		if arr, ok := v.([]any); ok {
			out = append(out, arr...)
		} else {
			out = append(out, v)
		}
	}
	return out
}

func matchDirectEqual(vals []any, exists bool, target any) bool {
	if !exists {
		return target == nil
	}
	for _, v := range vals {
		if EqualBSON(v, target) {
			return true
		}
		if arr, ok := v.([]any); ok {
			for _, item := range arr {
				if EqualBSON(item, target) {
					return true
				}
			}
		}
	}
	return false
}

func matchOperators(vals []any, exists bool, rawVal any, ops Doc) (bool, error) {
	// Collect $options if paired with $regex
	regexOpts := ops.String("$options", "")

	for _, op := range ops {
		switch op.Key {
		case "$options":
			// Handled with $regex
			continue
		case "$eq":
			if !matchDirectEqual(vals, exists, op.Value) {
				return false, nil
			}
		case "$ne":
			if matchDirectEqual(vals, exists, op.Value) {
				return false, nil
			}
		case "$gt":
			if !matchCompare(vals, exists, op.Value, func(c int) bool { return c > 0 }) {
				return false, nil
			}
		case "$gte":
			if !matchCompare(vals, exists, op.Value, func(c int) bool { return c >= 0 }) {
				return false, nil
			}
		case "$lt":
			if !matchCompare(vals, exists, op.Value, func(c int) bool { return c < 0 }) {
				return false, nil
			}
		case "$lte":
			if !matchCompare(vals, exists, op.Value, func(c int) bool { return c <= 0 }) {
				return false, nil
			}
		case "$in":
			arr, ok := op.Value.([]any)
			if !ok {
				return false, fmt.Errorf("$in requires an array")
			}
			matched := false
			for _, cand := range arr {
				if rx, isRx := cand.(Regex); isRx {
					m, err := matchRegexOnValues(vals, exists, rx.Pattern, rx.Options)
					if err != nil {
						return false, err
					}
					if m {
						matched = true
						break
					}
				} else if matchDirectEqual(vals, exists, cand) {
					matched = true
					break
				}
			}
			if !matched {
				return false, nil
			}
		case "$nin":
			arr, ok := op.Value.([]any)
			if !ok {
				return false, fmt.Errorf("$nin requires an array")
			}
			for _, cand := range arr {
				if rx, isRx := cand.(Regex); isRx {
					m, err := matchRegexOnValues(vals, exists, rx.Pattern, rx.Options)
					if err != nil {
						return false, err
					}
					if m {
						return false, nil
					}
				} else if matchDirectEqual(vals, exists, cand) {
					return false, nil
				}
			}
		case "$not":
			switch nv := op.Value.(type) {
			case Regex:
				m, err := matchRegexOnValues(vals, exists, nv.Pattern, nv.Options)
				if err != nil {
					return false, err
				}
				if m {
					return false, nil
				}
			case Doc:
				m, err := matchOperators(vals, exists, rawVal, nv)
				if err != nil {
					return false, err
				}
				if m {
					return false, nil
				}
			default:
				return false, fmt.Errorf("$not requires operator document or regex")
			}
		case "$exists":
			want := toBoolValue(op.Value)
			if exists != want {
				return false, nil
			}
		case "$type":
			if !exists {
				return false, nil
			}
			if !matchBSONType(vals, op.Value) {
				return false, nil
			}
		case "$regex":
			var pat, opt string
			switch rv := op.Value.(type) {
			case string:
				pat = rv
				opt = regexOpts
			case Regex:
				pat = rv.Pattern
				opt = rv.Options
				if regexOpts != "" {
					opt = regexOpts
				}
			default:
				return false, fmt.Errorf("$regex must be string or Regex")
			}
			m, err := matchRegexOnValues(vals, exists, pat, opt)
			if err != nil {
				return false, err
			}
			if !m {
				return false, nil
			}
		case "$size":
			wantSize, ok := asInt64(op.Value)
			if !ok {
				return false, fmt.Errorf("$size requires a number")
			}
			arr, isArr := rawVal.([]any)
			if !exists || !isArr || int64(len(arr)) != wantSize {
				return false, nil
			}
		case "$all":
			targets, ok := op.Value.([]any)
			if !ok {
				return false, fmt.Errorf("$all requires an array")
			}
			if !exists || len(targets) == 0 {
				return false, nil
			}
			for _, t := range targets {
				if td, isDoc := t.(Doc); isDoc {
					if em, hasEM := td.Get("$elemMatch"); hasEM {
						emDoc, ok := em.(Doc)
						if !ok {
							return false, fmt.Errorf("$elemMatch requires a document")
						}
						m, err := matchElemMatch(rawVal, emDoc)
						if err != nil {
							return false, err
						}
						if !m {
							return false, nil
						}
						continue
					}
				}
				if !matchDirectEqual(vals, exists, t) {
					return false, nil
				}
			}
		case "$elemMatch":
			emDoc, ok := op.Value.(Doc)
			if !ok {
				return false, fmt.Errorf("$elemMatch requires a document")
			}
			if !exists {
				return false, nil
			}
			m, err := matchElemMatch(rawVal, emDoc)
			if err != nil {
				return false, err
			}
			if !m {
				return false, nil
			}
		case "$mod":
			arr, ok := op.Value.([]any)
			if !ok || len(arr) != 2 {
				return false, fmt.Errorf("$mod requires an array of [divisor, remainder]")
			}
			divF, okD := asFloat64(arr[0])
			remF, okR := asFloat64(arr[1])
			if !okD || !okR || math.IsNaN(divF) || math.IsInf(divF, 0) || math.IsNaN(remF) || math.IsInf(remF, 0) {
				return false, fmt.Errorf("$mod divisor and remainder must be finite numbers")
			}
			divisor := int64(divF)
			remainder := int64(remF)
			if divisor == 0 {
				return false, fmt.Errorf("$mod divisor cannot be 0")
			}
			if !exists || !matchMod(vals, divisor, remainder) {
				return false, nil
			}
		default:
			return false, fmt.Errorf("unknown query operator %q", op.Key)
		}
	}
	return true, nil
}

func matchMod(vals []any, divisor, remainder int64) bool {
	for _, v := range expandCandidateValues(vals) {
		switch n := v.(type) {
		case int32:
			if int64(n)%divisor == remainder {
				return true
			}
		case int64:
			if n%divisor == remainder {
				return true
			}
		case float64:
			if !math.IsNaN(n) && !math.IsInf(n, 0) && int64(n)%divisor == remainder {
				return true
			}
		}
	}
	return false
}

func matchCompare(vals []any, exists bool, target any, pred func(int) bool) bool {
	if !exists {
		return false
	}
	targetRank := bsonTypeRank(target)
	for _, v := range expandCandidateValues(vals) {
		// MongoDB range comparisons only match values of the same BSON comparison bracket
		if bsonTypeRank(v) != targetRank {
			continue
		}
		if pred(CompareBSON(v, target)) {
			return true
		}
	}
	return false
}

func matchRegexOnValues(vals []any, exists bool, pattern, opts string) (bool, error) {
	if !exists {
		return false, nil
	}
	re, err := compileMongoRegex(pattern, opts)
	if err != nil {
		return false, err
	}
	for _, v := range expandCandidateValues(vals) {
		if s, ok := v.(string); ok && re.MatchString(s) {
			return true, nil
		}
	}
	return false, nil
}

func compileMongoRegex(pattern, opts string) (*regexp.Regexp, error) {
	var flags strings.Builder
	for _, ch := range opts {
		switch ch {
		case 'i', 'm', 's':
			flags.WriteRune(ch)
		}
	}
	expr := pattern
	if flags.Len() > 0 {
		expr = "(?" + flags.String() + ")" + pattern
	}
	return regexp.Compile(expr)
}

func matchElemMatch(rawVal any, cond Doc) (bool, error) {
	arr, ok := rawVal.([]any)
	if !ok {
		return false, nil
	}
	isOp := isOperatorDoc(cond)
	for _, elem := range arr {
		if isOp {
			m, err := matchOperators([]any{elem}, true, elem, cond)
			if err != nil {
				return false, err
			}
			if m {
				return true, nil
			}
		} else if subDoc, ok := elem.(Doc); ok {
			m, err := MatchFilter(subDoc, cond)
			if err != nil {
				return false, err
			}
			if m {
				return true, nil
			}
		}
	}
	return false, nil
}

func matchBSONType(vals []any, spec any) bool {
	checkOne := func(target any) bool {
		for _, v := range vals {
			if valueMatchesType(v, target) {
				return true
			}
			if arr, ok := v.([]any); ok {
				for _, item := range arr {
					if valueMatchesType(item, target) {
						return true
					}
				}
			}
		}
		return false
	}

	if arr, ok := spec.([]any); ok {
		for _, t := range arr {
			if checkOne(t) {
				return true
			}
		}
		return false
	}
	return checkOne(spec)
}

func valueMatchesType(v any, typeSpec any) bool {
	if s, ok := typeSpec.(string); ok {
		switch strings.ToLower(s) {
		case "double":
			_, ok := v.(float64)
			return ok
		case "string":
			_, ok := v.(string)
			return ok
		case "object":
			_, ok := v.(Doc)
			return ok
		case "array":
			_, ok := v.([]any)
			return ok
		case "bindata":
			_, ok := v.(Binary)
			return ok
		case "objectid":
			_, ok := v.(ObjectID)
			return ok
		case "bool":
			_, ok := v.(bool)
			return ok
		case "date":
			_, ok := v.(time.Time)
			return ok
		case "null":
			return v == nil
		case "regex":
			_, ok := v.(Regex)
			return ok
		case "int":
			_, ok := v.(int32)
			return ok
		case "timestamp":
			_, ok := v.(Timestamp)
			return ok
		case "long":
			_, ok := v.(int64)
			return ok
		case "decimal":
			_, ok := v.(Decimal128)
			return ok
		case "number":
			switch v.(type) {
			case int32, int64, int, float64, float32, Decimal128:
				return true
			}
			return false
		case "minkey":
			_, ok := v.(MinKey)
			return ok
		case "maxkey":
			_, ok := v.(MaxKey)
			return ok
		}
		return false
	}

	code, ok := asInt64(typeSpec)
	if !ok {
		return false
	}
	switch code {
	case 1:
		_, ok := v.(float64)
		return ok
	case 2:
		_, ok := v.(string)
		return ok
	case 3:
		_, ok := v.(Doc)
		return ok
	case 4:
		_, ok := v.([]any)
		return ok
	case 5:
		_, ok := v.(Binary)
		return ok
	case 7:
		_, ok := v.(ObjectID)
		return ok
	case 8:
		_, ok := v.(bool)
		return ok
	case 9:
		_, ok := v.(time.Time)
		return ok
	case 10:
		return v == nil
	case 11:
		_, ok := v.(Regex)
		return ok
	case 16:
		_, ok := v.(int32)
		return ok
	case 17:
		_, ok := v.(Timestamp)
		return ok
	case 18:
		_, ok := v.(int64)
		return ok
	case 19:
		_, ok := v.(Decimal128)
		return ok
	case -1:
		_, ok := v.(MinKey)
		return ok
	case 127:
		_, ok := v.(MaxKey)
		return ok
	}
	return false
}

func toBoolValue(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case int32:
		return x != 0
	case int64:
		return x != 0
	case float64:
		return x != 0
	default:
		return false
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

// --- Update Engine ---

// UpdateOptions provides query context for positional array operators ($, $[], $[<identifier>]).
type UpdateOptions struct {
	Filter       Doc
	ArrayFilters []Doc
	IsUpsert     bool
}

// ApplyUpdate applies an update document (either replacement or update operators) to doc.
// Returns the resulting document, whether it changed, and any error.
func ApplyUpdate(orig Doc, update Doc, isUpsert bool) (Doc, bool, error) {
	return ApplyUpdateWithOptions(orig, update, UpdateOptions{IsUpsert: isUpsert})
}

// ApplyUpdateWithOptions applies an update document with filter and arrayFilters support.
func ApplyUpdateWithOptions(orig Doc, update Doc, opts UpdateOptions) (Doc, bool, error) {
	if len(update) == 0 {
		return orig.Clone(), false, nil
	}

	if !isOperatorDoc(update) {
		// Full replacement document (preserving _id if present in orig and missing in replacement)
		out := update.Clone()
		if origID, hasOrigID := orig.Get("_id"); hasOrigID {
			if newID, hasNewID := out.Get("_id"); hasNewID {
				if !EqualBSON(origID, newID) {
					return nil, false, fmt.Errorf("performing an update on the path '_id' would modify the immutable field '_id'")
				}
			} else {
				// Prepend _id to keep conventional order
				out = append(Doc{{Key: "_id", Value: CloneValue(origID)}}, out...)
			}
		}
		changed := !EqualBSON(orig, out)
		return out, changed, nil
	}

	out := orig.Clone()
	origID, hasOrigID := orig.Get("_id")

	for _, op := range update {
		switch op.Key {
		case "$set":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$set requires a document")
			}
			for _, f := range fields {
				if f.Key == "_id" && hasOrigID && !EqualBSON(origID, f.Value) {
					return nil, false, fmt.Errorf("cannot modify immutable field '_id'")
				}
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					setPath(&out, p, CloneValue(f.Value))
				}
			}

		case "$setOnInsert":
			if !opts.IsUpsert {
				continue
			}
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$setOnInsert requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					setPath(&out, p, CloneValue(f.Value))
				}
			}

		case "$unset":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$unset requires a document")
			}
			for _, f := range fields {
				if f.Key == "_id" {
					continue
				}
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					unsetPath(&out, p)
				}
			}

		case "$inc":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$inc requires a document")
			}
			for _, f := range fields {
				deltaF, ok := asFloat64(f.Value)
				if !ok {
					return nil, false, fmt.Errorf("$inc value for %q must be numeric", f.Key)
				}
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists {
						setPath(&out, p, f.Value)
						continue
					}
					nextVal, err := addNumbers(cur, f.Value, deltaF)
					if err != nil {
						return nil, false, fmt.Errorf("$inc on %q: %w", p, err)
					}
					setPath(&out, p, nextVal)
				}
			}

		case "$mul":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$mul requires a document")
			}
			for _, f := range fields {
				factorF, ok := asFloat64(f.Value)
				if !ok {
					return nil, false, fmt.Errorf("$mul value for %q must be numeric", f.Key)
				}
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists {
						switch f.Value.(type) {
						case int32:
							setPath(&out, p, int32(0))
						case int64:
							setPath(&out, p, int64(0))
						default:
							setPath(&out, p, float64(0))
						}
						continue
					}
					nextVal, err := mulNumbers(cur, f.Value, factorF)
					if err != nil {
						return nil, false, fmt.Errorf("$mul on %q: %w", p, err)
					}
					setPath(&out, p, nextVal)
				}
			}

		case "$min":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$min requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists || CompareBSON(f.Value, cur) < 0 {
						setPath(&out, p, CloneValue(f.Value))
					}
				}
			}

		case "$max":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$max requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists || CompareBSON(f.Value, cur) > 0 {
						setPath(&out, p, CloneValue(f.Value))
					}
				}
			}

		case "$rename":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$rename requires a document")
			}
			for _, f := range fields {
				newKey, ok := f.Value.(string)
				if !ok || newKey == "" {
					return nil, false, fmt.Errorf("$rename target must be non-empty string")
				}
				if f.Key == "_id" || newKey == "_id" {
					return nil, false, fmt.Errorf("cannot rename '_id'")
				}
				_, exists, cur := extractFieldValues(out, f.Key)
				if exists {
					unsetPath(&out, f.Key)
					setPath(&out, newKey, CloneValue(cur))
				}
			}

		case "$push":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$push requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					var arr []any
					if exists {
						var isArr bool
						arr, isArr = cur.([]any)
						if !isArr {
							return nil, false, fmt.Errorf("field %q is not an array", p)
						}
						arr = CloneValue(arr).([]any)
					}
					if modDoc, isDoc := f.Value.(Doc); isDoc && modDoc.Has("$each") {
						eachVal, _ := modDoc.Get("$each")
						eachArr, ok := eachVal.([]any)
						if !ok {
							return nil, false, fmt.Errorf("$each requires an array")
						}
						pos := len(arr)
						if pv, hasPos := modDoc.Get("$position"); hasPos {
							if pi, ok := asInt64(pv); ok {
								if pi < 0 {
									pos = 0
								} else if int(pi) < pos {
									pos = int(pi)
								}
							}
						}
						inserted := make([]any, len(eachArr))
						for i, item := range eachArr {
							inserted[i] = CloneValue(item)
						}
						next := make([]any, 0, len(arr)+len(inserted))
						next = append(next, arr[:pos]...)
						next = append(next, inserted...)
						next = append(next, arr[pos:]...)
						arr = next

						if sortSpec, hasSort := modDoc.Get("$sort"); hasSort {
							sortArrayValues(arr, sortSpec)
						}
						if sliceVal, hasSlice := modDoc.Get("$slice"); hasSlice {
							if s, ok := asInt64(sliceVal); ok {
								arr = sliceArray(arr, int(s))
							}
						}
					} else {
						arr = append(arr, CloneValue(f.Value))
					}
					setPath(&out, p, arr)
				}
			}

		case "$addToSet":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$addToSet requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					var arr []any
					if exists {
						var isArr bool
						arr, isArr = cur.([]any)
						if !isArr {
							return nil, false, fmt.Errorf("field %q is not an array", p)
						}
						arr = CloneValue(arr).([]any)
					}
					var toAdd []any
					if modDoc, isDoc := f.Value.(Doc); isDoc && modDoc.Has("$each") {
						eachVal, _ := modDoc.Get("$each")
						eachArr, ok := eachVal.([]any)
						if !ok {
							return nil, false, fmt.Errorf("$each requires an array")
						}
						toAdd = eachArr
					} else {
						toAdd = []any{f.Value}
					}
					for _, cand := range toAdd {
						found := false
						for _, existing := range arr {
							if EqualBSON(existing, cand) {
								found = true
								break
							}
						}
						if !found {
							arr = append(arr, CloneValue(cand))
						}
					}
					setPath(&out, p, arr)
				}
			}

		case "$pull":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$pull requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists {
						continue
					}
					arr, isArr := cur.([]any)
					if !isArr {
						return nil, false, fmt.Errorf("cannot apply $pull to non-array field %q", p)
					}
					var kept []any
					condDoc, isCondDoc := f.Value.(Doc)
					for _, item := range arr {
						remove := false
						if isCondDoc {
							if isOperatorDoc(condDoc) {
								m, err := matchOperators([]any{item}, true, item, condDoc)
								if err != nil {
									return nil, false, err
								}
								remove = m
							} else if itemDoc, ok := item.(Doc); ok {
								m, err := MatchFilter(itemDoc, condDoc)
								if err != nil {
									return nil, false, err
								}
								remove = m
							} else {
								remove = EqualBSON(item, f.Value)
							}
						} else {
							remove = EqualBSON(item, f.Value)
						}
						if !remove {
							kept = append(kept, CloneValue(item))
						}
					}
					if kept == nil {
						kept = []any{}
					}
					setPath(&out, p, kept)
				}
			}

		case "$pullAll":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$pullAll requires a document")
			}
			for _, f := range fields {
				removeVals, ok := f.Value.([]any)
				if !ok {
					return nil, false, fmt.Errorf("$pullAll requires an array for %q", f.Key)
				}
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists {
						continue
					}
					arr, isArr := cur.([]any)
					if !isArr {
						return nil, false, fmt.Errorf("cannot apply $pullAll to non-array field %q", p)
					}
					kept := make([]any, 0, len(arr))
					for _, item := range arr {
						remove := false
						for _, rv := range removeVals {
							if EqualBSON(item, rv) {
								remove = true
								break
							}
						}
						if !remove {
							kept = append(kept, CloneValue(item))
						}
					}
					setPath(&out, p, kept)
				}
			}

		case "$pop":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$pop requires a document")
			}
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					_, exists, cur := extractFieldValues(out, p)
					if !exists {
						continue
					}
					arr, isArr := cur.([]any)
					if !isArr || len(arr) == 0 {
						continue
					}
					dir, _ := asInt64(f.Value)
					if dir < 0 {
						setPath(&out, p, CloneValue(arr[1:]))
					} else {
						setPath(&out, p, CloneValue(arr[:len(arr)-1]))
					}
				}
			}

		case "$currentDate":
			fields, ok := op.Value.(Doc)
			if !ok {
				return nil, false, fmt.Errorf("$currentDate requires a document")
			}
			now := time.Now().UTC()
			for _, f := range fields {
				paths, err := expandUpdatePaths(orig, f.Key, opts)
				if err != nil {
					return nil, false, err
				}
				for _, p := range paths {
					if td, ok := f.Value.(Doc); ok && td.String("$type", "") == "timestamp" {
						setPath(&out, p, Timestamp{T: uint32(now.Unix()), I: 1})
					} else {
						setPath(&out, p, now)
					}
				}
			}

		default:
			return nil, false, fmt.Errorf("unknown update operator %q", op.Key)
		}
	}

	changed := !EqualBSON(orig, out)
	return out, changed, nil
}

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
