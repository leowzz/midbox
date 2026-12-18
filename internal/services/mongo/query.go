package mongo

import (
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
)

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
