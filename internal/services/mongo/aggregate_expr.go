package mongo

import (
	"fmt"
	"math"
	"strings"
)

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
