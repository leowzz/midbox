package mongo

import (
	"fmt"
	"time"
)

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
