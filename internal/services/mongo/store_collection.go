package mongo

import (
	"fmt"
	"strings"
)

// MongoError carries a structured MongoDB error code and codeName.
type MongoError struct {
	Code     int32
	CodeName string
	Message  string
}

func (e *MongoError) Error() string {
	return e.Message
}

func duplicateKeyErr(db, coll, idxName string, keyVal any) *MongoError {
	return &MongoError{
		Code:     11000,
		CodeName: "DuplicateKey",
		Message:  fmt.Sprintf("E11000 duplicate key error collection: %s.%s index: %s dup key: %v", db, coll, idxName, ValueToExtJSON(keyVal)),
	}
}

// record is a single stored document linked in insertion order.
type record struct {
	idKey string
	doc   Doc
	size  int
	prev  *record
	next  *record
}

// IndexDef describes an index on a collection.
type IndexDef struct {
	Name               string
	Key                Doc
	Unique             bool
	ExpireAfterSeconds *int64 // nil means non-TTL; >= 0 enables TTL expiration
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// secondaryIndex maintains an O(1) equality hash index for single or compound keys.
type secondaryIndex struct {
	def     IndexDef
	fields  []string
	entries map[string]map[*record]struct{}
}

func newSecondaryIndex(def IndexDef) *secondaryIndex {
	fields := make([]string, len(def.Key))
	for i, e := range def.Key {
		fields[i] = e.Key
	}
	return &secondaryIndex{
		def:     def,
		fields:  fields,
		entries: make(map[string]map[*record]struct{}),
	}
}

// fieldIndexKeys extracts all deduplicated canonical keys for a single indexed field.
// For array fields, both the whole array value and every individual element are indexed
// so exact array equality ({tags: ["a", "b"]}) and element membership ({tags: "a"}) both hit O(1).
func fieldIndexKeys(doc Doc, path string) []string {
	vals, exists, raw := extractFieldValues(doc, path)
	if !exists {
		return []string{canonicalKey(nil)}
	}
	seen := make(map[string]struct{}, len(vals)+1)
	out := make([]string, 0, len(vals)+1)
	add := func(v any) {
		k := canonicalKey(v)
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, k)
		}
	}
	if _, isArr := raw.([]any); isArr {
		add(raw)
	}
	expanded := expandCandidateValues(vals)
	for _, v := range expanded {
		add(v)
	}
	if len(out) == 0 {
		out = append(out, canonicalKey(nil))
	}
	return out
}

// indexKeysForDoc extracts composite index keys for a document (supporting single & compound multikey).
func (idx *secondaryIndex) keysForDoc(doc Doc) []string {
	if len(idx.fields) == 1 {
		return fieldIndexKeys(doc, idx.fields[0])
	}

	// Compound index: cartesian product of per-field keys separated by \x1f.
	combos := []string{""}
	for i, f := range idx.fields {
		fKeys := fieldIndexKeys(doc, f)
		next := make([]string, 0, len(combos)*len(fKeys))
		for _, prefix := range combos {
			for _, fk := range fKeys {
				if i == 0 {
					next = append(next, fk)
				} else {
					next = append(next, prefix+"\x1f"+fk)
				}
			}
		}
		combos = next
	}
	return combos
}

func (idx *secondaryIndex) checkUnique(doc Doc, exclude *record, db, coll string) error {
	if !idx.def.Unique {
		return nil
	}
	for _, k := range idx.keysForDoc(doc) {
		if set, ok := idx.entries[k]; ok {
			for r := range set {
				if r != exclude {
					return duplicateKeyErr(db, coll, idx.def.Name, doc)
				}
			}
		}
	}
	return nil
}

func (idx *secondaryIndex) add(r *record) {
	for _, k := range idx.keysForDoc(r.doc) {
		set, ok := idx.entries[k]
		if !ok {
			set = make(map[*record]struct{}, 1)
			idx.entries[k] = set
		}
		set[r] = struct{}{}
	}
}

func (idx *secondaryIndex) remove(r *record) {
	for _, k := range idx.keysForDoc(r.doc) {
		if set, ok := idx.entries[k]; ok {
			delete(set, r)
			if len(set) == 0 {
				delete(idx.entries, k)
			}
		}
	}
}

// Collection stores documents with an O(1) _id index and optional secondary indexes.
type Collection struct {
	name      string
	byID      map[string]*record
	head      *record
	tail      *record
	count     int64
	dataBytes int64
	indexes   map[string]*secondaryIndex // excludes built-in _id_
	idxOrder  []string
}

func newCollection(name string) *Collection {
	return &Collection{
		name:    name,
		byID:    make(map[string]*record),
		indexes: make(map[string]*secondaryIndex),
	}
}

func (c *Collection) linkTail(r *record) {
	r.prev = c.tail
	r.next = nil
	if c.tail != nil {
		c.tail.next = r
	} else {
		c.head = r
	}
	c.tail = r
	c.count++
	c.dataBytes += int64(r.size)
}

func (c *Collection) unlink(r *record) {
	if r.prev != nil {
		r.prev.next = r.next
	} else {
		c.head = r.next
	}
	if r.next != nil {
		r.next.prev = r.prev
	} else {
		c.tail = r.prev
	}
	r.prev = nil
	r.next = nil
	c.count--
	c.dataBytes -= int64(r.size)
}

func estimateDocSize(doc Doc) int {
	return BSONSize(doc)
}

func inListHasRegexOrArray(arr []any) bool {
	for _, item := range arr {
		switch item.(type) {
		case Regex, []any:
			return true
		}
	}
	return false
}

// QueryPlan summarizes whether a filter used an index (IXSCAN) or full scan (COLLSCAN).
type QueryPlan struct {
	Stage        string // "IXSCAN" or "COLLSCAN"
	IndexName    string
	KeyPattern   Doc
	IsUnique     bool
	KeysExamined int64
	DocsExamined int64
}

// selectCandidates uses _id or a matching secondary index to narrow candidates in O(1)/O(k).
func (c *Collection) selectCandidates(filter Doc) []*record {
	cands, _ := c.selectCandidatesWithPlan(filter)
	return cands
}

// selectCandidatesWithPlan narrows candidates and reports the chosen scan plan.
func (c *Collection) selectCandidatesWithPlan(filter Doc) ([]*record, QueryPlan) {
	if len(filter) == 0 {
		all := c.allRecords()
		return all, QueryPlan{
			Stage:        "COLLSCAN",
			DocsExamined: int64(len(all)),
		}
	}

	idPlan := func(recs []*record) QueryPlan {
		return QueryPlan{
			Stage:        "IXSCAN",
			IndexName:    "_id_",
			KeyPattern:   Doc{{Key: "_id", Value: int32(1)}},
			IsUnique:     true,
			KeysExamined: int64(len(recs)),
			DocsExamined: int64(len(recs)),
		}
	}
	idxPlan := func(idx *secondaryIndex, recs []*record) QueryPlan {
		return QueryPlan{
			Stage:        "IXSCAN",
			IndexName:    idx.def.Name,
			KeyPattern:   idx.def.Key.Clone(),
			IsUnique:     idx.def.Unique,
			KeysExamined: int64(len(recs)),
			DocsExamined: int64(len(recs)),
		}
	}

	// Fast path 1: direct _id lookup or _id $eq / $in
	if idCond, ok := filter.Get("_id"); ok {
		if idDoc, isDoc := idCond.(Doc); isDoc && isOperatorDoc(idDoc) {
			if eqVal, hasEq := idDoc.Get("$eq"); hasEq {
				if r, found := c.byID[canonicalKey(eqVal)]; found {
					recs := []*record{r}
					return recs, idPlan(recs)
				}
				return nil, idPlan(nil)
			}
			if inVal, hasIn := idDoc.Get("$in"); hasIn {
				if arr, ok := inVal.([]any); ok && !inListHasRegexOrArray(arr) {
					out := make([]*record, 0, len(arr))
					seen := make(map[*record]struct{}, len(arr))
					for _, cand := range arr {
						if r, found := c.byID[canonicalKey(cand)]; found {
							if _, dup := seen[r]; !dup {
								seen[r] = struct{}{}
								out = append(out, r)
							}
						}
					}
					return out, idPlan(out)
				}
			}
		} else if _, isRx := idCond.(Regex); !isRx {
			if r, found := c.byID[canonicalKey(idCond)]; found {
				recs := []*record{r}
				return recs, idPlan(recs)
			}
			return nil, idPlan(nil)
		}
	}

	// Fast path 2: matching secondary index (single or compound equality, or single-field $in)
	for _, name := range c.idxOrder {
		idx := c.indexes[name]
		if len(idx.fields) == 1 {
			cond, ok := filter.Get(idx.fields[0])
			if !ok {
				continue
			}
			if condDoc, isDoc := cond.(Doc); isDoc && isOperatorDoc(condDoc) {
				if eqVal, hasEq := condDoc.Get("$eq"); hasEq {
					recs := mapRecordsToSlice(idx.entries[canonicalKey(eqVal)])
					return recs, idxPlan(idx, recs)
				}
				if inVal, hasIn := condDoc.Get("$in"); hasIn {
					if arr, ok := inVal.([]any); ok && !inListHasRegexOrArray(arr) {
						seen := make(map[*record]struct{})
						var out []*record
						for _, cand := range arr {
							for r := range idx.entries[canonicalKey(cand)] {
								if _, dup := seen[r]; !dup {
									seen[r] = struct{}{}
									out = append(out, r)
								}
							}
						}
						return out, idxPlan(idx, out)
					}
				}
				continue
			}
			if _, isRx := cond.(Regex); isRx {
				continue
			}
			recs := mapRecordsToSlice(idx.entries[canonicalKey(cond)])
			return recs, idxPlan(idx, recs)
		}

		// Compound index: check if all fields have direct equality or $eq in filter
		var sb strings.Builder
		allEq := true
		for i, f := range idx.fields {
			cond, ok := filter.Get(f)
			if !ok {
				allEq = false
				break
			}
			val := cond
			if condDoc, isDoc := cond.(Doc); isDoc && isOperatorDoc(condDoc) {
				eqVal, hasEq := condDoc.Get("$eq")
				if !hasEq {
					allEq = false
					break
				}
				val = eqVal
			} else if _, isRx := cond.(Regex); isRx {
				allEq = false
				break
			}
			if i > 0 {
				sb.WriteByte('\x1f')
			}
			writeCanonicalKey(&sb, val)
		}
		if allEq {
			recs := mapRecordsToSlice(idx.entries[sb.String()])
			return recs, idxPlan(idx, recs)
		}
	}

	all := c.allRecords()
	return all, QueryPlan{
		Stage:        "COLLSCAN",
		DocsExamined: int64(len(all)),
	}
}

func mapRecordsToSlice(set map[*record]struct{}) []*record {
	if len(set) == 0 {
		return nil
	}
	out := make([]*record, 0, len(set))
	for r := range set {
		out = append(out, r)
	}
	return out
}

func (c *Collection) allRecords() []*record {
	if c.count == 0 {
		return nil
	}
	out := make([]*record, 0, c.count)
	for r := c.head; r != nil; r = r.next {
		out = append(out, r)
	}
	return out
}

func (c *Collection) listIndexDefs() []IndexDef {
	defs := make([]IndexDef, 0, 1+len(c.idxOrder))
	defs = append(defs, IndexDef{
		Name:   "_id_",
		Key:    Doc{{Key: "_id", Value: int32(1)}},
		Unique: true,
	})
	for _, name := range c.idxOrder {
		d := c.indexes[name].def
		defs = append(defs, IndexDef{
			Name:               d.Name,
			Key:                d.Key.Clone(),
			Unique:             d.Unique,
			ExpireAfterSeconds: cloneInt64Ptr(d.ExpireAfterSeconds),
		})
	}
	return defs
}

// Database holds named collections.
type Database struct {
	name  string
	colls map[string]*Collection
}

func newDatabase(name string) *Database {
	return &Database{
		name:  name,
		colls: make(map[string]*Collection),
	}
}
