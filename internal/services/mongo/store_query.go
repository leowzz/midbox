package mongo

import (
	"fmt"
	"strings"
)

// FindOptions configures a Find query.
type FindOptions struct {
	Filter     Doc
	Projection Doc
	Sort       Doc
	Skip       int64
	Limit      int64
}

// Find executes a filtered, sorted, paginated, projected query.
// Returns matching documents (after skip/limit) and total matched count before skip/limit.
func (s *Store) Find(dbName, collName string, opts FindOptions) ([]Doc, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	db, ok := s.dbs[dbName]
	if !ok {
		return []Doc{}, 0, nil
	}
	coll, ok := db.colls[collName]
	if !ok {
		return []Doc{}, 0, nil
	}

	candidates := coll.selectCandidates(opts.Filter)
	matched := make([]Doc, 0, minInt(len(candidates), 64))
	for _, rec := range candidates {
		ok, err := MatchFilter(rec.doc, opts.Filter)
		if err != nil {
			return nil, 0, err
		}
		if ok {
			matched = append(matched, rec.doc)
		}
	}

	total := int64(len(matched))
	if len(opts.Sort) > 0 {
		SortDocs(matched, opts.Sort)
	}

	if opts.Skip > 0 {
		if opts.Skip >= int64(len(matched)) {
			return []Doc{}, total, nil
		}
		matched = matched[opts.Skip:]
	}
	if opts.Limit > 0 && opts.Limit < int64(len(matched)) {
		matched = matched[:opts.Limit]
	}

	out := make([]Doc, len(matched))
	for i, d := range matched {
		if len(opts.Projection) > 0 {
			p, err := ApplyProjection(d, opts.Projection)
			if err != nil {
				return nil, 0, err
			}
			out[i] = p
		} else {
			out[i] = d.Clone()
		}
	}
	return out, total, nil
}

func (s *Store) Count(dbName, collName string, filter Doc, skip, limit int64) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return 0, nil
	}
	coll, ok := db.colls[collName]
	if !ok {
		return 0, nil
	}
	if len(filter) == 0 {
		n := coll.count
		if skip > 0 {
			n -= skip
			if n < 0 {
				n = 0
			}
		}
		if limit > 0 && n > limit {
			n = limit
		}
		return n, nil
	}

	var n int64
	for _, rec := range coll.selectCandidates(filter) {
		m, err := MatchFilter(rec.doc, filter)
		if err != nil {
			return 0, err
		}
		if m {
			n++
		}
	}
	if skip > 0 {
		n -= skip
		if n < 0 {
			n = 0
		}
	}
	if limit > 0 && n > limit {
		n = limit
	}
	return n, nil
}

func (s *Store) Distinct(dbName, collName, key string, filter Doc) ([]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return []any{}, nil
	}
	coll, ok := db.colls[collName]
	if !ok {
		return []any{}, nil
	}

	seen := make(map[string]struct{})
	out := make([]any, 0)
	for _, rec := range coll.selectCandidates(filter) {
		m, err := MatchFilter(rec.doc, filter)
		if err != nil {
			return nil, err
		}
		if !m {
			continue
		}
		vals, exists, _ := extractFieldValues(rec.doc, key)
		if !exists {
			continue
		}
		for _, v := range expandCandidateValues(vals) {
			ck := canonicalKey(v)
			if _, dup := seen[ck]; !dup {
				seen[ck] = struct{}{}
				out = append(out, CloneValue(v))
			}
		}
	}
	return out, nil
}

func (s *Store) Aggregate(dbName, collName string, pipeline []any) ([]Doc, error) {
	isWrite := pipelineHasWriteStage(pipeline)
	if isWrite {
		s.mu.Lock()
		defer s.mu.Unlock()
	} else {
		s.mu.RLock()
		defer s.mu.RUnlock()
	}

	var docs []Doc
	db := s.dbs[dbName]
	if db != nil {
		if coll, ok := db.colls[collName]; ok {
			docs = make([]Doc, 0, coll.count)
			for r := coll.head; r != nil; r = r.next {
				docs = append(docs, r.doc)
			}
		}
	}

	lookup := func(otherColl string) []Doc {
		if db == nil {
			return nil
		}
		c, ok := db.colls[otherColl]
		if !ok {
			return nil
		}
		res := make([]Doc, 0, c.count)
		for r := c.head; r != nil; r = r.next {
			res = append(res, r.doc)
		}
		return res
	}

	var hooks *pipelineWriteHooks
	if isWrite {
		hooks = &pipelineWriteHooks{
			defaultDB: dbName,
			out:       s.execOutLocked,
			merge:     s.execMergeLocked,
		}
	}

	return runPipeline(docs, pipeline, lookup, nil, hooks)
}

func (s *Store) execOutLocked(targetDB, targetColl string, docs []Doc) error {
	if targetDB == "" || targetColl == "" {
		return &MongoError{Code: 73, CodeName: "InvalidNamespace", Message: "invalid $out target namespace"}
	}
	// Build replacement collection atomically before swapping
	nextColl := newCollection(targetColl)
	prepared := make([]Doc, 0, len(docs))
	for _, raw := range docs {
		doc := raw.Clone()
		idVal, hasID := doc.Get("_id")
		if !hasID {
			idVal = NewObjectID()
			doc = append(Doc{{Key: "_id", Value: idVal}}, doc...)
		}
		idKey := canonicalKey(idVal)
		if _, dup := nextColl.byID[idKey]; dup {
			return duplicateKeyErr(targetDB, targetColl, "_id_", idVal)
		}
		rec := &record{
			idKey: idKey,
			doc:   doc,
			size:  estimateDocSize(doc),
		}
		nextColl.byID[idKey] = rec
		nextColl.linkTail(rec)
		prepared = append(prepared, doc)
	}

	db := s.ensureDBLocked(targetDB)
	db.colls[targetColl] = nextColl

	if s.wal != nil {
		if err := s.wal.Append(walOpDropColl, Doc{
			{Key: "db", Value: targetDB},
			{Key: "coll", Value: targetColl},
		}); err != nil {
			return err
		}
		if err := s.wal.Append(walOpCreateColl, Doc{
			{Key: "db", Value: targetDB},
			{Key: "coll", Value: targetColl},
		}); err != nil {
			return err
		}
		for _, doc := range prepared {
			if err := s.wal.Append(walOpInsert, Doc{
				{Key: "db", Value: targetDB},
				{Key: "coll", Value: targetColl},
				{Key: "doc", Value: doc},
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) execMergeLocked(ms mergeSpec, docs []Doc) error {
	if ms.TargetDB == "" || ms.TargetColl == "" {
		return &MongoError{Code: 73, CodeName: "InvalidNamespace", Message: "invalid $merge target namespace"}
	}
	for _, raw := range docs {
		doc := raw.Clone()
		var coll *Collection
		if db, ok := s.dbs[ms.TargetDB]; ok {
			coll = db.colls[ms.TargetColl]
		}

		var matched *record
		if coll != nil {
			if len(ms.On) == 1 && ms.On[0] == "_id" {
				if idVal, hasID := doc.Get("_id"); hasID {
					matched = coll.byID[canonicalKey(idVal)]
				}
			} else {
				onFilter := make(Doc, 0, len(ms.On))
				for _, field := range ms.On {
					_, exists, rv := extractFieldValues(doc, field)
					if exists {
						onFilter = append(onFilter, Elem{Key: field, Value: rv})
					} else {
						onFilter = append(onFilter, Elem{Key: field, Value: nil})
					}
				}
				for _, rec := range coll.selectCandidates(onFilter) {
					ok, err := MatchFilter(rec.doc, onFilter)
					if err != nil {
						return err
					}
					if ok {
						matched = rec
						break
					}
				}
			}
		}

		if matched != nil {
			switch ms.WhenMatched {
			case "keepExisting":
				continue
			case "fail":
				return duplicateKeyErr(ms.TargetDB, ms.TargetColl, strings.Join(ms.On, "_"), doc)
			case "replace":
				origID, hasOrigID := matched.doc.Get("_id")
				if newID, hasNewID := doc.Get("_id"); hasNewID {
					if hasOrigID && !EqualBSON(origID, newID) {
						return &MongoError{Code: 66, CodeName: "ImmutableField", Message: "cannot modify immutable field '_id' during $merge"}
					}
				} else if hasOrigID {
					doc = append(Doc{{Key: "_id", Value: CloneValue(origID)}}, doc...)
				}
				if err := s.updateRecordLocked(ms.TargetDB, ms.TargetColl, coll, matched, doc, true); err != nil {
					return err
				}
			case "merge":
				merged := matched.doc.Clone()
				origID, hasOrigID := matched.doc.Get("_id")
				for _, e := range doc {
					if e.Key == "_id" {
						if hasOrigID && !EqualBSON(origID, e.Value) {
							return &MongoError{Code: 66, CodeName: "ImmutableField", Message: "cannot modify immutable field '_id' during $merge"}
						}
						continue
					}
					merged.Set(e.Key, CloneValue(e.Value))
				}
				if err := s.updateRecordLocked(ms.TargetDB, ms.TargetColl, coll, matched, merged, true); err != nil {
					return err
				}
			}
			continue
		}

		// Not matched
		switch ms.WhenNotMatched {
		case "discard":
			continue
		case "fail":
			return &MongoError{
				Code:     13113,
				CodeName: "MergeStageNoMatchingDocument",
				Message:  fmt.Sprintf("$merge failed to find matching document in %s.%s", ms.TargetDB, ms.TargetColl),
			}
		case "insert":
			if err := s.insertOneLocked(ms.TargetDB, ms.TargetColl, doc, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// ExplainFilter inspects the scan plan (IXSCAN vs COLLSCAN) for filter against dbName.collName.
func (s *Store) ExplainFilter(dbName, collName string, filter Doc) QueryPlan {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return QueryPlan{Stage: "COLLSCAN"}
	}
	coll, ok := db.colls[collName]
	if !ok {
		return QueryPlan{Stage: "COLLSCAN"}
	}
	_, plan := coll.selectCandidatesWithPlan(filter)
	return plan
}
