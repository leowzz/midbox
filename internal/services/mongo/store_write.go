package mongo

import "fmt"

func (s *Store) insertOneLocked(dbName, collName string, raw Doc, logWAL bool) error {
	coll := s.ensureCollectionLocked(dbName, collName)
	doc := raw.Clone()

	idVal, hasID := doc.Get("_id")
	if !hasID {
		idVal = NewObjectID()
		doc = append(Doc{{Key: "_id", Value: idVal}}, doc...)
	}

	idKey := canonicalKey(idVal)
	if _, exists := coll.byID[idKey]; exists {
		return duplicateKeyErr(dbName, collName, "_id_", idVal)
	}

	for _, name := range coll.idxOrder {
		if err := coll.indexes[name].checkUnique(doc, nil, dbName, collName); err != nil {
			return err
		}
	}

	rec := &record{
		idKey: idKey,
		doc:   doc,
		size:  estimateDocSize(doc),
	}
	coll.byID[idKey] = rec
	coll.linkTail(rec)
	for _, name := range coll.idxOrder {
		coll.indexes[name].add(rec)
	}

	if logWAL && s.wal != nil {
		if err := s.wal.Append(walOpInsert, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "doc", Value: doc},
		}); err != nil {
			for _, name := range coll.idxOrder {
				coll.indexes[name].remove(rec)
			}
			delete(coll.byID, idKey)
			coll.unlink(rec)
			return err
		}
	}
	return nil
}

func (s *Store) replaceOneLocked(dbName, collName string, doc Doc, logWAL bool) error {
	coll := s.ensureCollectionLocked(dbName, collName)
	idVal, hasID := doc.Get("_id")
	if !hasID {
		return s.insertOneLocked(dbName, collName, doc, logWAL)
	}
	idKey := canonicalKey(idVal)
	rec, exists := coll.byID[idKey]
	if !exists {
		return s.insertOneLocked(dbName, collName, doc, logWAL)
	}
	return s.updateRecordLocked(dbName, collName, coll, rec, doc.Clone(), logWAL)
}

func (s *Store) updateRecordLocked(dbName, collName string, coll *Collection, rec *record, nextDoc Doc, logWAL bool) error {
	for _, name := range coll.idxOrder {
		if err := coll.indexes[name].checkUnique(nextDoc, rec, dbName, collName); err != nil {
			return err
		}
	}
	for _, name := range coll.idxOrder {
		coll.indexes[name].remove(rec)
	}
	oldDoc := rec.doc
	oldSize := rec.size
	rec.doc = nextDoc
	rec.size = estimateDocSize(nextDoc)
	coll.dataBytes += int64(rec.size - oldSize)
	for _, name := range coll.idxOrder {
		coll.indexes[name].add(rec)
	}
	if logWAL && s.wal != nil {
		if err := s.wal.Append(walOpReplace, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "doc", Value: nextDoc},
		}); err != nil {
			for _, name := range coll.idxOrder {
				coll.indexes[name].remove(rec)
			}
			coll.dataBytes -= int64(rec.size - oldSize)
			rec.doc = oldDoc
			rec.size = oldSize
			for _, name := range coll.idxOrder {
				coll.indexes[name].add(rec)
			}
			return err
		}
	}
	return nil
}

func (s *Store) deleteByIDLocked(dbName, collName string, idVal any, logWAL bool) bool {
	db, ok := s.dbs[dbName]
	if !ok {
		return false
	}
	coll, ok := db.colls[collName]
	if !ok {
		return false
	}
	idKey := canonicalKey(idVal)
	rec, exists := coll.byID[idKey]
	if !exists {
		return false
	}
	for _, name := range coll.idxOrder {
		coll.indexes[name].remove(rec)
	}
	delete(coll.byID, idKey)
	coll.unlink(rec)
	if logWAL && s.wal != nil {
		_ = s.wal.Append(walOpDelete, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "id", Value: idVal},
		})
	}
	return true
}

// InsertBatch inserts documents, honoring ordered semantics, returning inserted count and any write errors.
type WriteError struct {
	Index   int32
	Code    int32
	Message string
}

func (s *Store) InsertBatch(dbName, collName string, docs []Doc, ordered bool) (int, []WriteError) {
	s.mu.Lock()
	existed := s.collectionExistsLocked(dbName, collName)
	inserted := 0
	var writeErrs []WriteError
	for i, doc := range docs {
		if err := s.insertOneLocked(dbName, collName, doc, true); err != nil {
			code := int32(1)
			if me, ok := err.(*MongoError); ok {
				code = me.Code
			}
			writeErrs = append(writeErrs, WriteError{
				Index:   int32(i),
				Code:    code,
				Message: err.Error(),
			})
			if ordered {
				break
			}
			continue
		}
		inserted++
	}
	createdColl := !existed && s.collectionExistsLocked(dbName, collName)
	s.mu.Unlock()
	if createdColl {
		s.logger.Info("collection.created", fmt.Sprintf("created collection %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
		})
	}
	return inserted, writeErrs
}

// InsertOne inserts a single document and returns the stored copy (with generated _id if absent).
func (s *Store) InsertOne(dbName, collName string, raw Doc) (Doc, error) {
	s.mu.Lock()
	existed := s.collectionExistsLocked(dbName, collName)
	doc := raw.Clone()
	if !doc.Has("_id") {
		doc = append(Doc{{Key: "_id", Value: NewObjectID()}}, doc...)
	}
	err := s.insertOneLocked(dbName, collName, doc, true)
	createdColl := !existed && s.collectionExistsLocked(dbName, collName)
	s.mu.Unlock()
	if createdColl {
		s.logger.Info("collection.created", fmt.Sprintf("created collection %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
		})
	}
	if err != nil {
		return nil, err
	}
	return doc, nil
}

type UpdateSpec struct {
	Filter         Doc
	Update         Doc
	UpdatePipeline []any
	ArrayFilters   []Doc
	Upsert         bool
	Multi          bool
}

func applyUpdateOrPipeline(orig Doc, filter Doc, update Doc, pipeline []any, arrayFilters []Doc, isUpsert bool) (Doc, bool, error) {
	if len(pipeline) > 0 {
		res, err := RunPipeline([]Doc{orig}, pipeline, nil)
		if err != nil {
			return nil, false, err
		}
		var out Doc
		if len(res) > 0 {
			out = res[0]
		}
		if origID, hasOrigID := orig.Get("_id"); hasOrigID {
			if newID, hasNewID := out.Get("_id"); hasNewID {
				if !EqualBSON(origID, newID) {
					return nil, false, fmt.Errorf("performing an update on the path '_id' would modify the immutable field '_id'")
				}
			} else {
				out = append(Doc{{Key: "_id", Value: CloneValue(origID)}}, out...)
			}
		}
		return out, !EqualBSON(orig, out), nil
	}
	return ApplyUpdateWithOptions(orig, update, UpdateOptions{
		Filter:       filter,
		ArrayFilters: arrayFilters,
		IsUpsert:     isUpsert,
	})
}

type UpsertedItem struct {
	Index int32
	ID    any
}

type UpdateResult struct {
	Matched  int64
	Modified int64
	Upserted []UpsertedItem
}

func (s *Store) UpdateOneSpec(dbName, collName string, spec UpdateSpec, idx int32) (UpdateResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var res UpdateResult
	db, hasDB := s.dbs[dbName]
	var coll *Collection
	if hasDB {
		coll = db.colls[collName]
	}

	var targets []*record
	if coll != nil {
		for _, rec := range coll.selectCandidates(spec.Filter) {
			m, err := MatchFilter(rec.doc, spec.Filter)
			if err != nil {
				return res, err
			}
			if m {
				targets = append(targets, rec)
				if !spec.Multi {
					break
				}
			}
		}
	}

	if len(targets) == 0 {
		if !spec.Upsert {
			return res, nil
		}
		base := buildUpsertBase(spec.Filter)
		nextDoc, _, err := applyUpdateOrPipeline(base, spec.Filter, spec.Update, spec.UpdatePipeline, spec.ArrayFilters, true)
		if err != nil {
			return res, err
		}
		if !nextDoc.Has("_id") {
			nextDoc = append(Doc{{Key: "_id", Value: NewObjectID()}}, nextDoc...)
		}
		if err := s.insertOneLocked(dbName, collName, nextDoc, true); err != nil {
			return res, err
		}
		idVal, _ := nextDoc.Get("_id")
		res.Matched = 1
		res.Upserted = []UpsertedItem{{Index: idx, ID: idVal}}
		return res, nil
	}

	for _, rec := range targets {
		nextDoc, changed, err := applyUpdateOrPipeline(rec.doc, spec.Filter, spec.Update, spec.UpdatePipeline, spec.ArrayFilters, false)
		if err != nil {
			return res, err
		}
		res.Matched++
		if changed {
			if err := s.updateRecordLocked(dbName, collName, coll, rec, nextDoc, true); err != nil {
				return res, err
			}
			res.Modified++
		}
	}
	return res, nil
}

type FindAndModifyOptions struct {
	Query          Doc
	Sort           Doc
	Remove         bool
	Update         Doc
	UpdatePipeline []any
	ArrayFilters   []Doc
	ReturnNew      bool
	Projection     Doc
	Upsert         bool
}

type FindAndModifyResult struct {
	Value           Doc
	Found           bool
	UpdatedExisting bool
	UpsertedID      any
}

func (s *Store) FindAndModify(dbName, collName string, opts FindAndModifyOptions) (FindAndModifyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var res FindAndModifyResult
	var coll *Collection
	if db, ok := s.dbs[dbName]; ok {
		coll = db.colls[collName]
	}

	var matched []*record
	if coll != nil {
		for _, rec := range coll.selectCandidates(opts.Query) {
			ok, err := MatchFilter(rec.doc, opts.Query)
			if err != nil {
				return res, err
			}
			if ok {
				matched = append(matched, rec)
			}
		}
	}

	if len(matched) == 0 {
		if opts.Remove || !opts.Upsert {
			return res, nil
		}
		base := buildUpsertBase(opts.Query)
		nextDoc, _, err := applyUpdateOrPipeline(base, opts.Query, opts.Update, opts.UpdatePipeline, opts.ArrayFilters, true)
		if err != nil {
			return res, err
		}
		if !nextDoc.Has("_id") {
			nextDoc = append(Doc{{Key: "_id", Value: NewObjectID()}}, nextDoc...)
		}
		if err := s.insertOneLocked(dbName, collName, nextDoc, true); err != nil {
			return res, err
		}
		res.UpsertedID, _ = nextDoc.Get("_id")
		if opts.ReturnNew {
			val := nextDoc
			if len(opts.Projection) > 0 {
				val, err = ApplyProjection(val, opts.Projection)
				if err != nil {
					return res, err
				}
			}
			res.Value = val
			res.Found = true
		}
		return res, nil
	}

	// Pick first record according to sort
	target := matched[0]
	if len(opts.Sort) > 0 && len(matched) > 1 {
		docs := make([]Doc, len(matched))
		byPtr := make(map[string]*record, len(matched))
		for i, r := range matched {
			docs[i] = r.doc
			byPtr[r.idKey] = r
		}
		SortDocs(docs, opts.Sort)
		if id, ok := docs[0].Get("_id"); ok {
			if r, ok := byPtr[canonicalKey(id)]; ok {
				target = r
			}
		}
	}

	oldDoc := target.doc.Clone()
	res.Found = true

	if opts.Remove {
		idVal, _ := target.doc.Get("_id")
		s.deleteByIDLocked(dbName, collName, idVal, true)
		val := oldDoc
		if len(opts.Projection) > 0 {
			var err error
			val, err = ApplyProjection(val, opts.Projection)
			if err != nil {
				return res, err
			}
		}
		res.Value = val
		return res, nil
	}

	nextDoc, changed, err := applyUpdateOrPipeline(oldDoc, opts.Query, opts.Update, opts.UpdatePipeline, opts.ArrayFilters, false)
	if err != nil {
		return res, err
	}
	res.UpdatedExisting = true
	if changed {
		if err := s.updateRecordLocked(dbName, collName, coll, target, nextDoc, true); err != nil {
			return res, err
		}
	}

	val := oldDoc
	if opts.ReturnNew {
		val = nextDoc
	}
	if len(opts.Projection) > 0 {
		val, err = ApplyProjection(val, opts.Projection)
		if err != nil {
			return res, err
		}
	}
	res.Value = val
	return res, nil
}

// Delete removes documents matching filter. limit==0 means delete all matches; limit==1 deletes at most one.
func (s *Store) Delete(dbName, collName string, filter Doc, limit int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	db, ok := s.dbs[dbName]
	if !ok {
		return 0, nil
	}
	coll, ok := db.colls[collName]
	if !ok {
		return 0, nil
	}

	var toDelete []*record
	for _, rec := range coll.selectCandidates(filter) {
		m, err := MatchFilter(rec.doc, filter)
		if err != nil {
			return 0, err
		}
		if m {
			toDelete = append(toDelete, rec)
			if limit > 0 && int64(len(toDelete)) >= limit {
				break
			}
		}
	}

	var deleted int64
	for _, rec := range toDelete {
		idVal, _ := rec.doc.Get("_id")
		if s.deleteByIDLocked(dbName, collName, idVal, true) {
			deleted++
		}
	}
	return deleted, nil
}
