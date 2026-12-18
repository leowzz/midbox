package mongo

import "fmt"

func (s *Service) cmdInsert(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("insert", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	rawDocs, ok := req.Array("documents")
	if !ok {
		return cmdError(2, "BadValue", "insert requires documents array"), false
	}
	docs := make([]Doc, 0, len(rawDocs))
	for _, raw := range rawDocs {
		d, ok := raw.(Doc)
		if !ok {
			return cmdError(2, "BadValue", "document must be a BSON object"), false
		}
		docs = append(docs, d)
	}
	ordered := req.Bool("ordered", true)
	n, writeErrs := store.InsertBatch(dbName, collName, docs, ordered)
	res := Doc{
		{Key: "n", Value: int32(n)},
		{Key: "ok", Value: float64(1)},
	}
	if len(writeErrs) > 0 {
		weArr := make([]any, len(writeErrs))
		for i, we := range writeErrs {
			weArr[i] = Doc{
				{Key: "index", Value: we.Index},
				{Key: "code", Value: we.Code},
				{Key: "errmsg", Value: we.Message},
			}
		}
		res = append(res, Elem{Key: "writeErrors", Value: weArr})
	}
	return res, true
}

func (s *Service) cmdFind(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("find", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	filter, _ := req.SubDoc("filter")
	proj, _ := req.SubDoc("projection")
	sortSpec, _ := req.SubDoc("sort")
	skip := req.Int64("skip", 0)
	limit := req.Int64("limit", 0)
	singleBatch := req.Bool("singleBatch", false)

	// Per MongoDB spec, negative limit means abs(limit) in a single batch (close cursor).
	if limit < 0 {
		limit = -limit
		singleBatch = true
	}

	batchSize := -1 // omitted -> server default (101)
	if req.Has("batchSize") {
		batchSize = int(req.Int64("batchSize", 0))
		if batchSize < 0 {
			return cmdError(2, "BadValue", "batchSize cannot be negative"), false
		}
	}

	docs, _, err := store.Find(dbName, collName, FindOptions{
		Filter:     filter,
		Projection: proj,
		Sort:       sortSpec,
		Skip:       skip,
		Limit:      limit,
	})
	if err != nil {
		return errToCmdDoc(err), false
	}

	ns := dbName + "." + collName
	firstDocs, cursorID := store.cursors.Create(ns, docs, batchSize, singleBatch)
	firstBatch := make([]any, len(firstDocs))
	for i, d := range firstDocs {
		firstBatch[i] = d
	}

	return Doc{
		{Key: "cursor", Value: Doc{
			{Key: "firstBatch", Value: firstBatch},
			{Key: "id", Value: cursorID},
			{Key: "ns", Value: ns},
		}},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdGetMore(store *Store, req Doc) (Doc, bool) {
	cursorID := req.Int64("getMore", 0)
	batchSize := int(req.Int64("batchSize", 101))
	docs, ns, remID, ok := store.cursors.GetMore(cursorID, batchSize)
	if !ok {
		return cmdError(43, "CursorNotFound", fmt.Sprintf("cursor id %d not found", cursorID)), false
	}
	nextBatch := make([]any, len(docs))
	for i, d := range docs {
		nextBatch[i] = d
	}
	return Doc{
		{Key: "cursor", Value: Doc{
			{Key: "nextBatch", Value: nextBatch},
			{Key: "id", Value: remID},
			{Key: "ns", Value: ns},
		}},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdKillCursors(store *Store, req Doc) Doc {
	rawIDs, _ := req.Array("cursors")
	ids := make([]int64, 0, len(rawIDs))
	for _, raw := range rawIDs {
		if id, ok := asInt64(raw); ok {
			ids = append(ids, id)
		}
	}
	killed, notFound := store.cursors.Kill(ids)
	toAny := func(src []int64) []any {
		out := make([]any, len(src))
		for i, v := range src {
			out[i] = v
		}
		return out
	}
	return Doc{
		{Key: "cursorsKilled", Value: toAny(killed)},
		{Key: "cursorsNotFound", Value: toAny(notFound)},
		{Key: "cursorsAlive", Value: []any{}},
		{Key: "cursorsUnknown", Value: []any{}},
		{Key: "ok", Value: float64(1)},
	}
}

func parseUpdatePayload(raw any) (Doc, []any, error) {
	switch v := raw.(type) {
	case Doc:
		return v, nil, nil
	case []any:
		if len(v) == 0 {
			return nil, nil, fmt.Errorf("update pipeline cannot be empty")
		}
		return nil, v, nil
	default:
		return nil, nil, fmt.Errorf("update specification must be a document or aggregation pipeline array")
	}
}

func parseArrayFilters(d Doc) ([]Doc, error) {
	rawAF, ok := d.Array("arrayFilters")
	if !ok || len(rawAF) == 0 {
		return nil, nil
	}
	filters := make([]Doc, 0, len(rawAF))
	for _, item := range rawAF {
		afDoc, ok := item.(Doc)
		if !ok {
			return nil, fmt.Errorf("arrayFilters elements must be documents")
		}
		filters = append(filters, afDoc)
	}
	return filters, nil
}

func (s *Service) cmdUpdate(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("update", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	rawUpdates, ok := req.Array("updates")
	if !ok {
		return cmdError(2, "BadValue", "update requires updates array"), false
	}
	ordered := req.Bool("ordered", true)

	var totalMatched, totalModified int64
	var upserted []any
	var writeErrs []any

	for i, raw := range rawUpdates {
		uDoc, ok := raw.(Doc)
		if !ok {
			return cmdError(2, "BadValue", "update spec must be a document"), false
		}
		q, _ := uDoc.SubDoc("q")
		uVal, hasU := uDoc.Get("u")
		if !hasU {
			return cmdError(2, "BadValue", "update spec missing required field 'u'"), false
		}
		uObj, uPipe, err := parseUpdatePayload(uVal)
		if err != nil {
			return cmdError(2, "BadValue", err.Error()), false
		}
		arrayFilters, err := parseArrayFilters(uDoc)
		if err != nil {
			return cmdError(2, "BadValue", err.Error()), false
		}
		spec := UpdateSpec{
			Filter:         q,
			Update:         uObj,
			UpdatePipeline: uPipe,
			ArrayFilters:   arrayFilters,
			Upsert:         uDoc.Bool("upsert", false),
			Multi:          uDoc.Bool("multi", false),
		}
		res, err := store.UpdateOneSpec(dbName, collName, spec, int32(i))
		if err != nil {
			code := int32(2)
			if me, ok := err.(*MongoError); ok {
				code = me.Code
			}
			writeErrs = append(writeErrs, Doc{
				{Key: "index", Value: int32(i)},
				{Key: "code", Value: code},
				{Key: "errmsg", Value: err.Error()},
			})
			if ordered {
				break
			}
			continue
		}
		totalMatched += res.Matched
		totalModified += res.Modified
		for _, up := range res.Upserted {
			upserted = append(upserted, Doc{
				{Key: "index", Value: up.Index},
				{Key: "_id", Value: up.ID},
			})
		}
	}

	out := Doc{
		{Key: "n", Value: int32(totalMatched)},
		{Key: "nModified", Value: int32(totalModified)},
		{Key: "ok", Value: float64(1)},
	}
	if len(upserted) > 0 {
		out = append(out, Elem{Key: "upserted", Value: upserted})
	}
	if len(writeErrs) > 0 {
		out = append(out, Elem{Key: "writeErrors", Value: writeErrs})
	}
	return out, true
}

func (s *Service) cmdFindAndModify(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String(req.CommandName(), "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	query, _ := req.SubDoc("query")
	sortSpec, _ := req.SubDoc("sort")
	fields, _ := req.SubDoc("fields")
	remove := req.Bool("remove", false)

	var uObj Doc
	var uPipe []any
	var arrayFilters []Doc
	if !remove {
		uVal, hasU := req.Get("update")
		if !hasU {
			return cmdError(2, "BadValue", "findAndModify requires 'update' or 'remove: true'"), false
		}
		var err error
		uObj, uPipe, err = parseUpdatePayload(uVal)
		if err != nil {
			return cmdError(2, "BadValue", err.Error()), false
		}
		arrayFilters, err = parseArrayFilters(req)
		if err != nil {
			return cmdError(2, "BadValue", err.Error()), false
		}
	}

	res, err := store.FindAndModify(dbName, collName, FindAndModifyOptions{
		Query:          query,
		Sort:           sortSpec,
		Remove:         remove,
		Update:         uObj,
		UpdatePipeline: uPipe,
		ArrayFilters:   arrayFilters,
		ReturnNew:      req.Bool("new", false),
		Projection:     fields,
		Upsert:         req.Bool("upsert", false),
	})
	if err != nil {
		return errToCmdDoc(err), false
	}

	var val any
	if res.Found {
		val = res.Value
	}
	n := int32(0)
	if res.Found || res.UpsertedID != nil {
		n = 1
	}
	leo := Doc{
		{Key: "n", Value: n},
		{Key: "updatedExisting", Value: res.UpdatedExisting},
	}
	if res.UpsertedID != nil {
		leo = append(leo, Elem{Key: "upserted", Value: res.UpsertedID})
	}
	return Doc{
		{Key: "lastErrorObject", Value: leo},
		{Key: "value", Value: val},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdDelete(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("delete", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	rawDeletes, ok := req.Array("deletes")
	if !ok {
		return cmdError(2, "BadValue", "delete requires deletes array"), false
	}
	ordered := req.Bool("ordered", true)

	var totalDeleted int64
	var writeErrs []any
	for i, raw := range rawDeletes {
		dDoc, ok := raw.(Doc)
		if !ok {
			return cmdError(2, "BadValue", "delete spec must be a document"), false
		}
		q, _ := dDoc.SubDoc("q")
		limit := dDoc.Int64("limit", 0)
		n, err := store.Delete(dbName, collName, q, limit)
		if err != nil {
			writeErrs = append(writeErrs, Doc{
				{Key: "index", Value: int32(i)},
				{Key: "code", Value: int32(2)},
				{Key: "errmsg", Value: err.Error()},
			})
			if ordered {
				break
			}
			continue
		}
		totalDeleted += n
	}

	out := Doc{
		{Key: "n", Value: int32(totalDeleted)},
		{Key: "ok", Value: float64(1)},
	}
	if len(writeErrs) > 0 {
		out = append(out, Elem{Key: "writeErrors", Value: writeErrs})
	}
	return out, true
}

func (s *Service) cmdCount(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("count", "")
	query, _ := req.SubDoc("query")
	skip := req.Int64("skip", 0)
	limit := req.Int64("limit", 0)
	n, err := store.Count(dbName, collName, query, skip, limit)
	if err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{
		{Key: "n", Value: int32(n)},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdDistinct(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("distinct", "")
	key := req.String("key", "")
	if key == "" {
		return cmdError(2, "BadValue", "distinct requires a key"), false
	}
	query, _ := req.SubDoc("query")
	vals, err := store.Distinct(dbName, collName, key, query)
	if err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{
		{Key: "values", Value: vals},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdAggregate(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("aggregate", "")
	pipeline, ok := req.Array("pipeline")
	if !ok {
		return cmdError(2, "BadValue", "aggregate requires a pipeline array"), false
	}
	docs, err := store.Aggregate(dbName, collName, pipeline)
	if err != nil {
		return errToCmdDoc(err), false
	}

	batchSize := -1 // omitted -> default 101
	if curDoc, ok := req.SubDoc("cursor"); ok && curDoc.Has("batchSize") {
		batchSize = int(curDoc.Int64("batchSize", 0))
		if batchSize < 0 {
			return cmdError(2, "BadValue", "cursor.batchSize cannot be negative"), false
		}
	}

	ns := dbName + "." + collName
	firstDocs, cursorID := store.cursors.Create(ns, docs, batchSize, false)
	firstBatch := make([]any, len(firstDocs))
	for i, d := range firstDocs {
		firstBatch[i] = d
	}
	return Doc{
		{Key: "cursor", Value: Doc{
			{Key: "firstBatch", Value: firstBatch},
			{Key: "id", Value: cursorID},
			{Key: "ns", Value: ns},
		}},
		{Key: "ok", Value: float64(1)},
	}, true
}
