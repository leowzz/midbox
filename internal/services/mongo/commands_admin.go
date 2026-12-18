package mongo

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"
)

func (s *Service) cmdHello(rt runtimeState, rawCmd string, req Doc) Doc {
	maxBson := int32(rt.maxBsonMB * 1024 * 1024)
	if maxBson <= 0 {
		maxBson = 16 * 1024 * 1024
	}
	res := Doc{}
	if strings.EqualFold(rawCmd, "hello") {
		res = append(res, Elem{Key: "isWritablePrimary", Value: true})
	} else {
		res = append(res,
			Elem{Key: "ismaster", Value: true},
			Elem{Key: "isWritablePrimary", Value: true},
		)
		if req.Bool("helloOk", false) {
			res = append(res, Elem{Key: "helloOk", Value: true})
		}
	}
	res = append(res,
		Elem{Key: "maxBsonObjectSize", Value: maxBson},
		Elem{Key: "maxMessageSizeBytes", Value: maxBson * 3},
		Elem{Key: "maxWriteBatchSize", Value: int32(100000)},
		Elem{Key: "localTime", Value: time.Now().UTC()},
		Elem{Key: "logicalSessionTimeoutMinutes", Value: int32(30)},
		Elem{Key: "connectionId", Value: int32(1)},
		Elem{Key: "minWireVersion", Value: int32(0)},
		Elem{Key: "maxWireVersion", Value: int32(21)},
		Elem{Key: "readOnly", Value: false},
	)
	if reqComps, ok := req.Array("compression"); ok && len(reqComps) > 0 {
		advertised := negotiateCompression(reqComps)
		if len(advertised) > 0 {
			res = append(res, Elem{Key: "compression", Value: advertised})
		}
	}
	res = append(res, Elem{Key: "ok", Value: float64(1)})
	return res
}

func negotiateCompression(requested []any) []any {
	seen := make(map[string]struct{}, 3)
	out := make([]any, 0, 3)
	for _, raw := range requested {
		s, ok := raw.(string)
		if !ok {
			continue
		}
		name := strings.ToLower(s)
		switch name {
		case "snappy", "zlib", "zstd":
			if _, dup := seen[name]; !dup {
				seen[name] = struct{}{}
				out = append(out, name)
			}
		}
	}
	return out
}

func (s *Service) cmdBuildInfo(rt runtimeState) Doc {
	maxBson := int32(rt.maxBsonMB * 1024 * 1024)
	if maxBson <= 0 {
		maxBson = 16 * 1024 * 1024
	}
	return Doc{
		{Key: "version", Value: "7.0.14-midbox"},
		{Key: "gitVersion", Value: "midbox-embedded-mongo"},
		{Key: "modules", Value: []any{}},
		{Key: "sysInfo", Value: runtime.GOOS + "/" + runtime.GOARCH},
		{Key: "versionArray", Value: []any{int32(7), int32(0), int32(14), int32(0)}},
		{Key: "bits", Value: int32(64)},
		{Key: "debug", Value: false},
		{Key: "maxBsonObjectSize", Value: maxBson},
		{Key: "storageEngines", Value: []any{"midboxBsonWal"}},
		{Key: "ok", Value: float64(1)},
	}
}

func (s *Service) cmdGetParameter(req Doc) Doc {
	res := Doc{}
	if req.Has("featureCompatibilityVersion") || req.Has("*") {
		res = append(res, Elem{
			Key:   "featureCompatibilityVersion",
			Value: Doc{{Key: "version", Value: "7.0"}},
		})
	}
	res = append(res, Elem{Key: "ok", Value: float64(1)})
	return res
}

func (s *Service) cmdHostInfo() Doc {
	host, _ := os.Hostname()
	return Doc{
		{Key: "system", Value: Doc{
			{Key: "currentTime", Value: time.Now().UTC()},
			{Key: "hostname", Value: host},
			{Key: "cpuAddrSize", Value: int32(64)},
			{Key: "numCores", Value: int32(runtime.NumCPU())},
			{Key: "cpuArch", Value: runtime.GOARCH},
		}},
		{Key: "os", Value: Doc{
			{Key: "type", Value: runtime.GOOS},
			{Key: "name", Value: runtime.GOOS},
		}},
		{Key: "extra", Value: Doc{}},
		{Key: "ok", Value: float64(1)},
	}
}

func (s *Service) cmdServerStatus() Doc {
	m := s.Metrics()
	host, _ := os.Hostname()
	return Doc{
		{Key: "host", Value: host},
		{Key: "version", Value: "7.0.14-midbox"},
		{Key: "process", Value: "midbox"},
		{Key: "uptime", Value: float64(m.UptimeSeconds)},
		{Key: "localTime", Value: time.Now().UTC()},
		{Key: "connections", Value: Doc{
			{Key: "current", Value: int32(m.Connections)},
			{Key: "available", Value: int32(1024)},
		}},
		{Key: "ok", Value: float64(1)},
	}
}

func (s *Service) cmdListDatabases(store *Store, req Doc) Doc {
	dbs := store.ListDatabases()
	nameOnly := req.Bool("nameOnly", false)
	filter, _ := req.SubDoc("filter")

	var totalSize int64
	arr := make([]any, 0, len(dbs))
	for _, info := range dbs {
		entry := Doc{
			{Key: "name", Value: info.Name},
			{Key: "sizeOnDisk", Value: info.SizeOnDisk},
			{Key: "empty", Value: info.Collections == 0},
		}
		if len(filter) > 0 {
			m, err := MatchFilter(entry, filter)
			if err != nil || !m {
				continue
			}
		}
		totalSize += info.SizeOnDisk
		if nameOnly {
			arr = append(arr, Doc{{Key: "name", Value: info.Name}})
		} else {
			arr = append(arr, entry)
		}
	}
	res := Doc{
		{Key: "databases", Value: arr},
		{Key: "totalSize", Value: totalSize},
		{Key: "totalSizeMb", Value: totalSize / (1024 * 1024)},
		{Key: "ok", Value: float64(1)},
	}
	return res
}

func (s *Service) cmdListCollections(store *Store, dbName string, req Doc) Doc {
	colls := store.ListCollections(dbName)
	nameOnly := req.Bool("nameOnly", false)
	filter, _ := req.SubDoc("filter")

	batch := make([]any, 0, len(colls))
	for _, c := range colls {
		entry := Doc{
			{Key: "name", Value: c.Name},
			{Key: "type", Value: "collection"},
		}
		if !nameOnly {
			entry = append(entry,
				Elem{Key: "options", Value: Doc{}},
				Elem{Key: "info", Value: Doc{{Key: "readOnly", Value: false}}},
				Elem{Key: "idIndex", Value: Doc{
					{Key: "v", Value: int32(2)},
					{Key: "key", Value: Doc{{Key: "_id", Value: int32(1)}}},
					{Key: "name", Value: "_id_"},
				}},
			)
		}
		if len(filter) > 0 {
			m, err := MatchFilter(entry, filter)
			if err != nil || !m {
				continue
			}
		}
		batch = append(batch, entry)
	}
	return Doc{
		{Key: "cursor", Value: Doc{
			{Key: "id", Value: int64(0)},
			{Key: "ns", Value: dbName + ".$cmd.listCollections"},
			{Key: "firstBatch", Value: batch},
		}},
		{Key: "ok", Value: float64(1)},
	}
}

func (s *Service) cmdCreate(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("create", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	if err := store.CreateCollection(dbName, collName); err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{{Key: "ok", Value: float64(1)}}, true
}

func (s *Service) cmdDrop(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String("drop", "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name"), false
	}
	dropped, err := store.DropCollection(dbName, collName)
	if err != nil {
		return errToCmdDoc(err), false
	}
	if !dropped {
		return cmdError(26, "NamespaceNotFound", fmt.Sprintf("ns not found %s.%s", dbName, collName)), false
	}
	return Doc{
		{Key: "ns", Value: dbName + "." + collName},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdDropDatabase(store *Store, dbName string) (Doc, bool) {
	if err := store.DropDatabase(dbName); err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{
		{Key: "dropped", Value: dbName},
		{Key: "ok", Value: float64(1)},
	}, true
}

func parseNamespace(ns, fallbackDB string) (string, string) {
	if db, coll, ok := strings.Cut(ns, "."); ok {
		return db, coll
	}
	return fallbackDB, ns
}

func (s *Service) cmdRenameCollection(store *Store, dbName string, req Doc) (Doc, bool) {
	srcNS := req.String(req.CommandName(), "")
	dstNS := req.String("to", "")
	if srcNS == "" || dstNS == "" {
		return cmdError(73, "InvalidNamespace", "renameCollection requires source and 'to' namespace strings"), false
	}
	srcDB, srcColl := parseNamespace(srcNS, dbName)
	dstDB, dstColl := parseNamespace(dstNS, dbName)
	dropTarget := req.Bool("dropTarget", false)
	if err := store.RenameCollection(srcDB, srcColl, dstDB, dstColl, dropTarget); err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{{Key: "ok", Value: float64(1)}}, true
}

func (s *Service) cmdCollStats(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String(req.CommandName(), "")
	info, ok := store.CollStats(dbName, collName)
	if !ok {
		return Doc{
			{Key: "ns", Value: dbName + "." + collName},
			{Key: "size", Value: int64(0)},
			{Key: "count", Value: int64(0)},
			{Key: "avgObjSize", Value: int64(0)},
			{Key: "storageSize", Value: int64(0)},
			{Key: "nindexes", Value: int32(0)},
			{Key: "ok", Value: float64(1)},
		}, true
	}
	return Doc{
		{Key: "ns", Value: dbName + "." + collName},
		{Key: "size", Value: info.DataBytes},
		{Key: "count", Value: info.Count},
		{Key: "avgObjSize", Value: info.AvgObjBytes},
		{Key: "storageSize", Value: info.DataBytes},
		{Key: "nindexes", Value: int32(info.IndexCount)},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdDBStats(store *Store, dbName string) Doc {
	colls, docs, idxs, dataBytes := store.DBStats(dbName)
	var avg float64
	if docs > 0 {
		avg = float64(dataBytes) / float64(docs)
	}
	return Doc{
		{Key: "db", Value: dbName},
		{Key: "collections", Value: int32(colls)},
		{Key: "views", Value: int32(0)},
		{Key: "objects", Value: docs},
		{Key: "avgObjSize", Value: avg},
		{Key: "dataSize", Value: dataBytes},
		{Key: "storageSize", Value: dataBytes},
		{Key: "indexes", Value: int32(idxs)},
		{Key: "ok", Value: float64(1)},
	}
}

func (s *Service) cmdExplain(store *Store, dbName string, req Doc) (Doc, bool) {
	inner, ok := req.SubDoc(req.CommandName())
	if !ok || len(inner) == 0 {
		return cmdError(2, "BadValue", "explain requires a command document"), false
	}
	innerCmd := strings.ToLower(inner.CommandName())
	collName := inner.String(inner.CommandName(), "")
	if collName == "" {
		return cmdError(73, "InvalidNamespace", "missing collection name in explain"), false
	}

	var (
		filter    Doc
		plan      QueryPlan
		nReturned int64
		err       error
	)

	start := time.Now()
	switch innerCmd {
	case "find":
		filter, _ = inner.SubDoc("filter")
		proj, _ := inner.SubDoc("projection")
		sortSpec, _ := inner.SubDoc("sort")
		skip := inner.Int64("skip", 0)
		limit := inner.Int64("limit", 0)
		if limit < 0 {
			limit = -limit
		}
		plan = store.ExplainFilter(dbName, collName, filter)
		var docs []Doc
		docs, _, err = store.Find(dbName, collName, FindOptions{
			Filter:     filter,
			Projection: proj,
			Sort:       sortSpec,
			Skip:       skip,
			Limit:      limit,
		})
		nReturned = int64(len(docs))

	case "count":
		filter, _ = inner.SubDoc("query")
		skip := inner.Int64("skip", 0)
		limit := inner.Int64("limit", 0)
		plan = store.ExplainFilter(dbName, collName, filter)
		nReturned, err = store.Count(dbName, collName, filter, skip, limit)

	case "distinct":
		key := inner.String("key", "")
		if key == "" {
			return cmdError(2, "BadValue", "distinct requires a key"), false
		}
		filter, _ = inner.SubDoc("query")
		plan = store.ExplainFilter(dbName, collName, filter)
		var vals []any
		vals, err = store.Distinct(dbName, collName, key, filter)
		nReturned = int64(len(vals))

	case "aggregate":
		pipeline, ok := inner.Array("pipeline")
		if !ok {
			return cmdError(2, "BadValue", "aggregate requires a pipeline array"), false
		}
		// Inspect leading $match for index usage
		if len(pipeline) > 0 {
			if st, ok := pipeline[0].(Doc); ok && len(st) == 1 && st[0].Key == "$match" {
				if mf, ok := st[0].Value.(Doc); ok {
					filter = mf
				}
			}
		}
		plan = store.ExplainFilter(dbName, collName, filter)
		// Strip trailing $out/$merge so explain remains read-only
		readOnlyPipe := pipeline
		if pipelineHasWriteStage(pipeline) {
			readOnlyPipe = pipeline[:len(pipeline)-1]
		}
		var docs []Doc
		docs, err = store.Aggregate(dbName, collName, readOnlyPipe)
		nReturned = int64(len(docs))

	default:
		return cmdError(2, "BadValue", fmt.Sprintf("explain does not support command %q", inner.CommandName())), false
	}

	if err != nil {
		return errToCmdDoc(err), false
	}
	elapsedMs := time.Since(start).Milliseconds()

	var winningPlan Doc
	if plan.Stage == "IXSCAN" {
		winningPlan = Doc{
			{Key: "stage", Value: "IXSCAN"},
			{Key: "keyPattern", Value: plan.KeyPattern},
			{Key: "indexName", Value: plan.IndexName},
			{Key: "isUnique", Value: plan.IsUnique},
			{Key: "direction", Value: "forward"},
		}
	} else {
		winningPlan = Doc{
			{Key: "stage", Value: "COLLSCAN"},
			{Key: "direction", Value: "forward"},
		}
	}
	parsedQuery := Doc{}
	if len(filter) > 0 {
		parsedQuery = filter.Clone()
	}

	return Doc{
		{Key: "explainVersion", Value: "1"},
		{Key: "command", Value: inner.Clone()},
		{Key: "queryPlanner", Value: Doc{
			{Key: "namespace", Value: dbName + "." + collName},
			{Key: "indexFilterSet", Value: false},
			{Key: "parsedQuery", Value: parsedQuery},
			{Key: "winningPlan", Value: winningPlan},
			{Key: "rejectedPlans", Value: []any{}},
		}},
		{Key: "executionStats", Value: Doc{
			{Key: "executionSuccess", Value: true},
			{Key: "nReturned", Value: nReturned},
			{Key: "executionTimeMillis", Value: elapsedMs},
			{Key: "totalKeysExamined", Value: plan.KeysExamined},
			{Key: "totalDocsExamined", Value: plan.DocsExamined},
		}},
		{Key: "serverInfo", Value: Doc{
			{Key: "version", Value: "7.0.14-midbox"},
		}},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdCreateIndexes(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String(req.CommandName(), "")
	rawIdxs, ok := req.Array("indexes")
	if !ok {
		return cmdError(2, "BadValue", "createIndexes requires indexes array"), false
	}
	var numBefore, numAfter int
	createdColl := false
	for i, raw := range rawIdxs {
		iDoc, ok := raw.(Doc)
		if !ok {
			return cmdError(2, "BadValue", "index spec must be a document"), false
		}
		key, _ := iDoc.SubDoc("key")
		def := IndexDef{
			Name:   iDoc.String("name", ""),
			Key:    key,
			Unique: iDoc.Bool("unique", false),
		}
		if rawTTL, hasTTL := iDoc.Get("expireAfterSeconds"); hasTTL {
			ttl, ok := asInt64(rawTTL)
			if !ok {
				return cmdError(2, "BadValue", "expireAfterSeconds must be an integer"), false
			}
			def.ExpireAfterSeconds = &ttl
		}
		before, after, created, err := store.CreateIndex(dbName, collName, def)
		if err != nil {
			return errToCmdDoc(err), false
		}
		if i == 0 {
			numBefore = before
			createdColl = created
		}
		numAfter = after
	}
	return Doc{
		{Key: "createdCollectionAutomatically", Value: createdColl},
		{Key: "numIndexesBefore", Value: int32(numBefore)},
		{Key: "numIndexesAfter", Value: int32(numAfter)},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdListIndexes(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String(req.CommandName(), "")
	defs := store.ListIndexes(dbName, collName)
	batch := make([]any, 0, len(defs))
	for _, d := range defs {
		item := Doc{
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: d.Key.Clone()},
			{Key: "name", Value: d.Name},
		}
		if d.Unique && d.Name != "_id_" {
			item = append(item, Elem{Key: "unique", Value: true})
		}
		if d.ExpireAfterSeconds != nil {
			item = append(item, Elem{Key: "expireAfterSeconds", Value: *d.ExpireAfterSeconds})
		}
		batch = append(batch, item)
	}
	return Doc{
		{Key: "cursor", Value: Doc{
			{Key: "id", Value: int64(0)},
			{Key: "ns", Value: dbName + "." + collName},
			{Key: "firstBatch", Value: batch},
		}},
		{Key: "ok", Value: float64(1)},
	}, true
}

func (s *Service) cmdDropIndexes(store *Store, dbName string, req Doc) (Doc, bool) {
	collName := req.String(req.CommandName(), "")
	idxVal, ok := req.Get("index")
	if !ok {
		return cmdError(2, "BadValue", "dropIndexes requires index parameter"), false
	}
	var name string
	switch v := idxVal.(type) {
	case string:
		name = v
	case Doc:
		name = defaultIndexName(v)
	default:
		return cmdError(2, "BadValue", "index must be string or document"), false
	}
	was, err := store.DropIndex(dbName, collName, name)
	if err != nil {
		return errToCmdDoc(err), false
	}
	return Doc{
		{Key: "nIndexesWas", Value: int32(was)},
		{Key: "ok", Value: float64(1)},
	}, true
}
