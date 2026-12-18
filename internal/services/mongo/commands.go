package mongo

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

func cmdError(code int32, codeName, msg string) Doc {
	return Doc{
		{Key: "ok", Value: float64(0)},
		{Key: "errmsg", Value: msg},
		{Key: "code", Value: code},
		{Key: "codeName", Value: codeName},
	}
}

func errToCmdDoc(err error) Doc {
	if me, ok := err.(*MongoError); ok {
		return cmdError(me.Code, me.CodeName, me.Message)
	}
	return cmdError(2, "BadValue", err.Error())
}

// ExecuteCommand dispatches a MongoDB command document against the given database.
func (s *Service) ExecuteCommand(dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	rt, release, ok := s.acquireRuntime()
	if !ok {
		return cmdError(91, "ShutdownInProgress", "mongo service is not running"), false
	}
	defer release()
	return s.executeCommandWithRuntime(rt, dbName, cmdDoc, remoteAddr)
}

func (s *Service) executeCommandWithRuntime(rt runtimeState, dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	if dbName == "" {
		dbName = cmdDoc.String("$db", rt.defaultDB)
		if dbName == "" {
			dbName = "test"
		}
	}
	rawCmd := cmdDoc.CommandName()
	resp, ok := s.dispatchCommandWithRuntime(rt, dbName, cmdDoc, remoteAddr)
	if rt.logger.Active() {
		logCommandOutcome(rt.logger, dbName, rawCmd, cmdDoc, resp, ok)
	}
	return resp, ok
}

func logCommandOutcome(logger *core.ServiceLogger, dbName, rawCmd string, cmdDoc, resp Doc, ok bool) {
	cmdLower := strings.ToLower(rawCmd)
	if !ok {
		code := int(resp.Int64("code", 0))
		errmsg := resp.String("errmsg", "")
		coll := extractCommandCollection(rawCmd, cmdLower, cmdDoc)
		event := "command.error"
		body := errmsg
		if code == 11000 {
			event = "duplicate_key"
			body = fmt.Sprintf("duplicate key error on %s.%s", dbName, coll)
		}
		logger.WarnLimited(event, body, map[string]any{
			"db":         dbName,
			"collection": coll,
			"command":    rawCmd,
			"code":       code,
		})
		return
	}
	if cmdLower == "insert" || cmdLower == "update" {
		if weArr, hasWE := resp.Array("writeErrors"); hasWE && len(weArr) > 0 {
			coll := extractCommandCollection(rawCmd, cmdLower, cmdDoc)
			for _, rawWE := range weArr {
				weDoc, isDoc := rawWE.(Doc)
				if !isDoc {
					continue
				}
				code := int(weDoc.Int64("code", 0))
				errmsg := weDoc.String("errmsg", "")
				event := "command.error"
				body := errmsg
				if code == 11000 {
					event = "duplicate_key"
					body = fmt.Sprintf("duplicate key error on %s.%s", dbName, coll)
				}
				logger.WarnLimited(event, body, map[string]any{
					"db":         dbName,
					"collection": coll,
					"command":    rawCmd,
					"code":       code,
				})
			}
		}
	}
}

func logInspectDuplicateKey(logger *core.ServiceLogger, dbName, collName, command string, err error) {
	if !logger.Active() {
		return
	}
	if me, ok := err.(*MongoError); ok && me.Code == 11000 {
		logger.WarnLimited("duplicate_key", fmt.Sprintf("duplicate key error on %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
			"command":    command,
			"code":       int(me.Code),
		})
	}
}

func extractCommandCollection(rawCmd, cmdLower string, cmdDoc Doc) string {
	switch cmdLower {
	case "create", "drop", "collstats", "insert", "find", "update", "findandmodify",
		"delete", "count", "distinct", "aggregate", "createindexes", "listindexes", "dropindexes":
		return cmdDoc.String(rawCmd, "")
	case "getmore":
		return cmdDoc.String("collection", "")
	case "renamecollection":
		return cmdDoc.String(rawCmd, "")
	default:
		return ""
	}
}

func (s *Service) dispatchCommandWithRuntime(rt runtimeState, dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	if len(cmdDoc) == 0 {
		return cmdError(2, "BadValue", "empty command document"), false
	}

	rawCmd := cmdDoc.CommandName()
	cmd := strings.ToLower(rawCmd)

	switch cmd {
	case "hello", "ismaster":
		return s.cmdHello(rt, rawCmd, cmdDoc), true
	case "ping":
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "buildinfo":
		return s.cmdBuildInfo(rt), true
	case "getparameter":
		return s.cmdGetParameter(cmdDoc), true
	case "hostinfo":
		return s.cmdHostInfo(), true
	case "whatsmyuri":
		if remoteAddr == "" {
			remoteAddr = "127.0.0.1:0"
		}
		return Doc{
			{Key: "you", Value: remoteAddr},
			{Key: "ok", Value: float64(1)},
		}, true
	case "endsessions":
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "getnonce":
		// MidBox dev mode enforces no authentication: return a static nonce for legacy clients.
		return Doc{
			{Key: "nonce", Value: "0000000000000000"},
			{Key: "ok", Value: float64(1)},
		}, true
	case "authenticate":
		// MidBox dev mode enforces no authentication: ignore credentials and succeed.
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "saslstart", "saslcontinue":
		// MidBox dev mode enforces no authentication: immediately complete SASL handshakes
		// (PLAIN, MONGODB-X509, MONGODB-AWS, GSSAPI, etc.) while ignoring supplied credentials.
		convID := cmdDoc.Int64("conversationId", 1)
		if convID <= 0 {
			convID = 1
		}
		return Doc{
			{Key: "conversationId", Value: int32(convID)},
			{Key: "done", Value: true},
			{Key: "payload", Value: Binary{Subtype: 0, Data: []byte{}}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "connectionstatus":
		return Doc{
			{Key: "authInfo", Value: Doc{
				{Key: "authenticatedUsers", Value: []any{}},
				{Key: "authenticatedUserRoles", Value: []any{}},
			}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "getlog":
		return Doc{
			{Key: "totalLinesWritten", Value: int32(0)},
			{Key: "log", Value: []any{}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "serverstatus":
		return s.cmdServerStatus(), true

	case "listdatabases":
		return s.cmdListDatabases(rt.store, cmdDoc), true
	case "listcollections":
		return s.cmdListCollections(rt.store, dbName, cmdDoc), true
	case "create":
		return s.cmdCreate(rt.store, dbName, cmdDoc)
	case "drop":
		return s.cmdDrop(rt.store, dbName, cmdDoc)
	case "dropdatabase":
		return s.cmdDropDatabase(rt.store, dbName)
	case "renamecollection":
		return s.cmdRenameCollection(rt.store, dbName, cmdDoc)
	case "collstats":
		return s.cmdCollStats(rt.store, dbName, cmdDoc)
	case "dbstats":
		return s.cmdDBStats(rt.store, dbName), true

	case "insert":
		return s.cmdInsert(rt.store, dbName, cmdDoc)
	case "find":
		return s.cmdFind(rt.store, dbName, cmdDoc)
	case "getmore":
		return s.cmdGetMore(rt.store, cmdDoc)
	case "killcursors":
		return s.cmdKillCursors(rt.store, cmdDoc), true
	case "update":
		return s.cmdUpdate(rt.store, dbName, cmdDoc)
	case "findandmodify":
		return s.cmdFindAndModify(rt.store, dbName, cmdDoc)
	case "delete":
		return s.cmdDelete(rt.store, dbName, cmdDoc)
	case "count":
		return s.cmdCount(rt.store, dbName, cmdDoc)
	case "distinct":
		return s.cmdDistinct(rt.store, dbName, cmdDoc)
	case "aggregate":
		return s.cmdAggregate(rt.store, dbName, cmdDoc)
	case "explain":
		return s.cmdExplain(rt.store, dbName, cmdDoc)

	case "createindexes":
		return s.cmdCreateIndexes(rt.store, dbName, cmdDoc)
	case "listindexes":
		return s.cmdListIndexes(rt.store, dbName, cmdDoc)
	case "dropindexes":
		return s.cmdDropIndexes(rt.store, dbName, cmdDoc)

	default:
		return cmdError(59, "CommandNotFound", fmt.Sprintf("no such command: '%s'", rawCmd)), false
	}
}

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
