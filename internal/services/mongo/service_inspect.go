package mongo

import (
	"context"
	"fmt"
	"time"
)

// --- core.Inspector Implementation ---

func (s *Service) Inspect(ctx context.Context, action string, params map[string]any) (any, error) {
	rt, release, ok := s.acquireRuntime()
	if !ok {
		return nil, fmt.Errorf("mongo service is not running")
	}
	defer release()

	dbName := optString(params, "db", rt.defaultDB)
	if dbName == "" {
		dbName = rt.defaultDB
	}

	switch action {
	case "overview":
		st := rt.store.Stats()
		m := s.Metrics()
		return map[string]any{
			"default_db":    rt.defaultDB,
			"uri":           fmt.Sprintf("mongodb://%s:%d/%s", rt.opts.Host, rt.opts.Port, rt.defaultDB),
			"databases":     st.Databases,
			"collections":   st.Collections,
			"documents":     st.Documents,
			"indexes":       st.Indexes,
			"storage_bytes": m.StorageBytes,
			"connections":   m.Connections,
			"total_ops":     m.TotalOps,
			"ops_per_sec":   m.OpsPerSec,
		}, nil

	case "databases":
		dbs := rt.store.ListDatabases()
		items := make([]map[string]any, 0, len(dbs))
		for _, info := range dbs {
			items = append(items, map[string]any{
				"name":        info.Name,
				"collections": info.Collections,
				"documents":   info.Documents,
				"size_bytes":  info.SizeOnDisk,
			})
		}
		return map[string]any{
			"default_db": rt.defaultDB,
			"databases":  items,
		}, nil

	case "collections":
		colls := rt.store.ListCollections(dbName)
		items := make([]map[string]any, 0, len(colls))
		for _, c := range colls {
			items = append(items, map[string]any{
				"name":          c.Name,
				"count":         c.Count,
				"index_count":   c.IndexCount,
				"storage_bytes": c.DataBytes,
				"avg_obj_bytes": c.AvgObjBytes,
			})
		}
		return map[string]any{
			"db":          dbName,
			"collections": items,
		}, nil

	case "create_collection":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		if err := rt.store.CreateCollection(dbName, collName); err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{"status": "ok", "db": dbName, "collection": collName}, nil

	case "drop_collection":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		dropped, err := rt.store.DropCollection(dbName, collName)
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{"status": "ok", "dropped": dropped}, nil

	case "find":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		filter, err := AnyToDoc(params["filter"])
		if err != nil {
			return nil, fmt.Errorf("invalid filter JSON: %w", err)
		}
		sortSpec, err := AnyToDoc(params["sort"])
		if err != nil {
			return nil, fmt.Errorf("invalid sort JSON: %w", err)
		}
		proj, err := AnyToDoc(params["projection"])
		if err != nil {
			return nil, fmt.Errorf("invalid projection JSON: %w", err)
		}
		limit := int64(optInt(params, "limit", 50))
		if limit <= 0 {
			limit = 50
		}
		skip := int64(optInt(params, "skip", 0))
		if skip < 0 {
			skip = 0
		}

		start := time.Now()
		docs, total, err := rt.store.Find(dbName, collName, FindOptions{
			Filter:     filter,
			Projection: proj,
			Sort:       sortSpec,
			Skip:       skip,
			Limit:      limit,
		})
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		outDocs := make([]map[string]any, len(docs))
		for i, d := range docs {
			outDocs[i] = DocToExtJSON(d)
		}
		return map[string]any{
			"db":         dbName,
			"collection": collName,
			"total":      total,
			"returned":   len(outDocs),
			"skip":       skip,
			"limit":      limit,
			"elapsed_us": time.Since(start).Microseconds(),
			"documents":  outDocs,
		}, nil

	case "insert_doc":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		doc, err := AnyToDoc(params["document"])
		if err != nil {
			return nil, fmt.Errorf("invalid document JSON: %w", err)
		}
		inserted, err := rt.store.InsertOne(dbName, collName, doc)
		if err != nil {
			logInspectDuplicateKey(rt.logger, dbName, collName, "insert", err)
			return nil, err
		}
		s.totalOps.Add(1)
		idVal, _ := inserted.Get("_id")
		return map[string]any{
			"inserted_id": ValueToExtJSON(idVal),
			"document":    DocToExtJSON(inserted),
		}, nil

	case "update_doc":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		var filter Doc
		var err error
		if idRaw, hasID := params["id"]; hasID && idRaw != nil {
			idWrapped, err := AnyToDoc(map[string]any{"_id": idRaw})
			if err != nil {
				return nil, fmt.Errorf("invalid id: %w", err)
			}
			filter = idWrapped
		} else {
			filter, err = AnyToDoc(params["filter"])
			if err != nil {
				return nil, fmt.Errorf("invalid filter JSON: %w", err)
			}
		}
		update, err := AnyToDoc(params["update"])
		if err != nil {
			if params["update"] == nil && params["document"] != nil {
				update, err = AnyToDoc(params["document"])
			}
			if err != nil {
				return nil, fmt.Errorf("invalid update JSON: %w", err)
			}
		}
		if len(update) == 0 && params["document"] != nil {
			update, err = AnyToDoc(params["document"])
			if err != nil {
				return nil, fmt.Errorf("invalid document JSON: %w", err)
			}
		}

		res, err := rt.store.UpdateOneSpec(dbName, collName, UpdateSpec{
			Filter: filter,
			Update: update,
			Upsert: optBool(params, "upsert", false),
			Multi:  optBool(params, "multi", false),
		}, 0)
		if err != nil {
			logInspectDuplicateKey(rt.logger, dbName, collName, "update", err)
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{
			"matched":  res.Matched,
			"modified": res.Modified,
			"upserted": len(res.Upserted),
		}, nil

	case "delete_doc":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		var filter Doc
		var err error
		if idRaw, hasID := params["id"]; hasID && idRaw != nil {
			filter, err = AnyToDoc(map[string]any{"_id": idRaw})
			if err != nil {
				return nil, fmt.Errorf("invalid id: %w", err)
			}
		} else {
			filter, err = AnyToDoc(params["filter"])
			if err != nil {
				return nil, fmt.Errorf("invalid filter JSON: %w", err)
			}
		}
		limit := int64(optInt(params, "limit", 1))
		deleted, err := rt.store.Delete(dbName, collName, filter, limit)
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{"deleted": deleted}, nil

	case "aggregate":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		pipeline, err := AnyToArray(params["pipeline"])
		if err != nil {
			return nil, fmt.Errorf("invalid pipeline JSON: %w", err)
		}
		start := time.Now()
		docs, err := rt.store.Aggregate(dbName, collName, pipeline)
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		outDocs := make([]map[string]any, len(docs))
		for i, d := range docs {
			outDocs[i] = DocToExtJSON(d)
		}
		return map[string]any{
			"db":         dbName,
			"collection": collName,
			"count":      len(outDocs),
			"elapsed_us": time.Since(start).Microseconds(),
			"documents":  outDocs,
		}, nil

	case "indexes":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		defs := rt.store.ListIndexes(dbName, collName)
		items := make([]map[string]any, 0, len(defs))
		for _, d := range defs {
			item := map[string]any{
				"name":   d.Name,
				"key":    DocToExtJSON(d.Key),
				"unique": d.Unique,
				"v":      2,
			}
			if d.ExpireAfterSeconds != nil {
				item["expire_after_seconds"] = *d.ExpireAfterSeconds
			}
			items = append(items, item)
		}
		return map[string]any{
			"db":         dbName,
			"collection": collName,
			"indexes":    items,
		}, nil

	case "create_index":
		collName := optString(params, "collection", "")
		if collName == "" {
			return nil, fmt.Errorf("missing collection name")
		}
		keyDoc, err := AnyToDoc(params["key"])
		if err != nil || len(keyDoc) == 0 {
			return nil, fmt.Errorf("invalid index key JSON")
		}
		def := IndexDef{
			Name:   optString(params, "name", ""),
			Key:    keyDoc,
			Unique: optBool(params, "unique", false),
		}
		if rawTTL, hasTTL := params["expire_after_seconds"]; hasTTL && rawTTL != nil {
			ttl := int64(optInt(params, "expire_after_seconds", 0))
			def.ExpireAfterSeconds = &ttl
		}
		if def.Name == "" {
			def.Name = defaultIndexName(def.Key)
		}
		before, after, _, err := rt.store.CreateIndex(dbName, collName, def)
		if err != nil {
			logInspectDuplicateKey(rt.logger, dbName, collName, "createIndexes", err)
			return nil, err
		}
		s.totalOps.Add(1)
		out := map[string]any{
			"name":   def.Name,
			"before": before,
			"after":  after,
			"unique": def.Unique,
		}
		if def.ExpireAfterSeconds != nil {
			out["expire_after_seconds"] = *def.ExpireAfterSeconds
		}
		return out, nil

	case "drop_index":
		collName := optString(params, "collection", "")
		name := optString(params, "name", "")
		if collName == "" || name == "" {
			return nil, fmt.Errorf("missing collection or index name")
		}
		was, err := rt.store.DropIndex(dbName, collName, name)
		if err != nil {
			return nil, err
		}
		s.totalOps.Add(1)
		return map[string]any{"status": "ok", "n_indexes_was": was}, nil

	case "command":
		cmdDoc, err := AnyToDoc(params["command"])
		if err != nil || len(cmdDoc) == 0 {
			return nil, fmt.Errorf("invalid command JSON")
		}
		start := time.Now()
		s.totalOps.Add(1)
		reply, ok := s.executeCommandWithRuntime(rt, dbName, cmdDoc, "console")
		if !ok {
			s.errorCount.Add(1)
		}
		return map[string]any{
			"db":         dbName,
			"ok":         ok,
			"elapsed_us": time.Since(start).Microseconds(),
			"reply":      DocToExtJSON(reply),
		}, nil

	case "compact":
		if err := rt.store.Compact(); err != nil {
			return nil, err
		}
		var sz int64
		if rt.wal != nil {
			sz = rt.wal.Size()
		}
		return map[string]any{
			"status":     "ok",
			"size_bytes": sz,
		}, nil

	case "seed_demo":
		count, err := s.seedDemoData(rt.store, dbName, rt.defaultDB)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status":    "seeded",
			"db":        dbName,
			"documents": count,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported mongo inspect action %q", action)
	}
}

func (s *Service) seedDemoData(store *Store, dbName, defaultDB string) (int, error) {
	if dbName == "" {
		dbName = defaultDB
	}
	now := time.Now().UTC()

	// Create helpful secondary indexes
	_, _, _, _ = store.CreateIndex(dbName, "users", IndexDef{
		Name:   "email_1",
		Key:    Doc{{Key: "email", Value: int32(1)}},
		Unique: true,
	})
	_, _, _, _ = store.CreateIndex(dbName, "orders", IndexDef{
		Name: "user_status_1",
		Key:  Doc{{Key: "userId", Value: int32(1)}, {Key: "status", Value: int32(1)}},
	})
	_, _, _, _ = store.CreateIndex(dbName, "products", IndexDef{
		Name:   "sku_1",
		Key:    Doc{{Key: "sku", Value: int32(1)}},
		Unique: true,
	})

	users := []Doc{
		{
			{Key: "_id", Value: "u_1001"},
			{Key: "name", Value: "Leo Chen"},
			{Key: "email", Value: "leo@midbox.dev"},
			{Key: "plan", Value: "pro"},
			{Key: "age", Value: int32(31)},
			{Key: "region", Value: "cn-hangzhou"},
			{Key: "tags", Value: []any{"go", "infra", "founder"}},
			{Key: "profile", Value: Doc{{Key: "theme", Value: "light"}, {Key: "verified", Value: true}}},
			{Key: "createdAt", Value: now.Add(-72 * time.Hour)},
		},
		{
			{Key: "_id", Value: "u_1002"},
			{Key: "name", Value: "Alice Wang"},
			{Key: "email", Value: "alice@midbox.dev"},
			{Key: "plan", Value: "enterprise"},
			{Key: "age", Value: int32(29)},
			{Key: "region", Value: "us-west"},
			{Key: "tags", Value: []any{"rust", "mongodb", "platform"}},
			{Key: "profile", Value: Doc{{Key: "theme", Value: "dark"}, {Key: "verified", Value: true}}},
			{Key: "createdAt", Value: now.Add(-48 * time.Hour)},
		},
		{
			{Key: "_id", Value: "u_1003"},
			{Key: "name", Value: "Marcus Lin"},
			{Key: "email", Value: "marcus@midbox.dev"},
			{Key: "plan", Value: "starter"},
			{Key: "age", Value: int32(25)},
			{Key: "region", Value: "eu-central"},
			{Key: "tags", Value: []any{"typescript", "react"}},
			{Key: "profile", Value: Doc{{Key: "theme", Value: "light"}, {Key: "verified", Value: false}}},
			{Key: "createdAt", Value: now.Add(-12 * time.Hour)},
		},
		{
			{Key: "_id", Value: "u_1004"},
			{Key: "name", Value: "Hannah Park"},
			{Key: "email", Value: "hannah@midbox.dev"},
			{Key: "plan", Value: "pro"},
			{Key: "age", Value: int32(34)},
			{Key: "region", Value: "ap-northeast"},
			{Key: "tags", Value: []any{"go", "python", "data"}},
			{Key: "profile", Value: Doc{{Key: "theme", Value: "dark"}, {Key: "verified", Value: true}}},
			{Key: "createdAt", Value: now.Add(-4 * time.Hour)},
		},
	}

	products := []Doc{
		{
			{Key: "_id", Value: "p_01"},
			{Key: "sku", Value: "MB-CORE-PRO"},
			{Key: "title", Value: "MidBox Pro Runtime"},
			{Key: "category", Value: "software"},
			{Key: "price", Value: float64(49.0)},
			{Key: "stock", Value: int32(120)},
			{Key: "tags", Value: []any{"embedded", "zero-cgo"}},
		},
		{
			{Key: "_id", Value: "p_02"},
			{Key: "sku", Value: "MB-TEAM-SYNC"},
			{Key: "title", Value: "Workspace Sync Pack"},
			{Key: "category", Value: "addon"},
			{Key: "price", Value: float64(19.5)},
			{Key: "stock", Value: int32(450)},
			{Key: "tags", Value: []any{"sync", "team"}},
		},
		{
			{Key: "_id", Value: "p_03"},
			{Key: "sku", Value: "MB-CLOUD-TUN"},
			{Key: "title", Value: "Edge Tunnel Relay"},
			{Key: "category", Value: "network"},
			{Key: "price", Value: float64(29.0)},
			{Key: "stock", Value: int32(85)},
			{Key: "tags", Value: []any{"network", "tls"}},
		},
	}

	orders := []Doc{
		{
			{Key: "_id", Value: "ord_9001"},
			{Key: "userId", Value: "u_1001"},
			{Key: "status", Value: "paid"},
			{Key: "currency", Value: "USD"},
			{Key: "total", Value: float64(68.5)},
			{Key: "items", Value: []any{
				Doc{{Key: "sku", Value: "MB-CORE-PRO"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: float64(49.0)}},
				Doc{{Key: "sku", Value: "MB-TEAM-SYNC"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: float64(19.5)}},
			}},
			{Key: "createdAt", Value: now.Add(-30 * time.Hour)},
		},
		{
			{Key: "_id", Value: "ord_9002"},
			{Key: "userId", Value: "u_1002"},
			{Key: "status", Value: "paid"},
			{Key: "currency", Value: "USD"},
			{Key: "total", Value: float64(147.0)},
			{Key: "items", Value: []any{
				Doc{{Key: "sku", Value: "MB-CORE-PRO"}, {Key: "qty", Value: int32(3)}, {Key: "price", Value: float64(49.0)}},
			}},
			{Key: "createdAt", Value: now.Add(-18 * time.Hour)},
		},
		{
			{Key: "_id", Value: "ord_9003"},
			{Key: "userId", Value: "u_1001"},
			{Key: "status", Value: "pending"},
			{Key: "currency", Value: "USD"},
			{Key: "total", Value: float64(29.0)},
			{Key: "items", Value: []any{
				Doc{{Key: "sku", Value: "MB-CLOUD-TUN"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: float64(29.0)}},
			}},
			{Key: "createdAt", Value: now.Add(-2 * time.Hour)},
		},
		{
			{Key: "_id", Value: "ord_9004"},
			{Key: "userId", Value: "u_1004"},
			{Key: "status", Value: "paid"},
			{Key: "currency", Value: "USD"},
			{Key: "total", Value: float64(58.0)},
			{Key: "items", Value: []any{
				Doc{{Key: "sku", Value: "MB-CLOUD-TUN"}, {Key: "qty", Value: int32(2)}, {Key: "price", Value: float64(29.0)}},
			}},
			{Key: "createdAt", Value: now.Add(-1 * time.Hour)},
		},
	}

	inserted := 0
	n1, _ := store.InsertBatch(dbName, "users", users, false)
	n2, _ := store.InsertBatch(dbName, "products", products, false)
	n3, _ := store.InsertBatch(dbName, "orders", orders, false)
	inserted = n1 + n2 + n3
	return inserted, nil
}
