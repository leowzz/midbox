package mongo

import (
	"fmt"
	"sort"
	"time"
)

// Recover loads any persisted snapshot and replays subsequent WAL entries.
func (s *Store) Recover() error {
	if s.wal == nil {
		return nil
	}
	start := time.Now()
	var snapSeq int64
	if snap, ok, err := s.wal.LoadSnapshot(); err != nil {
		return err
	} else if ok {
		snapSeq = snap.Int64("wal_seq", 0)
		s.wal.AdvanceSeq(snapSeq)
		s.loadSnapshotDoc(snap)
	}

	var replayedOps int
	err := s.wal.Replay(func(op byte, payload Doc) error {
		seq := payload.Int64("_seq", 0)
		if seq > 0 {
			s.wal.AdvanceSeq(seq)
			// Skip WAL records already captured by mongo.snap (guards against
			// crashing between snapshot rename and WAL truncation).
			if snapSeq > 0 && seq <= snapSeq {
				return nil
			}
		}
		replayedOps++
		dbName := payload.String("db", "")
		collName := payload.String("coll", "")
		switch op {
		case walOpCreateColl:
			s.ensureCollectionLocked(dbName, collName)
		case walOpDropColl:
			if db, ok := s.dbs[dbName]; ok {
				delete(db.colls, collName)
			}
		case walOpDropDB:
			delete(s.dbs, dbName)
		case walOpInsert:
			if doc, ok := payload.SubDoc("doc"); ok {
				_ = s.insertOneLocked(dbName, collName, doc, false)
			}
		case walOpReplace:
			if doc, ok := payload.SubDoc("doc"); ok {
				_ = s.replaceOneLocked(dbName, collName, doc, false)
			}
		case walOpDelete:
			if id, ok := payload.Get("id"); ok {
				s.deleteByIDLocked(dbName, collName, id, false)
			}
		case walOpCreateIndex:
			key, _ := payload.SubDoc("key")
			def := IndexDef{
				Name:   payload.String("name", ""),
				Key:    key,
				Unique: payload.Bool("unique", false),
			}
			if payload.Has("expireAfterSeconds") {
				ttl := payload.Int64("expireAfterSeconds", 0)
				def.ExpireAfterSeconds = &ttl
			}
			_, _, _ = s.createIndexLocked(dbName, collName, def, false)
		case walOpDropIndex:
			_, _, _ = s.dropIndexLocked(dbName, collName, payload.String("name", ""), false)
		case walOpRenameColl:
			srcDB := payload.String("srcDB", "")
			srcColl := payload.String("srcColl", "")
			dstDB := payload.String("dstDB", "")
			dstColl := payload.String("dstColl", "")
			dropTarget := payload.Bool("dropTarget", false)
			_ = s.renameCollectionLocked(srcDB, srcColl, dstDB, dstColl, dropTarget, false)
		}
		return nil
	})
	if err != nil {
		return err
	}
	docs := s.Stats().Documents
	if docs > 0 || replayedOps > 0 {
		s.logger.Info("wal.replayed", fmt.Sprintf("recovered %d documents from WAL/snapshot", docs), map[string]any{
			"docs":        docs,
			"duration_ms": time.Since(start).Milliseconds(),
		})
	}
	return nil
}

func (s *Store) loadSnapshotDoc(snap Doc) {
	dbsArr, ok := snap.Array("databases")
	if !ok {
		return
	}
	for _, rawDB := range dbsArr {
		dbDoc, ok := rawDB.(Doc)
		if !ok {
			continue
		}
		dbName := dbDoc.String("name", "")
		if dbName == "" {
			continue
		}
		db := s.ensureDBLocked(dbName)
		collsArr, _ := dbDoc.Array("collections")
		for _, rawC := range collsArr {
			cDoc, ok := rawC.(Doc)
			if !ok {
				continue
			}
			cName := cDoc.String("name", "")
			if cName == "" {
				continue
			}
			coll := newCollection(cName)
			db.colls[cName] = coll

			// Recreate secondary indexes first
			if idxsArr, ok := cDoc.Array("indexes"); ok {
				for _, rawI := range idxsArr {
					iDoc, ok := rawI.(Doc)
					if !ok {
						continue
					}
					iName := iDoc.String("name", "")
					if iName == "" || iName == "_id_" {
						continue
					}
					iKey, _ := iDoc.SubDoc("key")
					def := IndexDef{
						Name:   iName,
						Key:    iKey,
						Unique: iDoc.Bool("unique", false),
					}
					if iDoc.Has("expireAfterSeconds") {
						ttl := iDoc.Int64("expireAfterSeconds", 0)
						def.ExpireAfterSeconds = &ttl
					}
					idx := newSecondaryIndex(def)
					coll.indexes[iName] = idx
					coll.idxOrder = append(coll.idxOrder, iName)
				}
			}

			// Load documents
			if docsArr, ok := cDoc.Array("documents"); ok {
				for _, rawD := range docsArr {
					d, ok := rawD.(Doc)
					if !ok {
						continue
					}
					_ = s.insertOneLocked(dbName, cName, d, false)
				}
			}
		}
	}
}

func (s *Store) buildSnapshotDocLocked() Doc {
	dbNames := make([]string, 0, len(s.dbs))
	for name := range s.dbs {
		dbNames = append(dbNames, name)
	}
	sort.Strings(dbNames)

	dbsArr := make([]any, 0, len(dbNames))
	for _, dbName := range dbNames {
		db := s.dbs[dbName]
		cNames := make([]string, 0, len(db.colls))
		for cn := range db.colls {
			cNames = append(cNames, cn)
		}
		sort.Strings(cNames)

		collsArr := make([]any, 0, len(cNames))
		for _, cn := range cNames {
			coll := db.colls[cn]
			idxsArr := make([]any, 0, len(coll.idxOrder))
			for _, iname := range coll.idxOrder {
				idx := coll.indexes[iname]
				iDoc := Doc{
					{Key: "name", Value: idx.def.Name},
					{Key: "key", Value: idx.def.Key.Clone()},
					{Key: "unique", Value: idx.def.Unique},
				}
				if idx.def.ExpireAfterSeconds != nil {
					iDoc = append(iDoc, Elem{Key: "expireAfterSeconds", Value: *idx.def.ExpireAfterSeconds})
				}
				idxsArr = append(idxsArr, iDoc)
			}
			docsArr := make([]any, 0, coll.count)
			for r := coll.head; r != nil; r = r.next {
				docsArr = append(docsArr, r.doc.Clone())
			}
			collsArr = append(collsArr, Doc{
				{Key: "name", Value: cn},
				{Key: "indexes", Value: idxsArr},
				{Key: "documents", Value: docsArr},
			})
		}
		dbsArr = append(dbsArr, Doc{
			{Key: "name", Value: dbName},
			{Key: "collections", Value: collsArr},
		})
	}
	return Doc{
		{Key: "version", Value: int32(1)},
		{Key: "wal_seq", Value: s.wal.LastSeq()},
		{Key: "databases", Value: dbsArr},
	}
}

// Compact atomically writes a full snapshot of the entire store and truncates the WAL.
// Holds s.mu.Lock across snapshot build + WAL truncation so concurrent writes cannot be lost.
func (s *Store) Compact() error {
	start := time.Now()
	s.mu.Lock()
	if s.wal == nil {
		s.mu.Unlock()
		return nil
	}
	var docs int64
	for _, db := range s.dbs {
		for _, c := range db.colls {
			docs += c.count
		}
	}
	snap := s.buildSnapshotDocLocked()
	err := s.wal.Compact(snap)
	bytes := s.wal.Size()
	s.mu.Unlock()
	if err == nil {
		s.logger.Info("wal.compacted", fmt.Sprintf("compacted WAL (%d docs, %d bytes)", docs, bytes), map[string]any{
			"docs":        docs,
			"bytes":       bytes,
			"duration_ms": time.Since(start).Milliseconds(),
		})
	}
	return err
}
