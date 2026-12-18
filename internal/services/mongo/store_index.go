package mongo

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// StartTTLReaper starts a lightweight periodic background goroutine that deletes expired TTL docs.
// Safe to call once; stopped cleanly by Close().
func (s *Store) StartTTLReaper(interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	s.reaperMu.Lock()
	defer s.reaperMu.Unlock()
	if s.reaperStarted || s.reaperClosed {
		return
	}
	s.reaperStarted = true
	s.reaperStop = make(chan struct{})
	stopCh := s.reaperStop
	s.reaperWG.Add(1)
	go func() {
		defer s.reaperWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.ReapExpired(time.Now().UTC())
			case <-stopCh:
				return
			}
		}
	}()
}

// ReapExpired scans collections with TTL indexes and deletes documents whose DateTime field + expireAfterSeconds < now.
func (s *Store) ReapExpired(now time.Time) int64 {
	type ttlEv struct {
		db         string
		collection string
		deleted    int64
	}
	var events []ttlEv

	s.mu.Lock()
	var deleted int64
	for dbName, db := range s.dbs {
		for collName, coll := range db.colls {
			var ttlIdxs []*secondaryIndex
			for _, name := range coll.idxOrder {
				idx := coll.indexes[name]
				if idx.def.ExpireAfterSeconds != nil && len(idx.fields) == 1 {
					ttlIdxs = append(ttlIdxs, idx)
				}
			}
			if len(ttlIdxs) == 0 {
				continue
			}

			var expiredIDs []any
			seen := make(map[*record]struct{})
			for _, idx := range ttlIdxs {
				ttlDur := time.Duration(*idx.def.ExpireAfterSeconds) * time.Second
				field := idx.fields[0]
				for r := coll.head; r != nil; r = r.next {
					if _, dup := seen[r]; dup {
						continue
					}
					vals, exists, _ := extractFieldValues(r.doc, field)
					if !exists {
						continue
					}
					earliest, hasTime := earliestDateTime(vals)
					if hasTime && earliest.Add(ttlDur).Before(now) {
						seen[r] = struct{}{}
						if idVal, ok := r.doc.Get("_id"); ok {
							expiredIDs = append(expiredIDs, idVal)
						}
					}
				}
			}
			var collDeleted int64
			for _, idVal := range expiredIDs {
				if s.deleteByIDLocked(dbName, collName, idVal, true) {
					collDeleted++
					deleted++
				}
			}
			if collDeleted > 0 {
				events = append(events, ttlEv{
					db:         dbName,
					collection: collName,
					deleted:    collDeleted,
				})
			}
		}
	}
	s.mu.Unlock()

	for _, ev := range events {
		s.logger.Info("ttl.expired", fmt.Sprintf("expired %d TTL documents in %s.%s", ev.deleted, ev.db, ev.collection), map[string]any{
			"db":         ev.db,
			"collection": ev.collection,
			"deleted":    ev.deleted,
		})
	}
	return deleted
}

func earliestDateTime(vals []any) (time.Time, bool) {
	var earliest time.Time
	found := false
	for _, v := range expandCandidateValues(vals) {
		if t, ok := v.(time.Time); ok {
			if !found || t.Before(earliest) {
				earliest = t
				found = true
			}
		}
	}
	return earliest, found
}

// --- Index Management ---

func defaultIndexName(key Doc) string {
	parts := make([]string, 0, len(key)*2)
	for _, e := range key {
		dir := "1"
		if n, ok := asInt64(e.Value); ok {
			dir = strconv.FormatInt(n, 10)
		} else if s, ok := e.Value.(string); ok {
			dir = s
		}
		parts = append(parts, e.Key+"_"+dir)
	}
	return strings.Join(parts, "_")
}

func (s *Store) createIndexLocked(dbName, collName string, def IndexDef, logWAL bool) (before int, after int, err error) {
	if len(def.Key) == 0 {
		return 0, 0, &MongoError{Code: 67, CodeName: "CannotCreateIndex", Message: "index key cannot be empty"}
	}
	if def.ExpireAfterSeconds != nil {
		if *def.ExpireAfterSeconds < 0 {
			return 0, 0, &MongoError{Code: 67, CodeName: "CannotCreateIndex", Message: "expireAfterSeconds must be non-negative"}
		}
		if len(def.Key) != 1 || def.Key[0].Key == "_id" {
			return 0, 0, &MongoError{Code: 67, CodeName: "CannotCreateIndex", Message: "TTL index must be on a single non-_id field"}
		}
	}
	if def.Name == "" {
		def.Name = defaultIndexName(def.Key)
	}
	coll := s.ensureCollectionLocked(dbName, collName)
	before = 1 + len(coll.indexes)
	if def.Name == "_id_" {
		return before, before, nil
	}
	if _, exists := coll.indexes[def.Name]; exists {
		return before, before, nil
	}

	idx := newSecondaryIndex(IndexDef{
		Name:               def.Name,
		Key:                def.Key.Clone(),
		Unique:             def.Unique,
		ExpireAfterSeconds: cloneInt64Ptr(def.ExpireAfterSeconds),
	})
	for r := coll.head; r != nil; r = r.next {
		if err := idx.checkUnique(r.doc, nil, dbName, collName); err != nil {
			return before, before, err
		}
		idx.add(r)
	}

	coll.indexes[def.Name] = idx
	coll.idxOrder = append(coll.idxOrder, def.Name)
	after = 1 + len(coll.indexes)

	if logWAL && s.wal != nil {
		walDoc := Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "name", Value: idx.def.Name},
			{Key: "key", Value: idx.def.Key},
			{Key: "unique", Value: idx.def.Unique},
		}
		if idx.def.ExpireAfterSeconds != nil {
			walDoc = append(walDoc, Elem{Key: "expireAfterSeconds", Value: *idx.def.ExpireAfterSeconds})
		}
		if err := s.wal.Append(walOpCreateIndex, walDoc); err != nil {
			return before, after, err
		}
	}
	return before, after, nil
}

func (s *Store) CreateIndex(dbName, collName string, def IndexDef) (before int, after int, createdColl bool, err error) {
	idxName := def.Name
	if idxName == "" && len(def.Key) > 0 {
		idxName = defaultIndexName(def.Key)
	}
	s.mu.Lock()
	if db, ok := s.dbs[dbName]; !ok || db.colls[collName] == nil {
		createdColl = true
	}
	before, after, err = s.createIndexLocked(dbName, collName, def, true)
	collNowExists := s.collectionExistsLocked(dbName, collName)
	s.mu.Unlock()

	if createdColl && collNowExists {
		s.logger.Info("collection.created", fmt.Sprintf("created collection %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
		})
	}
	if err == nil && after > before {
		s.logger.Info("index.created", fmt.Sprintf("created index %q on %s.%s", idxName, dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
			"index":      idxName,
			"unique":     def.Unique,
		})
	}
	return before, after, createdColl, err
}

func (s *Store) ListIndexes(dbName, collName string) []IndexDef {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return nil
	}
	coll, ok := db.colls[collName]
	if !ok {
		return nil
	}
	return coll.listIndexDefs()
}

type droppedIndexInfo struct {
	name   string
	unique bool
}

func (s *Store) dropIndexLocked(dbName, collName, name string, logWAL bool) (int, []droppedIndexInfo, error) {
	db, ok := s.dbs[dbName]
	if !ok {
		return 0, nil, &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("ns not found %s.%s", dbName, collName)}
	}
	coll, ok := db.colls[collName]
	if !ok {
		return 0, nil, &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("ns not found %s.%s", dbName, collName)}
	}
	was := 1 + len(coll.indexes)
	if name == "_id_" {
		return was, nil, &MongoError{Code: 72, CodeName: "InvalidOptions", Message: "cannot drop _id index"}
	}
	if name == "*" {
		dropped := make([]droppedIndexInfo, 0, len(coll.idxOrder))
		for _, iname := range coll.idxOrder {
			if idx, ok := coll.indexes[iname]; ok {
				dropped = append(dropped, droppedIndexInfo{name: iname, unique: idx.def.Unique})
			}
			delete(coll.indexes, iname)
			if logWAL && s.wal != nil {
				_ = s.wal.Append(walOpDropIndex, Doc{
					{Key: "db", Value: dbName},
					{Key: "coll", Value: collName},
					{Key: "name", Value: iname},
				})
			}
		}
		coll.idxOrder = nil
		return was, dropped, nil
	}
	idx, exists := coll.indexes[name]
	if !exists {
		return was, nil, &MongoError{Code: 27, CodeName: "IndexNotFound", Message: fmt.Sprintf("index not found with name [%s]", name)}
	}
	dropped := []droppedIndexInfo{{name: name, unique: idx.def.Unique}}
	delete(coll.indexes, name)
	for i, n := range coll.idxOrder {
		if n == name {
			coll.idxOrder = append(coll.idxOrder[:i], coll.idxOrder[i+1:]...)
			break
		}
	}
	if logWAL && s.wal != nil {
		_ = s.wal.Append(walOpDropIndex, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "name", Value: name},
		})
	}
	return was, dropped, nil
}

func (s *Store) DropIndex(dbName, collName, name string) (int, error) {
	s.mu.Lock()
	was, dropped, err := s.dropIndexLocked(dbName, collName, name, true)
	s.mu.Unlock()
	if err == nil {
		for _, d := range dropped {
			s.logger.Info("index.dropped", fmt.Sprintf("dropped index %q on %s.%s", d.name, dbName, collName), map[string]any{
				"db":         dbName,
				"collection": collName,
				"index":      d.name,
				"unique":     d.unique,
			})
		}
	}
	return was, err
}
