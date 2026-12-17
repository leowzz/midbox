package mongo

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	Name   string
	Key    Doc
	Unique bool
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

// selectCandidates uses _id or a matching secondary index to narrow candidates in O(1)/O(k).
func (c *Collection) selectCandidates(filter Doc) []*record {
	if len(filter) == 0 {
		return c.allRecords()
	}

	// Fast path 1: direct _id lookup or _id $eq / $in
	if idCond, ok := filter.Get("_id"); ok {
		if idDoc, isDoc := idCond.(Doc); isDoc && isOperatorDoc(idDoc) {
			if eqVal, hasEq := idDoc.Get("$eq"); hasEq {
				if r, found := c.byID[canonicalKey(eqVal)]; found {
					return []*record{r}
				}
				return nil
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
					return out
				}
			}
		} else if _, isRx := idCond.(Regex); !isRx {
			if r, found := c.byID[canonicalKey(idCond)]; found {
				return []*record{r}
			}
			return nil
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
					return mapRecordsToSlice(idx.entries[canonicalKey(eqVal)])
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
						return out
					}
				}
				continue
			}
			if _, isRx := cond.(Regex); isRx {
				continue
			}
			return mapRecordsToSlice(idx.entries[canonicalKey(cond)])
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
			return mapRecordsToSlice(idx.entries[sb.String()])
		}
	}

	return c.allRecords()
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
		defs = append(defs, c.indexes[name].def)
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

// --- Server-Side Cursor Manager ---

type serverCursor struct {
	id       int64
	ns       string
	docs     []Doc
	pos      int
	lastUsed time.Time
}

type CursorManager struct {
	mu      sync.Mutex
	nextID  atomic.Int64
	cursors map[int64]*serverCursor
}

func newCursorManager() *CursorManager {
	cm := &CursorManager{
		cursors: make(map[int64]*serverCursor),
	}
	cm.nextID.Store(1000)
	return cm
}

// Create slices the first batch and registers a server cursor if more docs remain.
// batchSize < 0 means omitted (defaults to 101); batchSize == 0 explicitly returns an
// empty firstBatch with an open cursor whenever docs remain and !singleBatch.
func (cm *CursorManager) Create(ns string, docs []Doc, batchSize int, singleBatch bool) ([]Doc, int64) {
	if batchSize < 0 {
		batchSize = 101 // MongoDB default first batch size
	}
	if batchSize == 0 {
		if len(docs) == 0 || singleBatch {
			return []Doc{}, 0
		}
		id := cm.nextID.Add(1)
		cm.mu.Lock()
		cm.cursors[id] = &serverCursor{
			id:       id,
			ns:       ns,
			docs:     docs,
			pos:      0,
			lastUsed: time.Now(),
		}
		cm.mu.Unlock()
		return []Doc{}, id
	}
	if len(docs) <= batchSize || singleBatch {
		if singleBatch && len(docs) > batchSize {
			return docs[:batchSize], 0
		}
		return docs, 0
	}

	id := cm.nextID.Add(1)
	first := docs[:batchSize]
	rem := docs[batchSize:]
	cm.mu.Lock()
	cm.cursors[id] = &serverCursor{
		id:       id,
		ns:       ns,
		docs:     rem,
		pos:      0,
		lastUsed: time.Now(),
	}
	cm.mu.Unlock()
	return first, id
}

// GetMore returns the next batch and remaining cursorID (0 when exhausted).
func (cm *CursorManager) GetMore(id int64, batchSize int) (batch []Doc, ns string, remainingID int64, ok bool) {
	if batchSize <= 0 {
		batchSize = 101
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	c, exists := cm.cursors[id]
	if !exists {
		return nil, "", 0, false
	}
	c.lastUsed = time.Now()
	ns = c.ns
	rem := len(c.docs) - c.pos
	if rem <= 0 {
		delete(cm.cursors, id)
		return []Doc{}, ns, 0, true
	}
	take := batchSize
	if take > rem {
		take = rem
	}
	batch = c.docs[c.pos : c.pos+take]
	c.pos += take
	if c.pos >= len(c.docs) {
		delete(cm.cursors, id)
		return batch, ns, 0, true
	}
	return batch, ns, id, true
}

// Kill deletes the specified cursor IDs.
func (cm *CursorManager) Kill(ids []int64) (killed []int64, notFound []int64) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for _, id := range ids {
		if _, ok := cm.cursors[id]; ok {
			delete(cm.cursors, id)
			killed = append(killed, id)
		} else {
			notFound = append(notFound, id)
		}
	}
	return killed, notFound
}

// Sweep removes cursors idle longer than maxIdle.
func (cm *CursorManager) Sweep(maxIdle time.Duration) {
	cutoff := time.Now().Add(-maxIdle)
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for id, c := range cm.cursors {
		if c.lastUsed.Before(cutoff) {
			delete(cm.cursors, id)
		}
	}
}

// --- Main Document Store ---

// Store is the thread-safe multi-DB MongoDB document engine backed by WAL + snapshots.
type Store struct {
	mu      sync.RWMutex
	dbs     map[string]*Database
	wal     *WAL
	cursors *CursorManager
}

func newStore(wal *WAL) *Store {
	return &Store{
		dbs:     make(map[string]*Database),
		wal:     wal,
		cursors: newCursorManager(),
	}
}

// Recover loads any persisted snapshot and replays subsequent WAL entries.
func (s *Store) Recover() error {
	if s.wal == nil {
		return nil
	}
	if snap, ok, err := s.wal.LoadSnapshot(); err != nil {
		return err
	} else if ok {
		s.loadSnapshotDoc(snap)
	}

	return s.wal.Replay(func(op byte, payload Doc) error {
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
			_, _, _ = s.createIndexLocked(dbName, collName, def, false)
		case walOpDropIndex:
			_, _ = s.dropIndexLocked(dbName, collName, payload.String("name", ""), false)
		}
		return nil
	})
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
					idx := newSecondaryIndex(IndexDef{
						Name:   iName,
						Key:    iKey,
						Unique: iDoc.Bool("unique", false),
					})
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
				idxsArr = append(idxsArr, Doc{
					{Key: "name", Value: idx.def.Name},
					{Key: "key", Value: idx.def.Key.Clone()},
					{Key: "unique", Value: idx.def.Unique},
				})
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
		{Key: "databases", Value: dbsArr},
	}
}

// Compact atomically writes a full snapshot of the entire store and truncates the WAL.
// Holds s.mu.Lock across snapshot build + WAL truncation so concurrent writes cannot be lost.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return nil
	}
	snap := s.buildSnapshotDocLocked()
	return s.wal.Compact(snap)
}

func (s *Store) ensureDBLocked(name string) *Database {
	db, ok := s.dbs[name]
	if !ok {
		db = newDatabase(name)
		s.dbs[name] = db
	}
	return db
}

func (s *Store) ensureCollectionLocked(dbName, collName string) *Collection {
	db := s.ensureDBLocked(dbName)
	coll, ok := db.colls[collName]
	if !ok {
		coll = newCollection(collName)
		db.colls[collName] = coll
	}
	return coll
}

// --- Read & Write Operations ---

type DBInfo struct {
	Name        string
	Collections int
	Documents   int64
	SizeOnDisk  int64
}

func (s *Store) ListDatabases() []DBInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]DBInfo, 0, len(s.dbs))
	for name, db := range s.dbs {
		var docs, size int64
		for _, c := range db.colls {
			docs += c.count
			size += c.dataBytes
		}
		out = append(out, DBInfo{
			Name:        name,
			Collections: len(db.colls),
			Documents:   docs,
			SizeOnDisk:  size,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

type CollInfo struct {
	Name        string
	Count       int64
	IndexCount  int
	DataBytes   int64
	AvgObjBytes int64
}

func (s *Store) ListCollections(dbName string) []CollInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return []CollInfo{}
	}
	out := make([]CollInfo, 0, len(db.colls))
	for name, c := range db.colls {
		var avg int64
		if c.count > 0 {
			avg = c.dataBytes / c.count
		}
		out = append(out, CollInfo{
			Name:        name,
			Count:       c.count,
			IndexCount:  1 + len(c.indexes),
			DataBytes:   c.dataBytes,
			AvgObjBytes: avg,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Store) CreateCollection(dbName, collName string) error {
	if dbName == "" || collName == "" {
		return &MongoError{Code: 73, CodeName: "InvalidNamespace", Message: "invalid database or collection name"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	db := s.ensureDBLocked(dbName)
	if _, exists := db.colls[collName]; exists {
		return nil // idempotent
	}
	db.colls[collName] = newCollection(collName)
	if s.wal != nil {
		return s.wal.Append(walOpCreateColl, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
		})
	}
	return nil
}

func (s *Store) DropCollection(dbName, collName string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return false, nil
	}
	if _, exists := db.colls[collName]; !exists {
		return false, nil
	}
	delete(db.colls, collName)
	if len(db.colls) == 0 {
		delete(s.dbs, dbName)
	}
	if s.wal != nil {
		if err := s.wal.Append(walOpDropColl, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
		}); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (s *Store) DropDatabase(dbName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dbs, dbName)
	if s.wal != nil {
		return s.wal.Append(walOpDropDB, Doc{{Key: "db", Value: dbName}})
	}
	return nil
}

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
	oldSize := rec.size
	rec.doc = nextDoc
	rec.size = estimateDocSize(nextDoc)
	coll.dataBytes += int64(rec.size - oldSize)
	for _, name := range coll.idxOrder {
		coll.indexes[name].add(rec)
	}
	if logWAL && s.wal != nil {
		return s.wal.Append(walOpReplace, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "doc", Value: nextDoc},
		})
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
	defer s.mu.Unlock()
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
	return inserted, writeErrs
}

// InsertOne inserts a single document and returns the stored copy (with generated _id if absent).
func (s *Store) InsertOne(dbName, collName string, raw Doc) (Doc, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	doc := raw.Clone()
	if !doc.Has("_id") {
		doc = append(Doc{{Key: "_id", Value: NewObjectID()}}, doc...)
	}
	if err := s.insertOneLocked(dbName, collName, doc, true); err != nil {
		return nil, err
	}
	return doc, nil
}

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

type UpdateSpec struct {
	Filter         Doc
	Update         Doc
	UpdatePipeline []any
	Upsert         bool
	Multi          bool
}

func applyUpdateOrPipeline(orig Doc, update Doc, pipeline []any, isUpsert bool) (Doc, bool, error) {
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
	return ApplyUpdate(orig, update, isUpsert)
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
		nextDoc, _, err := applyUpdateOrPipeline(base, spec.Update, spec.UpdatePipeline, true)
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
		nextDoc, changed, err := applyUpdateOrPipeline(rec.doc, spec.Update, spec.UpdatePipeline, false)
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
		nextDoc, _, err := applyUpdateOrPipeline(base, opts.Update, opts.UpdatePipeline, true)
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

	nextDoc, changed, err := applyUpdateOrPipeline(oldDoc, opts.Update, opts.UpdatePipeline, false)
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
	s.mu.RLock()
	defer s.mu.RUnlock()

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

	return RunPipeline(docs, pipeline, lookup)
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
		Name:   def.Name,
		Key:    def.Key.Clone(),
		Unique: def.Unique,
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
		if err := s.wal.Append(walOpCreateIndex, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
			{Key: "name", Value: idx.def.Name},
			{Key: "key", Value: idx.def.Key},
			{Key: "unique", Value: idx.def.Unique},
		}); err != nil {
			return before, after, err
		}
	}
	return before, after, nil
}

func (s *Store) CreateIndex(dbName, collName string, def IndexDef) (before int, after int, createdColl bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if db, ok := s.dbs[dbName]; !ok || db.colls[collName] == nil {
		createdColl = true
	}
	before, after, err = s.createIndexLocked(dbName, collName, def, true)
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

func (s *Store) dropIndexLocked(dbName, collName, name string, logWAL bool) (int, error) {
	db, ok := s.dbs[dbName]
	if !ok {
		return 0, &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("ns not found %s.%s", dbName, collName)}
	}
	coll, ok := db.colls[collName]
	if !ok {
		return 0, &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("ns not found %s.%s", dbName, collName)}
	}
	was := 1 + len(coll.indexes)
	if name == "_id_" {
		return was, &MongoError{Code: 72, CodeName: "InvalidOptions", Message: "cannot drop _id index"}
	}
	if name == "*" {
		for _, iname := range coll.idxOrder {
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
		return was, nil
	}
	if _, exists := coll.indexes[name]; !exists {
		return was, &MongoError{Code: 27, CodeName: "IndexNotFound", Message: fmt.Sprintf("index not found with name [%s]", name)}
	}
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
	return was, nil
}

func (s *Store) DropIndex(dbName, collName, name string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropIndexLocked(dbName, collName, name, true)
}

// --- Stats ---

type StoreStats struct {
	Databases   int
	Collections int
	Documents   int64
	Indexes     int
	DataBytes   int64
}

func (s *Store) Stats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var st StoreStats
	st.Databases = len(s.dbs)
	for _, db := range s.dbs {
		st.Collections += len(db.colls)
		for _, c := range db.colls {
			st.Documents += c.count
			st.Indexes += 1 + len(c.indexes)
			st.DataBytes += c.dataBytes
		}
	}
	return st
}

func (s *Store) DBStats(dbName string) (collections int, docs int64, indexes int, dataBytes int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return 0, 0, 0, 0
	}
	collections = len(db.colls)
	for _, c := range db.colls {
		docs += c.count
		indexes += 1 + len(c.indexes)
		dataBytes += c.dataBytes
	}
	return
}

func (s *Store) CollStats(dbName, collName string) (CollInfo, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, ok := s.dbs[dbName]
	if !ok {
		return CollInfo{}, false
	}
	c, ok := db.colls[collName]
	if !ok {
		return CollInfo{}, false
	}
	var avg int64
	if c.count > 0 {
		avg = c.dataBytes / c.count
	}
	return CollInfo{
		Name:        c.name,
		Count:       c.count,
		IndexCount:  1 + len(c.indexes),
		DataBytes:   c.dataBytes,
		AvgObjBytes: avg,
	}, true
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
