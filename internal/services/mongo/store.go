package mongo

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leo/midbox/internal/core"
)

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
	logger  *core.ServiceLogger

	reaperMu      sync.Mutex
	reaperStarted bool
	reaperClosed  bool
	reaperStop    chan struct{}
	reaperWG      sync.WaitGroup
}

func newStore(wal *WAL) *Store {
	return &Store{
		dbs:     make(map[string]*Database),
		wal:     wal,
		cursors: newCursorManager(),
	}
}

// Close stops background store workers (such as the TTL reaper) cleanly.
func (s *Store) Close() {
	s.reaperMu.Lock()
	if s.reaperClosed {
		s.reaperMu.Unlock()
		return
	}
	s.reaperClosed = true
	stopCh := s.reaperStop
	s.reaperMu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	s.reaperWG.Wait()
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
	db := s.ensureDBLocked(dbName)
	if _, exists := db.colls[collName]; exists {
		s.mu.Unlock()
		return nil // idempotent
	}
	db.colls[collName] = newCollection(collName)
	var err error
	if s.wal != nil {
		err = s.wal.Append(walOpCreateColl, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
		})
	}
	s.mu.Unlock()
	if err == nil {
		s.logger.Info("collection.created", fmt.Sprintf("created collection %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
		})
	}
	return err
}

func (s *Store) DropCollection(dbName, collName string) (bool, error) {
	s.mu.Lock()
	db, ok := s.dbs[dbName]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	if _, exists := db.colls[collName]; !exists {
		s.mu.Unlock()
		return false, nil
	}
	delete(db.colls, collName)
	if len(db.colls) == 0 {
		delete(s.dbs, dbName)
	}
	var err error
	if s.wal != nil {
		err = s.wal.Append(walOpDropColl, Doc{
			{Key: "db", Value: dbName},
			{Key: "coll", Value: collName},
		})
	}
	s.mu.Unlock()
	if err == nil {
		s.logger.Info("collection.dropped", fmt.Sprintf("dropped collection %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
		})
	}
	return true, err
}

func (s *Store) DropDatabase(dbName string) error {
	s.mu.Lock()
	delete(s.dbs, dbName)
	var err error
	if s.wal != nil {
		err = s.wal.Append(walOpDropDB, Doc{{Key: "db", Value: dbName}})
	}
	s.mu.Unlock()
	if err == nil {
		s.logger.Info("database.dropped", fmt.Sprintf("dropped database %q", dbName), map[string]any{
			"db": dbName,
		})
	}
	return err
}

func (s *Store) renameCollectionLocked(srcDB, srcColl, dstDB, dstColl string, dropTarget bool, logWAL bool) error {
	if srcDB == "" || srcColl == "" || dstDB == "" || dstColl == "" {
		return &MongoError{Code: 73, CodeName: "InvalidNamespace", Message: "invalid source or target namespace"}
	}
	if srcDB == dstDB && srcColl == dstColl {
		return &MongoError{Code: 48, CodeName: "NamespaceExists", Message: "cannot rename collection to itself"}
	}
	sdb, ok := s.dbs[srcDB]
	if !ok {
		return &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("source namespace does not exist: %s.%s", srcDB, srcColl)}
	}
	coll, ok := sdb.colls[srcColl]
	if !ok {
		return &MongoError{Code: 26, CodeName: "NamespaceNotFound", Message: fmt.Sprintf("source namespace does not exist: %s.%s", srcDB, srcColl)}
	}
	if ddb, ok := s.dbs[dstDB]; ok {
		if _, exists := ddb.colls[dstColl]; exists && !dropTarget {
			return &MongoError{Code: 48, CodeName: "NamespaceExists", Message: fmt.Sprintf("target namespace exists: %s.%s", dstDB, dstColl)}
		}
	}

	delete(sdb.colls, srcColl)
	if len(sdb.colls) == 0 && srcDB != dstDB {
		delete(s.dbs, srcDB)
	}
	ddb := s.ensureDBLocked(dstDB)
	coll.name = dstColl
	ddb.colls[dstColl] = coll

	if logWAL && s.wal != nil {
		return s.wal.Append(walOpRenameColl, Doc{
			{Key: "srcDB", Value: srcDB},
			{Key: "srcColl", Value: srcColl},
			{Key: "dstDB", Value: dstDB},
			{Key: "dstColl", Value: dstColl},
			{Key: "dropTarget", Value: dropTarget},
		})
	}
	return nil
}

// RenameCollection renames srcDB.srcColl to dstDB.dstColl, optionally dropping an existing target.
func (s *Store) RenameCollection(srcDB, srcColl, dstDB, dstColl string, dropTarget bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renameCollectionLocked(srcDB, srcColl, dstDB, dstColl, dropTarget, true)
}

func (s *Store) collectionExistsLocked(dbName, collName string) bool {
	db, ok := s.dbs[dbName]
	if !ok {
		return false
	}
	_, exists := db.colls[collName]
	return exists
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
