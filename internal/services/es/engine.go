package es

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/leo/midbox/internal/core"
)

// IndexSummary provides lightweight metadata for /_cat/indices and UI inspection.
type IndexSummary struct {
	Name        string   `json:"name"`
	UUID        string   `json:"uuid"`
	Health      string   `json:"health"`
	Status      string   `json:"status"`
	DocsCount   int64    `json:"docs_count"`
	SizeBytes   int64    `json:"size_bytes"`
	FieldsCount int      `json:"fields_count"`
	Aliases     []string `json:"aliases"`
	CreatedAt   string   `json:"created_at"`
}

type scrollContext struct {
	id          string
	hits        []map[string]any
	offset      int
	batchSize   int
	totalHits   int
	relation    string
	maxScore    any
	shardsTotal int
	ttl         time.Duration
	expiresAt   time.Time
}

// ReindexResult summarizes the outcome of a POST /_reindex operation.
type ReindexResult struct {
	Total            int64
	Created          int64
	Updated          int64
	VersionConflicts int64
	Failures         []map[string]any
	Aborted          bool
}

// Engine manages multiple inverted indices, aliases, and WAL/Snapshot persistence.
type Engine struct {
	mu          sync.RWMutex
	compactMu   sync.RWMutex // RLock for write+WAL append; Lock for snapshot+WAL truncation
	clusterName string
	clusterUUID string
	autoCreate  bool
	defaultSize int

	indices map[string]*Index
	aliases map[string]map[string]struct{} // alias -> set of index names
	wal     *walStorage
	logger  *core.ServiceLogger

	scrollMu      sync.Mutex
	scrolls       map[string]*scrollContext
	scrollStopCh  chan struct{}
	scrollDoneCh  chan struct{}
	scrollCleanup time.Duration
	closeOnce     sync.Once
}

// OpenEngine initializes the embedded ES engine and restores persisted state from dataDir.
func OpenEngine(dataDir, clusterName string, autoCreate bool, defaultSize int, fsync string) (*Engine, error) {
	return openEngineWithLogger(dataDir, clusterName, autoCreate, defaultSize, fsync, nil)
}

func openEngineWithLogger(dataDir, clusterName string, autoCreate bool, defaultSize int, fsync string, logger *core.ServiceLogger) (*Engine, error) {
	if clusterName == "" {
		clusterName = "midbox-es"
	}
	if defaultSize <= 0 {
		defaultSize = 10
	}

	var wal *walStorage
	if dataDir != "" {
		var err error
		wal, err = openWAL(dataDir, fsync)
		if err != nil {
			return nil, err
		}
	}

	e := &Engine{
		clusterName:   clusterName,
		clusterUUID:   generateUUID(),
		autoCreate:    autoCreate,
		defaultSize:   defaultSize,
		indices:       make(map[string]*Index),
		aliases:       make(map[string]map[string]struct{}),
		wal:           wal,
		logger:        logger,
		scrolls:       make(map[string]*scrollContext),
		scrollStopCh:  make(chan struct{}),
		scrollDoneCh:  make(chan struct{}),
		scrollCleanup: 5 * time.Second,
	}

	if wal != nil {
		replayStart := time.Now()
		var replayedOps int
		snap, err := wal.LoadSnapshot()
		if err != nil {
			_ = wal.Close()
			return nil, err
		}
		var snapWALSeq int64
		if snap != nil {
			snapWALSeq = snap.WALSeq
			wal.AdvanceSeq(snapWALSeq)
			e.restoreSnapshot(snap)
		}
		if err := wal.ReplayWAL(func(rec walRecord) {
			if rec.WALSeq > 0 {
				wal.AdvanceSeq(rec.WALSeq)
				if snapWALSeq > 0 && rec.WALSeq <= snapWALSeq {
					return
				}
			}
			replayedOps++
			e.replayRecord(rec)
		}); err != nil {
			_ = wal.Close()
			return nil, err
		}
		recoveredDocs := e.TotalDocs()
		recoveredIndices := len(e.indices)
		if recoveredDocs > 0 || replayedOps > 0 {
			e.logger.Info("wal.replayed", fmt.Sprintf("recovered %d indices (%d docs) from WAL/snapshot", recoveredIndices, recoveredDocs), map[string]any{
				"indices":     recoveredIndices,
				"docs":        recoveredDocs,
				"duration_ms": time.Since(replayStart).Milliseconds(),
			})
		}
	}

	go e.scrollCleanupLoop()
	return e, nil
}

func (e *Engine) scrollCleanupLoop() {
	defer close(e.scrollDoneCh)
	interval := e.scrollCleanup
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			e.purgeExpiredScrolls(time.Now())
		case <-e.scrollStopCh:
			return
		}
	}
}

func (e *Engine) purgeExpiredScrolls(now time.Time) int {
	e.scrollMu.Lock()
	defer e.scrollMu.Unlock()
	removed := 0
	for id, sc := range e.scrolls {
		if !sc.expiresAt.After(now) {
			delete(e.scrolls, id)
			removed++
		}
	}
	return removed
}

func (e *Engine) restoreSnapshot(snap *clusterSnapshot) {
	for alias, targets := range snap.Aliases {
		set := make(map[string]struct{}, len(targets))
		for _, t := range targets {
			set[t] = struct{}{}
		}
		e.aliases[alias] = set
	}
	for _, is := range snap.Indices {
		created := time.UnixMilli(is.CreatedAt).UTC()
		idx := newIndex(is.Name, is.UUID, created, is.Settings, is.Mapping)
		idx.seqNo = is.SeqNo
		for _, d := range is.Docs {
			_, _, _, _ = idx.IndexDoc(d.ID, d.Source, false, d.Version, d.SeqNo)
		}
		e.indices[is.Name] = idx
	}
}

func (e *Engine) replayRecord(rec walRecord) {
	switch rec.Op {
	case "create_index":
		if _, exists := e.indices[rec.Index]; !exists {
			created := time.UnixMilli(rec.Created).UTC()
			idx := newIndex(rec.Index, rec.UUID, created, rec.Settings, rec.Mapping)
			e.indices[rec.Index] = idx
		}
	case "delete_index":
		delete(e.indices, rec.Index)
		for alias, set := range e.aliases {
			delete(set, rec.Index)
			if len(set) == 0 {
				delete(e.aliases, alias)
			}
		}
	case "put_mapping":
		if idx, ok := e.indices[rec.Index]; ok && rec.Mapping != nil {
			idx.mu.Lock()
			idx.mapping = rec.Mapping.Clone()
			idx.mu.Unlock()
		}
	case "put_settings":
		if idx, ok := e.indices[rec.Index]; ok && rec.Settings != nil {
			idx.mu.Lock()
			idx.settings = deepCloneMap(rec.Settings)
			idx.mu.Unlock()
		}
	case "index_doc":
		idx, ok := e.indices[rec.Index]
		if !ok {
			idx = newIndex(rec.Index, "", time.Now().UTC(), nil, nil)
			e.indices[rec.Index] = idx
		}
		_, _, _, _ = idx.IndexDoc(rec.DocID, rec.Source, false, rec.Version, rec.SeqNo)
	case "delete_doc":
		if idx, ok := e.indices[rec.Index]; ok {
			idx.DeleteDoc(rec.DocID)
		}
	case "set_aliases":
		e.aliases = make(map[string]map[string]struct{}, len(rec.Aliases))
		for alias, targets := range rec.Aliases {
			set := make(map[string]struct{}, len(targets))
			for _, t := range targets {
				set[t] = struct{}{}
			}
			e.aliases[alias] = set
		}
	}
}

func (e *Engine) buildSnapshot() *clusterSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	names := make([]string, 0, len(e.indices))
	for name := range e.indices {
		names = append(names, name)
	}
	sort.Strings(names)

	var walSeq int64
	if e.wal != nil {
		walSeq = e.wal.LastSeq()
	}
	snap := &clusterSnapshot{
		Version: 1,
		WALSeq:  walSeq,
		SavedAt: time.Now().UTC().UnixMilli(),
		Aliases: e.aliasesToMapLocked(),
		Indices: make([]indexSnapshot, 0, len(names)),
	}
	for _, name := range names {
		snap.Indices = append(snap.Indices, e.indices[name].Snapshot())
	}
	return snap
}

func (e *Engine) aliasesToMapLocked() map[string][]string {
	if len(e.aliases) == 0 {
		return nil
	}
	out := make(map[string][]string, len(e.aliases))
	for alias, set := range e.aliases {
		if len(set) == 0 {
			continue
		}
		targets := make([]string, 0, len(set))
		for t := range set {
			targets = append(targets, t)
		}
		sort.Strings(targets)
		out[alias] = targets
	}
	return out
}

// Compact writes an atomic snapshot.json and truncates wal.jsonl safely serialized with writers.
func (e *Engine) Compact() error {
	if e.wal == nil {
		return nil
	}
	start := time.Now()
	e.compactMu.Lock()
	snap := e.buildSnapshot()
	err := e.wal.Compact(snap)
	bytes := e.wal.Size()
	e.compactMu.Unlock()
	if err == nil {
		e.logCompacted(snap, bytes, time.Since(start))
	}
	return err
}

func (e *Engine) maybeCompact() {
	if e.wal == nil || !e.wal.NeedsCompact() {
		return
	}
	start := time.Now()
	e.compactMu.Lock()
	if !e.wal.NeedsCompact() {
		e.compactMu.Unlock()
		return
	}
	snap := e.buildSnapshot()
	err := e.wal.Compact(snap)
	bytes := e.wal.Size()
	e.compactMu.Unlock()
	if err == nil {
		e.logCompacted(snap, bytes, time.Since(start))
	}
}

func (e *Engine) logCompacted(snap *clusterSnapshot, bytes int64, dur time.Duration) {
	if !e.logger.Active() || snap == nil {
		return
	}
	var docs int64
	for _, is := range snap.Indices {
		docs += int64(len(is.Docs))
	}
	e.logger.Info("wal.compacted", fmt.Sprintf("compacted WAL (%d indices, %d docs, %d bytes)", len(snap.Indices), docs, bytes), map[string]any{
		"indices":     len(snap.Indices),
		"docs":        docs,
		"bytes":       bytes,
		"duration_ms": dur.Milliseconds(),
	})
}

// Close flushes/compacts persistence and releases resources.
func (e *Engine) Close() error {
	var walErr error
	e.closeOnce.Do(func() {
		if e.scrollStopCh != nil {
			close(e.scrollStopCh)
			<-e.scrollDoneCh
		}
		if e.wal != nil {
			walErr = e.wal.Close()
		}
	})
	return walErr
}

func (e *Engine) StorageBytes() int64 {
	if e.wal != nil {
		return e.wal.Size()
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	var total int64
	for _, idx := range e.indices {
		total += idx.SizeBytes()
	}
	return total
}

func (e *Engine) TotalDocs() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var total int64
	for _, idx := range e.indices {
		total += idx.Count()
	}
	return total
}

func (e *Engine) IndexCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.indices)
}
