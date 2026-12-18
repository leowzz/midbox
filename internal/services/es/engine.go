package es

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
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
		if snap != nil {
			e.restoreSnapshot(snap)
		}
		if err := wal.ReplayWAL(func(rec walRecord) {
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

	snap := &clusterSnapshot{
		Version: 1,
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

func validateIndexName(name string) error {
	if name == "" {
		return fmt.Errorf("invalid_index_name_exception: index name cannot be empty")
	}
	if strings.HasPrefix(name, "_") || strings.HasPrefix(name, "-") || strings.HasPrefix(name, "+") {
		return fmt.Errorf("invalid_index_name_exception: index [%s] must not start with '_', '-', or '+'", name)
	}
	if strings.ContainsAny(name, " /\\*?\"<>|,") {
		return fmt.Errorf("invalid_index_name_exception: index [%s] contains invalid characters", name)
	}
	if strings.ToLower(name) != name {
		return fmt.Errorf("invalid_index_name_exception: index [%s] must be lowercase", name)
	}
	return nil
}

// CreateIndex creates a new index with optional settings, mappings, and aliases.
func (e *Engine) CreateIndex(name string, settings map[string]any, mappings map[string]any, aliases map[string]any) (*Index, error) {
	e.compactMu.RLock()
	defer e.compactMu.RUnlock()
	return e.createIndexRLocked(name, settings, mappings, aliases, false)
}

func (e *Engine) createIndexRLocked(name string, settings map[string]any, mappings map[string]any, aliases map[string]any, autoCreated bool) (*Index, error) {
	if err := validateIndexName(name); err != nil {
		return nil, err
	}

	e.mu.Lock()
	if _, exists := e.indices[name]; exists {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: index [%s] already exists", ErrIndexExists, name)
	}

	now := time.Now().UTC()
	uuid := generateUUID()
	mergedSettings := defaultIndexSettings(name, uuid, now)
	if len(settings) > 0 {
		if inner, ok := settings["index"].(map[string]any); ok {
			deepMergeMap(mergedSettings["index"].(map[string]any), inner)
		} else {
			deepMergeMap(mergedSettings["index"].(map[string]any), settings)
		}
	}

	mapping := newIndexMapping()
	if len(mappings) > 0 {
		mapping.MergeFromRaw(mappings)
	}
	mappingSnap := mapping.Clone()
	settingsSnap := deepCloneMap(mergedSettings)

	idx := newIndex(name, uuid, now, mergedSettings, mapping)
	e.indices[name] = idx

	aliasChanged := false
	for alias := range aliases {
		if alias == "" {
			continue
		}
		if e.aliases[alias] == nil {
			e.aliases[alias] = make(map[string]struct{})
		}
		e.aliases[alias][name] = struct{}{}
		aliasChanged = true
	}
	var aliasSnap map[string][]string
	if aliasChanged {
		aliasSnap = e.aliasesToMapLocked()
	}
	e.mu.Unlock()

	if e.wal != nil {
		_ = e.wal.Append(walRecord{
			Op:       "create_index",
			Index:    name,
			UUID:     uuid,
			Created:  now.UnixMilli(),
			Settings: settingsSnap,
			Mapping:  mappingSnap,
		})
		if aliasChanged {
			_ = e.wal.Append(walRecord{
				Op:      "set_aliases",
				Aliases: aliasSnap,
			})
		}
	}
	e.logger.Info("index.created", fmt.Sprintf("created index %q", name), map[string]any{
		"index":        name,
		"auto_created": autoCreated,
	})
	return idx, nil
}

// DeleteIndex deletes one or more indices matching a comma-separated / wildcard pattern.
func (e *Engine) DeleteIndex(pattern string) ([]string, error) {
	e.compactMu.RLock()
	defer e.compactMu.RUnlock()

	targets, err := e.ResolveIndices(pattern, false)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: no such index [%s]", ErrIndexNotFound, pattern)
	}

	deleted := make([]string, 0, len(targets))
	e.mu.Lock()
	for _, idx := range targets {
		if _, ok := e.indices[idx.name]; ok {
			delete(e.indices, idx.name)
			deleted = append(deleted, idx.name)
			for alias, set := range e.aliases {
				delete(set, idx.name)
				if len(set) == 0 {
					delete(e.aliases, alias)
				}
			}
		}
	}
	e.mu.Unlock()

	if e.wal != nil {
		for _, name := range deleted {
			_ = e.wal.Append(walRecord{
				Op:    "delete_index",
				Index: name,
			})
		}
	}
	for _, name := range deleted {
		e.logger.Info("index.deleted", fmt.Sprintf("deleted index %q", name), map[string]any{
			"index": name,
		})
	}
	return deleted, nil
}

func (e *Engine) IndexExists(name string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if _, ok := e.indices[name]; ok {
		return true
	}
	if set, ok := e.aliases[name]; ok && len(set) > 0 {
		return true
	}
	return false
}

// ResolveIndices resolves a comma-separated pattern (supporting aliases, wildcards, and -exclusions).
func (e *Engine) ResolveIndices(pattern string, allowEmpty bool) ([]*Index, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	p := strings.TrimSpace(pattern)
	if p == "" || p == "*" || p == "_all" {
		names := make([]string, 0, len(e.indices))
		for n := range e.indices {
			names = append(names, n)
		}
		sort.Strings(names)
		out := make([]*Index, 0, len(names))
		for _, n := range names {
			out = append(out, e.indices[n])
		}
		return out, nil
	}

	parts := strings.Split(p, ",")
	included := make(map[string]struct{})
	excluded := make(map[string]struct{})

	for _, raw := range parts {
		tok := strings.TrimSpace(raw)
		if tok == "" {
			continue
		}
		isExclude := false
		if strings.HasPrefix(tok, "-") {
			isExclude = true
			tok = tok[1:]
		}
		if strings.ContainsAny(tok, "*?") || tok == "_all" {
			for n := range e.indices {
				if matchGlob(tok, n) {
					if isExclude {
						excluded[n] = struct{}{}
					} else {
						included[n] = struct{}{}
					}
				}
			}
			for alias, set := range e.aliases {
				if matchGlob(tok, alias) {
					for n := range set {
						if _, ok := e.indices[n]; ok {
							if isExclude {
								excluded[n] = struct{}{}
							} else {
								included[n] = struct{}{}
							}
						}
					}
				}
			}
			continue
		}

		// Exact index or alias match.
		matched := false
		if _, ok := e.indices[tok]; ok {
			if isExclude {
				excluded[tok] = struct{}{}
			} else {
				included[tok] = struct{}{}
			}
			matched = true
		}
		if set, ok := e.aliases[tok]; ok && len(set) > 0 {
			for n := range set {
				if _, exists := e.indices[n]; exists {
					if isExclude {
						excluded[n] = struct{}{}
					} else {
						included[n] = struct{}{}
					}
					matched = true
				}
			}
		}
		if !matched && !isExclude && !allowEmpty {
			return nil, fmt.Errorf("%w: no such index [%s]", ErrIndexNotFound, tok)
		}
	}

	names := make([]string, 0, len(included))
	for n := range included {
		if _, ex := excluded[n]; !ex {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	out := make([]*Index, 0, len(names))
	for _, n := range names {
		if idx, ok := e.indices[n]; ok {
			out = append(out, idx)
		}
	}
	return out, nil
}

// resolveWriteTarget resolves a single index name or single-target alias for write operations.
func (e *Engine) resolveWriteTarget(name string, autoCreate bool) (*Index, error) {
	e.mu.RLock()
	if idx, ok := e.indices[name]; ok {
		e.mu.RUnlock()
		return idx, nil
	}
	if set, ok := e.aliases[name]; ok && len(set) > 0 {
		if len(set) > 1 {
			e.mu.RUnlock()
			return nil, fmt.Errorf("illegal_argument_exception: alias [%s] has more than one index associated with it", name)
		}
		for target := range set {
			if idx, ok2 := e.indices[target]; ok2 {
				e.mu.RUnlock()
				return idx, nil
			}
		}
	}
	e.mu.RUnlock()

	if !autoCreate {
		return nil, fmt.Errorf("%w: no such index [%s]", ErrIndexNotFound, name)
	}
	idx, err := e.createIndexRLocked(name, nil, nil, nil, true)
	if err != nil {
		// Handle concurrent creation race cleanly.
		if errors.Is(err, ErrIndexExists) {
			e.mu.RLock()
			existing := e.indices[name]
			e.mu.RUnlock()
			if existing != nil {
				return existing, nil
			}
		}
		return nil, err
	}
	return idx, nil
}

func (e *Engine) PutMapping(indexName string, raw map[string]any) error {
	e.compactMu.RLock()
	defer e.compactMu.RUnlock()

	indices, err := e.ResolveIndices(indexName, false)
	if err != nil {
		return err
	}
	for _, idx := range indices {
		idx.PutMapping(raw)
		if e.wal != nil {
			_ = e.wal.Append(walRecord{
				Op:      "put_mapping",
				Index:   idx.name,
				Mapping: idx.GetMapping(),
			})
		}
	}
	return nil
}

// PutSettings merges settings into matching indices and persists them to WAL.
func (e *Engine) PutSettings(indexPattern string, raw map[string]any) error {
	e.compactMu.RLock()
	defer e.compactMu.RUnlock()

	indices, err := e.ResolveIndices(indexPattern, false)
	if err != nil {
		return err
	}
	if len(indices) == 0 {
		return fmt.Errorf("%w: no such index [%s]", ErrIndexNotFound, indexPattern)
	}
	for _, idx := range indices {
		snap := idx.PutSettings(raw)
		if e.wal != nil {
			_ = e.wal.Append(walRecord{
				Op:       "put_settings",
				Index:    idx.name,
				Settings: snap,
			})
		}
	}
	return nil
}

func (e *Engine) UpdateAliases(actions []map[string]any) error {
	e.compactMu.RLock()
	defer e.compactMu.RUnlock()

	var removedIndices []string
	e.mu.Lock()
	for _, act := range actions {
		if add, ok := act["add"].(map[string]any); ok {
			alias, _ := add["alias"].(string)
			if alias == "" {
				e.mu.Unlock()
				return fmt.Errorf("alias name is required")
			}
			targets := extractAliasIndicesLocked(e, add)
			if len(targets) == 0 {
				e.mu.Unlock()
				return fmt.Errorf("%w: target index not found for alias [%s]", ErrIndexNotFound, alias)
			}
			if e.aliases[alias] == nil {
				e.aliases[alias] = make(map[string]struct{})
			}
			for _, t := range targets {
				e.aliases[alias][t] = struct{}{}
			}
		}
		if rem, ok := act["remove"].(map[string]any); ok {
			alias, _ := rem["alias"].(string)
			targets := extractAliasIndicesLocked(e, rem)
			if set, ok := e.aliases[alias]; ok {
				for _, t := range targets {
					delete(set, t)
				}
				if len(set) == 0 {
					delete(e.aliases, alias)
				}
			}
		}
		if remIdx, ok := act["remove_index"].(map[string]any); ok {
			targets := extractAliasIndicesLocked(e, remIdx)
			for _, t := range targets {
				delete(e.indices, t)
				removedIndices = append(removedIndices, t)
				for alias, set := range e.aliases {
					delete(set, t)
					if len(set) == 0 {
						delete(e.aliases, alias)
					}
				}
			}
		}
	}
	aliasSnap := e.aliasesToMapLocked()
	e.mu.Unlock()

	if e.wal != nil {
		for _, idxName := range removedIndices {
			_ = e.wal.Append(walRecord{
				Op:    "delete_index",
				Index: idxName,
			})
		}
		_ = e.wal.Append(walRecord{
			Op:      "set_aliases",
			Aliases: aliasSnap,
		})
	}
	return nil
}

func extractAliasIndicesLocked(e *Engine, m map[string]any) []string {
	var patterns []string
	if s, ok := m["index"].(string); ok && s != "" {
		patterns = append(patterns, s)
	}
	for _, s := range toStringSlice(m["indices"]) {
		patterns = append(patterns, s)
	}
	seen := make(map[string]struct{})
	for _, pat := range patterns {
		for name := range e.indices {
			if matchGlob(pat, name) {
				seen[name] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (e *Engine) GetAliases(indexPattern string) (map[string]any, error) {
	indices, err := e.ResolveIndices(indexPattern, indexPattern == "")
	if err != nil {
		return nil, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make(map[string]any, len(indices))
	for _, idx := range indices {
		idxAliases := make(map[string]any)
		for alias, set := range e.aliases {
			if _, ok := set[idx.name]; ok {
				idxAliases[alias] = map[string]any{}
			}
		}
		out[idx.name] = map[string]any{
			"aliases": idxAliases,
		}
	}
	return out, nil
}

func (e *Engine) IndexAliases(indexName string) []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []string
	for alias, set := range e.aliases {
		if _, ok := set[indexName]; ok {
			out = append(out, alias)
		}
	}
	sort.Strings(out)
	return out
}

func (e *Engine) IndexDoc(indexName, id string, rawJSON []byte, createOnly bool) (string, string, int64, int64, bool, error) {
	e.compactMu.RLock()
	idx, err := e.resolveWriteTarget(indexName, e.autoCreate)
	if err != nil {
		e.compactMu.RUnlock()
		return "", "", 0, 0, false, err
	}
	if id == "" {
		id = generateDocID()
	}
	ver, seq, created, err := idx.IndexDoc(id, rawJSON, createOnly, 0, -1)
	if err != nil {
		e.compactMu.RUnlock()
		return idx.name, id, 0, 0, false, err
	}
	if e.wal != nil {
		_ = e.wal.Append(walRecord{
			Op:      "index_doc",
			Index:   idx.name,
			DocID:   id,
			Version: ver,
			SeqNo:   seq,
			Source:  json.RawMessage(rawJSON),
		})
	}
	e.compactMu.RUnlock()
	e.maybeCompact()
	return idx.name, id, ver, seq, created, nil
}

func (e *Engine) UpdateDoc(indexName, id string, partial map[string]any, docAsUpsert bool) (string, int64, int64, string, error) {
	e.compactMu.RLock()
	idx, err := e.resolveWriteTarget(indexName, docAsUpsert && e.autoCreate)
	if err != nil {
		e.compactMu.RUnlock()
		return "", 0, 0, "", err
	}
	ver, seq, result, finalBytes, err := idx.UpdateDoc(id, partial, docAsUpsert)
	if err != nil {
		e.compactMu.RUnlock()
		return idx.name, 0, 0, "", err
	}
	if e.wal != nil {
		_ = e.wal.Append(walRecord{
			Op:      "index_doc",
			Index:   idx.name,
			DocID:   id,
			Version: ver,
			SeqNo:   seq,
			Source:  json.RawMessage(finalBytes),
		})
	}
	e.compactMu.RUnlock()
	e.maybeCompact()
	return idx.name, ver, seq, result, nil
}

func (e *Engine) DeleteDoc(indexName, id string) (string, int64, int64, bool, error) {
	e.compactMu.RLock()
	idx, err := e.resolveWriteTarget(indexName, false)
	if err != nil {
		e.compactMu.RUnlock()
		return "", 0, 0, false, err
	}
	ver, seq, found := idx.DeleteDoc(id)
	if found && e.wal != nil {
		_ = e.wal.Append(walRecord{
			Op:    "delete_doc",
			Index: idx.name,
			DocID: id,
		})
	}
	e.compactMu.RUnlock()
	e.maybeCompact()
	return idx.name, ver, seq, found, nil
}

func (e *Engine) GetDoc(indexName, id string) (*Index, *StoredDoc, bool, error) {
	indices, err := e.ResolveIndices(indexName, false)
	if err != nil {
		return nil, nil, false, err
	}
	for _, idx := range indices {
		if doc, ok := idx.GetDoc(id); ok {
			return idx, doc, true, nil
		}
	}
	if len(indices) > 0 {
		return indices[0], nil, false, nil
	}
	return nil, nil, false, nil
}

func (e *Engine) Search(indexPattern string, req SearchRequest) (map[string]any, error) {
	allowEmpty := indexPattern == "" || indexPattern == "*" || indexPattern == "_all" || strings.ContainsAny(indexPattern, "*?")
	indices, err := e.ResolveIndices(indexPattern, allowEmpty)
	if err != nil {
		return nil, err
	}
	return ExecuteSearch(indices, req, e.defaultSize)
}

// parseESDuration parses an ES duration string such as "1m", "30s", "500ms", "2h", "1d".
func parseESDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("parsing_exception: empty duration")
	}
	if strings.HasSuffix(s, "ms") {
		n, err := strconv.ParseInt(strings.TrimSuffix(s, "ms"), 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("parsing_exception: invalid duration [%s]", raw)
		}
		return time.Duration(n) * time.Millisecond, nil
	}
	unit := s[len(s)-1]
	n, err := strconv.ParseInt(s[:len(s)-1], 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("parsing_exception: invalid duration [%s]", raw)
	}
	switch unit {
	case 's':
		return time.Duration(n) * time.Second, nil
	case 'm':
		return time.Duration(n) * time.Minute, nil
	case 'h':
		return time.Duration(n) * time.Hour, nil
	case 'd':
		return time.Duration(n) * 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("parsing_exception: invalid duration [%s]", raw)
	}
}

// SearchScrollInit executes a search, saves a scroll snapshot with TTL, and returns the first batch + _scroll_id.
func (e *Engine) SearchScrollInit(indexPattern string, req SearchRequest, ttl time.Duration) (map[string]any, error) {
	if ttl <= 0 {
		ttl = time.Minute
	}
	allowEmpty := indexPattern == "" || indexPattern == "*" || indexPattern == "_all" || strings.ContainsAny(indexPattern, "*?")
	indices, err := e.ResolveIndices(indexPattern, allowEmpty)
	if err != nil {
		return nil, err
	}
	execRes, err := executeSearchCore(indices, req, e.defaultSize, true)
	if err != nil {
		return nil, err
	}

	batchSize := execRes.batchSize
	if batchSize <= 0 {
		batchSize = e.defaultSize
	}
	firstLen := len(execRes.response["hits"].(map[string]any)["hits"].([]map[string]any))

	scrollID := "scroll-" + generateUUID() + generateUUID()
	ctx := &scrollContext{
		id:          scrollID,
		hits:        execRes.allHits,
		offset:      firstLen,
		batchSize:   batchSize,
		totalHits:   execRes.totalHits,
		relation:    execRes.relation,
		maxScore:    execRes.maxScore,
		shardsTotal: execRes.shards,
		ttl:         ttl,
		expiresAt:   time.Now().Add(ttl),
	}

	e.scrollMu.Lock()
	e.scrolls[scrollID] = ctx
	e.scrollMu.Unlock()

	execRes.response["_scroll_id"] = scrollID
	return execRes.response, nil
}

// SearchScrollNext returns the next batch of hits for an active scroll context and refreshes its TTL.
func (e *Engine) SearchScrollNext(scrollID string, ttl time.Duration) (map[string]any, error) {
	start := time.Now()
	if strings.TrimSpace(scrollID) == "" {
		return nil, fmt.Errorf("illegal_argument_exception: missing [scroll_id]")
	}

	e.scrollMu.Lock()
	sc, exists := e.scrolls[scrollID]
	if !exists {
		e.scrollMu.Unlock()
		return nil, fmt.Errorf("%w: no search context found for id [%s]", ErrScrollNotFound, scrollID)
	}
	now := time.Now()
	if !sc.expiresAt.After(now) {
		delete(e.scrolls, scrollID)
		e.scrollMu.Unlock()
		return nil, fmt.Errorf("%w: search context [%s] expired", ErrScrollNotFound, scrollID)
	}

	effectiveTTL := ttl
	if effectiveTTL <= 0 {
		effectiveTTL = sc.ttl
	}
	if effectiveTTL <= 0 {
		effectiveTTL = time.Minute
	}
	sc.ttl = effectiveTTL
	sc.expiresAt = now.Add(effectiveTTL)

	var batch []map[string]any
	if sc.offset < len(sc.hits) {
		end := sc.offset + sc.batchSize
		if end > len(sc.hits) {
			end = len(sc.hits)
		}
		batch = make([]map[string]any, end-sc.offset)
		copy(batch, sc.hits[sc.offset:end])
		sc.offset = end
	} else {
		batch = []map[string]any{}
	}
	totalHits := sc.totalHits
	relation := sc.relation
	maxScore := sc.maxScore
	shards := sc.shardsTotal
	e.scrollMu.Unlock()

	return map[string]any{
		"_scroll_id": scrollID,
		"took":       time.Since(start).Milliseconds(),
		"timed_out":  false,
		"_shards": map[string]any{
			"total":      shards,
			"successful": shards,
			"skipped":    0,
			"failed":     0,
		},
		"hits": map[string]any{
			"total": map[string]any{
				"value":    totalHits,
				"relation": relation,
			},
			"max_score": maxScore,
			"hits":      batch,
		},
	}, nil
}

// ClearScroll removes specific scroll IDs (or all active scrolls if clearAll is true) and returns how many were freed.
func (e *Engine) ClearScroll(ids []string, clearAll bool) int {
	e.scrollMu.Lock()
	defer e.scrollMu.Unlock()
	if clearAll {
		n := len(e.scrolls)
		e.scrolls = make(map[string]*scrollContext)
		return n
	}
	freed := 0
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := e.scrolls[id]; ok {
			delete(e.scrolls, id)
			freed++
		}
	}
	return freed
}

// ActiveScrollCount returns the number of currently stored scroll contexts (useful for tests/diagnostics).
func (e *Engine) ActiveScrollCount() int {
	e.scrollMu.Lock()
	defer e.scrollMu.Unlock()
	return len(e.scrolls)
}

// UpdateByQuery matches docs by query and merges partialDoc (or re-indexes if partialDoc is nil), persisting to WAL.
func (e *Engine) UpdateByQuery(indexPattern string, query map[string]any, partialDoc map[string]any, maxDocs int) (int64, int64, error) {
	e.compactMu.RLock()
	indices, err := e.ResolveIndices(indexPattern, false)
	if err != nil {
		e.compactMu.RUnlock()
		return 0, 0, err
	}
	if len(query) == 0 {
		query = map[string]any{"match_all": map[string]any{}}
	}

	var total, updated int64
	for _, idx := range indices {
		idx.mu.RLock()
		scores, qerr := evalQueryLocked(idx, query)
		if qerr != nil {
			idx.mu.RUnlock()
			e.compactMu.RUnlock()
			return total, updated, qerr
		}
		ids := make([]string, 0, len(scores))
		for internalID := range scores {
			if doc, ok := idx.idToDoc[internalID]; ok {
				ids = append(ids, doc.ID)
			}
		}
		idx.mu.RUnlock()
		sort.Strings(ids)

		for _, id := range ids {
			if maxDocs > 0 && int(total) >= maxDocs {
				break
			}
			total++
			mergePatch := partialDoc
			if mergePatch == nil {
				mergePatch = map[string]any{}
			}
			ver, seq, _, finalBytes, uerr := idx.UpdateDoc(id, mergePatch, false)
			if uerr != nil {
				if errors.Is(uerr, ErrDocNotFound) {
					continue
				}
				e.compactMu.RUnlock()
				return total, updated, uerr
			}
			updated++
			if e.wal != nil {
				_ = e.wal.Append(walRecord{
					Op:      "index_doc",
					Index:   idx.name,
					DocID:   id,
					Version: ver,
					SeqNo:   seq,
					Source:  json.RawMessage(finalBytes),
				})
			}
		}
		if maxDocs > 0 && int(total) >= maxDocs {
			break
		}
	}
	e.compactMu.RUnlock()
	e.maybeCompact()
	return total, updated, nil
}

// Reindex copies documents matching srcQuery from srcPattern into destIndex, persisting all writes to WAL.
func (e *Engine) Reindex(srcPattern string, srcQuery map[string]any, srcFilter any, destIndex string, opType string, maxDocs int, conflicts string) (*ReindexResult, error) {
	if strings.TrimSpace(srcPattern) == "" {
		return nil, fmt.Errorf("illegal_argument_exception: reindex requires [source.index]")
	}
	if strings.TrimSpace(destIndex) == "" {
		return nil, fmt.Errorf("illegal_argument_exception: reindex requires [dest.index]")
	}
	if opType != "" && opType != "index" && opType != "create" {
		return nil, fmt.Errorf("illegal_argument_exception: unsupported dest.op_type [%s]", opType)
	}
	createOnly := opType == "create"
	proceedOnConflict := strings.EqualFold(conflicts, "proceed")

	e.compactMu.RLock()
	srcIndices, err := e.ResolveIndices(srcPattern, false)
	if err != nil {
		e.compactMu.RUnlock()
		return nil, err
	}
	if len(srcIndices) == 0 {
		e.compactMu.RUnlock()
		return nil, fmt.Errorf("%w: no such index [%s]", ErrIndexNotFound, srcPattern)
	}

	if len(srcQuery) == 0 {
		srcQuery = map[string]any{"match_all": map[string]any{}}
	}

	// Snapshot matching docs from source indices before writing to destination.
	type docCopy struct {
		id  string
		raw []byte
	}
	var toCopy []docCopy
	for _, idx := range srcIndices {
		idx.mu.RLock()
		scores, qerr := evalQueryLocked(idx, srcQuery)
		if qerr != nil {
			idx.mu.RUnlock()
			e.compactMu.RUnlock()
			return nil, qerr
		}
		docs := make([]*StoredDoc, 0, len(scores))
		for internalID := range scores {
			if d, ok := idx.idToDoc[internalID]; ok {
				docs = append(docs, d)
			}
		}
		idx.mu.RUnlock()

		sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })
		for _, d := range docs {
			if maxDocs > 0 && len(toCopy) >= maxDocs {
				break
			}
			var raw []byte
			if srcFilter != nil {
				filtered, include := applySourceFilter(d.Source, srcFilter)
				if !include {
					filtered = map[string]any{}
				}
				raw, _ = json.Marshal(filtered)
			} else {
				raw = make([]byte, len(d.SourceBytes))
				copy(raw, d.SourceBytes)
			}
			toCopy = append(toCopy, docCopy{id: d.ID, raw: raw})
		}
		if maxDocs > 0 && len(toCopy) >= maxDocs {
			break
		}
	}

	destIdx, err := e.resolveWriteTarget(destIndex, true)
	if err != nil {
		e.compactMu.RUnlock()
		return nil, err
	}

	res := &ReindexResult{
		Total:    int64(len(toCopy)),
		Failures: []map[string]any{},
	}

	for _, item := range toCopy {
		ver, seq, created, ierr := destIdx.IndexDoc(item.id, item.raw, createOnly, 0, -1)
		if ierr != nil {
			if errors.Is(ierr, ErrDocAlreadyExists) {
				res.VersionConflicts++
				res.Failures = append(res.Failures, map[string]any{
					"index":  destIdx.name,
					"id":     item.id,
					"status": 409,
					"cause": map[string]any{
						"type":   "version_conflict_engine_exception",
						"reason": ierr.Error(),
					},
				})
				if !proceedOnConflict {
					res.Aborted = true
					break
				}
				continue
			}
			e.compactMu.RUnlock()
			return nil, ierr
		}
		if created {
			res.Created++
		} else {
			res.Updated++
		}
		if e.wal != nil {
			_ = e.wal.Append(walRecord{
				Op:      "index_doc",
				Index:   destIdx.name,
				DocID:   item.id,
				Version: ver,
				SeqNo:   seq,
				Source:  json.RawMessage(item.raw),
			})
		}
	}

	e.compactMu.RUnlock()
	e.maybeCompact()
	return res, nil
}

// Analyze tokenizes one or more text inputs using MidBox's built-in analyzer.
func (e *Engine) Analyze(indexPattern string, texts []string, analyzerName string) ([]map[string]any, error) {
	if indexPattern != "" {
		if _, err := e.ResolveIndices(indexPattern, false); err != nil {
			return nil, err
		}
	}
	mode := strings.ToLower(strings.TrimSpace(analyzerName))
	tokensOut := make([]map[string]any, 0)
	posOffset := 0
	byteOffset := 0

	for idx, text := range texts {
		if idx > 0 {
			byteOffset++ // simulate separator offset between multi-value texts
		}
		var toks []Token
		var posLen int
		switch mode {
		case "keyword":
			if len(text) > 0 {
				toks = []Token{{Term: text, Pos: 0, Start: 0, End: len(text)}}
				posLen = 1
			}
		case "whitespace":
			toks = AnalyzeWhitespace(text)
			posLen = len(toks)
		case "query":
			toks = AnalyzeQuery(text)
			posLen = len(toks)
		default: // "", "standard", "default", "simple"
			toks, posLen = AnalyzeIndex(text)
		}

		for _, t := range toks {
			tokType := "<ALPHANUM>"
			if mode == "keyword" {
				tokType = "word"
			}
			tokensOut = append(tokensOut, map[string]any{
				"token":        t.Term,
				"start_offset": t.Start + byteOffset,
				"end_offset":   t.End + byteOffset,
				"type":         tokType,
				"position":     t.Pos + posOffset,
			})
		}
		posOffset += posLen + 100 // standard ES position_increment_gap for multi-value analyze
		byteOffset += len(text)
	}
	return tokensOut, nil
}

func (e *Engine) Count(indexPattern string, query map[string]any) (int64, int, error) {
	allowEmpty := indexPattern == "" || indexPattern == "*" || indexPattern == "_all" || strings.ContainsAny(indexPattern, "*?")
	indices, err := e.ResolveIndices(indexPattern, allowEmpty)
	if err != nil {
		return 0, 0, err
	}
	if len(query) == 0 {
		var total int64
		for _, idx := range indices {
			total += idx.Count()
		}
		return total, max(1, len(indices)), nil
	}
	zero := 0
	resp, err := ExecuteSearch(indices, SearchRequest{Query: query, Size: &zero}, 0)
	if err != nil {
		return 0, 0, err
	}
	hits := resp["hits"].(map[string]any)
	tot := hits["total"].(map[string]any)
	return int64(tot["value"].(int)), max(1, len(indices)), nil
}

func (e *Engine) DeleteByQuery(indexPattern string, query map[string]any) (int64, int64, error) {
	e.compactMu.RLock()
	indices, err := e.ResolveIndices(indexPattern, false)
	if err != nil {
		e.compactMu.RUnlock()
		return 0, 0, err
	}
	if len(query) == 0 {
		query = map[string]any{"match_all": map[string]any{}}
	}
	var total, deleted int64
	for _, idx := range indices {
		idx.mu.RLock()
		scores, qerr := evalQueryLocked(idx, query)
		if qerr != nil {
			idx.mu.RUnlock()
			e.compactMu.RUnlock()
			return total, deleted, qerr
		}
		ids := make([]string, 0, len(scores))
		for internalID := range scores {
			if doc, ok := idx.idToDoc[internalID]; ok {
				ids = append(ids, doc.ID)
			}
		}
		idx.mu.RUnlock()

		total += int64(len(ids))
		for _, id := range ids {
			_, _, found := idx.DeleteDoc(id)
			if found {
				deleted++
				if e.wal != nil {
					_ = e.wal.Append(walRecord{
						Op:    "delete_doc",
						Index: idx.name,
						DocID: id,
					})
				}
			}
		}
	}
	e.compactMu.RUnlock()
	e.maybeCompact()
	return total, deleted, nil
}

func (e *Engine) ListIndices(pattern string) []IndexSummary {
	indices, err := e.ResolveIndices(pattern, true)
	if err != nil {
		return nil
	}
	out := make([]IndexSummary, 0, len(indices))
	for _, idx := range indices {
		idx.mu.RLock()
		fieldsCount := len(idx.mapping.FlatFields())
		summary := IndexSummary{
			Name:        idx.name,
			UUID:        idx.uuid,
			Health:      "green",
			Status:      "open",
			DocsCount:   int64(len(idx.docs)),
			SizeBytes:   idx.totalBytes,
			FieldsCount: fieldsCount,
			Aliases:     e.IndexAliases(idx.name),
			CreatedAt:   idx.createdAt.Format(time.RFC3339),
		}
		idx.mu.RUnlock()
		out = append(out, summary)
	}
	return out
}
