package es

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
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
}

// OpenEngine initializes the embedded ES engine and restores persisted state from dataDir.
func OpenEngine(dataDir, clusterName string, autoCreate bool, defaultSize int, fsync string) (*Engine, error) {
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
		clusterName: clusterName,
		clusterUUID: generateUUID(),
		autoCreate:  autoCreate,
		defaultSize: defaultSize,
		indices:     make(map[string]*Index),
		aliases:     make(map[string]map[string]struct{}),
		wal:         wal,
	}

	if wal != nil {
		snap, err := wal.LoadSnapshot()
		if err != nil {
			_ = wal.Close()
			return nil, err
		}
		if snap != nil {
			e.restoreSnapshot(snap)
		}
		if err := wal.ReplayWAL(e.replayRecord); err != nil {
			_ = wal.Close()
			return nil, err
		}
	}

	return e, nil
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
	e.compactMu.Lock()
	defer e.compactMu.Unlock()
	return e.wal.Compact(e.buildSnapshot())
}

func (e *Engine) maybeCompact() {
	if e.wal == nil || !e.wal.NeedsCompact() {
		return
	}
	e.compactMu.Lock()
	defer e.compactMu.Unlock()
	if e.wal.NeedsCompact() {
		_ = e.wal.Compact(e.buildSnapshot())
	}
}

// Close flushes/compacts persistence and releases resources.
func (e *Engine) Close() error {
	if e.wal == nil {
		return nil
	}
	return e.wal.Close()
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
	return e.createIndexRLocked(name, settings, mappings, aliases)
}

func (e *Engine) createIndexRLocked(name string, settings map[string]any, mappings map[string]any, aliases map[string]any) (*Index, error) {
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
			Settings: mergedSettings,
			Mapping:  mappingSnap,
		})
		if aliasChanged {
			_ = e.wal.Append(walRecord{
				Op:      "set_aliases",
				Aliases: aliasSnap,
			})
		}
	}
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
	idx, err := e.createIndexRLocked(name, nil, nil, nil)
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
