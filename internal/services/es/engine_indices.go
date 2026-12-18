package es

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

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
