package es

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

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
	idx.writeMu.Lock()
	ver, seq, created, err := idx.IndexDoc(id, rawJSON, createOnly, 0, -1)
	if err != nil {
		idx.writeMu.Unlock()
		e.compactMu.RUnlock()
		return idx.name, id, 0, 0, false, err
	}
	if e.wal != nil {
		if werr := e.wal.Append(walRecord{
			Op:      "index_doc",
			Index:   idx.name,
			DocID:   id,
			Version: ver,
			SeqNo:   seq,
			Source:  json.RawMessage(rawJSON),
		}); werr != nil {
			idx.writeMu.Unlock()
			e.compactMu.RUnlock()
			return idx.name, id, 0, 0, false, werr
		}
	}
	idx.writeMu.Unlock()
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
	idx.writeMu.Lock()
	ver, seq, result, finalBytes, err := idx.UpdateDoc(id, partial, docAsUpsert)
	if err != nil {
		idx.writeMu.Unlock()
		e.compactMu.RUnlock()
		return idx.name, 0, 0, "", err
	}
	if e.wal != nil {
		if werr := e.wal.Append(walRecord{
			Op:      "index_doc",
			Index:   idx.name,
			DocID:   id,
			Version: ver,
			SeqNo:   seq,
			Source:  json.RawMessage(finalBytes),
		}); werr != nil {
			idx.writeMu.Unlock()
			e.compactMu.RUnlock()
			return idx.name, 0, 0, "", werr
		}
	}
	idx.writeMu.Unlock()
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
	idx.writeMu.Lock()
	ver, seq, found := idx.DeleteDoc(id)
	if found && e.wal != nil {
		if werr := e.wal.Append(walRecord{
			Op:    "delete_doc",
			Index: idx.name,
			DocID: id,
		}); werr != nil {
			idx.writeMu.Unlock()
			e.compactMu.RUnlock()
			return idx.name, 0, 0, false, werr
		}
	}
	idx.writeMu.Unlock()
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
