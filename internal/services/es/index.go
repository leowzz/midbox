package es

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrDocAlreadyExists = errors.New("version_conflict_engine_exception")
	ErrDocNotFound      = errors.New("document_missing_exception")
	ErrIndexNotFound    = errors.New("index_not_found_exception")
	ErrIndexExists      = errors.New("resource_already_exists_exception")
	ErrScrollNotFound   = errors.New("search_context_missing_exception")
)

type fieldTermRef struct {
	field string
	term  string
}

type fieldKeywordRef struct {
	field string
	value string
}

// Posting holds term frequency and token positions for a single document within a field.
type Posting struct {
	DocID     uint32
	Freq      int
	Positions []int
}

// PostingList holds postings for a single (field, term) pair.
type PostingList struct {
	Postings map[uint32]*Posting
}

// StoredDoc represents a single indexed document.
type StoredDoc struct {
	InternalID  uint32
	ID          string
	Version     int64
	SeqNo       int64
	Source      map[string]any
	SourceBytes []byte
	Fields      map[string][]any
	DocLens     map[string]int

	indexedTerms    []fieldTermRef
	indexedKeywords []fieldKeywordRef
	presentFields   []string
}

// Index holds all documents, mappings, settings, and inverted indices for one Elasticsearch index.
type Index struct {
	writeMu        sync.Mutex // serializes mutations + WAL append for strict replay ordering
	mu             sync.RWMutex
	name           string
	uuid           string
	createdAt      time.Time
	settings       map[string]any
	mapping        *IndexMapping
	docs           map[string]*StoredDoc
	idToDoc        map[uint32]*StoredDoc
	nextInternalID uint32
	seqNo          int64
	totalBytes     int64

	// Inverted index: field -> term -> PostingList
	inverted map[string]map[string]*PostingList
	// Field length stats for BM25
	fieldTotalLen map[string]int64
	fieldDocCount map[string]int64
	// Exact value lookup: field (or field.keyword) -> exact string -> set of internalIDs
	keywordIndex map[string]map[string]map[uint32]struct{}
	// Field existence index: field -> set of internalIDs
	fieldExists map[string]map[uint32]struct{}
}

func newIndex(name, uuid string, createdAt time.Time, settings map[string]any, mapping *IndexMapping) *Index {
	if uuid == "" {
		uuid = generateUUID()
	}
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	if settings == nil {
		settings = defaultIndexSettings(name, uuid, createdAt)
	}
	if mapping == nil {
		mapping = newIndexMapping()
	}
	return &Index{
		name:          name,
		uuid:          uuid,
		createdAt:     createdAt,
		settings:      settings,
		mapping:       mapping,
		docs:          make(map[string]*StoredDoc),
		idToDoc:       make(map[uint32]*StoredDoc),
		inverted:      make(map[string]map[string]*PostingList),
		fieldTotalLen: make(map[string]int64),
		fieldDocCount: make(map[string]int64),
		keywordIndex:  make(map[string]map[string]map[uint32]struct{}),
		fieldExists:   make(map[string]map[uint32]struct{}),
	}
}

func defaultIndexSettings(name, uuid string, createdAt time.Time) map[string]any {
	return map[string]any{
		"index": map[string]any{
			"provided_name":      name,
			"creation_date":      fmt.Sprintf("%d", createdAt.UnixMilli()),
			"number_of_shards":   "1",
			"number_of_replicas": "0",
			"uuid":               uuid,
			"version": map[string]any{
				"created": "8140099",
			},
		},
	}
}

func generateUUID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func generateDocID() string {
	var b [10]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func decodeJSONObject(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		m = make(map[string]any)
	}
	return m, nil
}

// IndexDoc inserts or replaces a document in the index.
func (idx *Index) IndexDoc(id string, rawJSON []byte, createOnly bool, forcedVersion int64, forcedSeq int64) (version int64, seqNo int64, created bool, err error) {
	source, err := decodeJSONObject(rawJSON)
	if err != nil {
		return 0, 0, false, fmt.Errorf("invalid document json: %w", err)
	}

	// Copy rawJSON so callers mutating slices cannot corrupt stored bytes.
	srcCopy := make([]byte, len(rawJSON))
	copy(srcCopy, rawJSON)

	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.indexDocParsedLocked(id, source, srcCopy, createOnly, forcedVersion, forcedSeq)
}

func (idx *Index) indexDocParsedLocked(id string, source map[string]any, srcCopy []byte, createOnly bool, forcedVersion int64, forcedSeq int64) (version int64, seqNo int64, created bool, err error) {
	existing, exists := idx.docs[id]
	if createOnly && exists {
		return 0, 0, false, ErrDocAlreadyExists
	}

	if forcedVersion > 0 {
		version = forcedVersion
	} else if exists {
		version = existing.Version + 1
	} else {
		version = 1
	}

	if forcedSeq >= 0 {
		seqNo = forcedSeq
		if seqNo >= idx.seqNo {
			idx.seqNo = seqNo + 1
		}
	} else {
		seqNo = idx.seqNo
		idx.seqNo++
	}

	if exists {
		idx.removeDocLocked(existing)
		delete(idx.idToDoc, existing.InternalID)
		idx.totalBytes -= int64(len(existing.SourceBytes))
		if idx.totalBytes < 0 {
			idx.totalBytes = 0
		}
	}

	idx.nextInternalID++
	internalID := idx.nextInternalID

	// Infer dynamic mappings before indexing fields.
	idx.mapping.InferAndUpdate(source)
	flattened := flattenDocument(source)

	doc := &StoredDoc{
		InternalID:  internalID,
		ID:          id,
		Version:     version,
		SeqNo:       seqNo,
		Source:      source,
		SourceBytes: srcCopy,
		Fields:      flattened,
		DocLens:     make(map[string]int),
	}

	idx.indexDocLocked(doc)
	idx.docs[id] = doc
	idx.idToDoc[internalID] = doc
	idx.totalBytes += int64(len(srcCopy))

	return version, seqNo, !exists, nil
}

// UpdateDoc performs an atomic partial document merge (with optional doc_as_upsert) under a single write lock.
func (idx *Index) UpdateDoc(id string, partial map[string]any, docAsUpsert bool) (version int64, seqNo int64, result string, finalBytes []byte, err error) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	existing, exists := idx.docs[id]
	if !exists {
		if !docAsUpsert {
			return 0, 0, "", nil, ErrDocNotFound
		}
		merged := deepCloneMap(partial)
		raw, merr := json.Marshal(merged)
		if merr != nil {
			return 0, 0, "", nil, merr
		}
		source, derr := decodeJSONObject(raw)
		if derr != nil {
			return 0, 0, "", nil, derr
		}
		v, seq, _, ierr := idx.indexDocParsedLocked(id, source, raw, false, 0, -1)
		return v, seq, "created", raw, ierr
	}

	merged := deepCloneMap(existing.Source)
	deepMergeMap(merged, partial)
	raw, merr := json.Marshal(merged)
	if merr != nil {
		return 0, 0, "", nil, merr
	}
	source, derr := decodeJSONObject(raw)
	if derr != nil {
		return 0, 0, "", nil, derr
	}
	v, seq, _, ierr := idx.indexDocParsedLocked(id, source, raw, false, 0, -1)
	if ierr != nil {
		return 0, 0, "", nil, ierr
	}
	return v, seq, "updated", raw, nil
}

// DeleteDoc removes a document from the index.
func (idx *Index) DeleteDoc(id string) (version int64, seqNo int64, found bool) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	doc, ok := idx.docs[id]
	if !ok {
		return 0, idx.seqNo, false
	}
	version = doc.Version + 1
	seqNo = idx.seqNo
	idx.seqNo++

	idx.removeDocLocked(doc)
	delete(idx.docs, id)
	delete(idx.idToDoc, doc.InternalID)
	idx.totalBytes -= int64(len(doc.SourceBytes))
	if idx.totalBytes < 0 {
		idx.totalBytes = 0
	}
	return version, seqNo, true
}

// GetDoc returns a document by ID.
func (idx *Index) GetDoc(id string) (*StoredDoc, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	doc, ok := idx.docs[id]
	return doc, ok
}

// Count returns the number of documents in the index.
func (idx *Index) Count() int64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return int64(len(idx.docs))
}

func (idx *Index) SizeBytes() int64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.totalBytes
}

func (idx *Index) PutMapping(raw map[string]any) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.mapping.MergeFromRaw(raw)
}

func (idx *Index) GetMapping() *IndexMapping {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.mapping.Clone()
}

func (idx *Index) GetSettings() map[string]any {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return deepCloneMap(idx.settings)
}

// PutSettings merges updated settings into idx.settings["index"] and returns a cloned snapshot.
func (idx *Index) PutSettings(raw map[string]any) map[string]any {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.settings == nil {
		idx.settings = defaultIndexSettings(idx.name, idx.uuid, idx.createdAt)
	}
	inner, ok := idx.settings["index"].(map[string]any)
	if !ok || inner == nil {
		inner = make(map[string]any)
		idx.settings["index"] = inner
	}
	mergeSettingsPayload(inner, raw)
	return deepCloneMap(idx.settings)
}

func mergeSettingsPayload(dst map[string]any, raw map[string]any) {
	for k, v := range raw {
		if k == "index" {
			if sub, ok := v.(map[string]any); ok {
				deepMergeMap(dst, sub)
				continue
			}
		}
		if strings.HasPrefix(k, "index.") {
			setDottedSetting(dst, strings.TrimPrefix(k, "index."), v)
			continue
		}
		if strings.Contains(k, ".") {
			setDottedSetting(dst, k, v)
			continue
		}
		if sub, ok := v.(map[string]any); ok {
			if existing, ok2 := dst[k].(map[string]any); ok2 {
				deepMergeMap(existing, sub)
				continue
			}
		}
		dst[k] = deepCloneAny(v)
	}
}

func setDottedSetting(dst map[string]any, dotted string, val any) {
	parts := strings.Split(dotted, ".")
	cur := dst
	for i := 0; i < len(parts)-1; i++ {
		p := parts[i]
		next, ok := cur[p].(map[string]any)
		if !ok || next == nil {
			next = make(map[string]any)
			cur[p] = next
		}
		cur = next
	}
	last := parts[len(parts)-1]
	if sub, ok := val.(map[string]any); ok {
		if existing, ok2 := cur[last].(map[string]any); ok2 {
			deepMergeMap(existing, sub)
			return
		}
	}
	cur[last] = deepCloneAny(val)
}

// indexDocNoInferLocked inserts a synthetic document into an ephemeral index without mutating idx.mapping.
func (idx *Index) indexDocNoInferLocked(id string, source map[string]any) uint32 {
	idx.nextInternalID++
	internalID := idx.nextInternalID
	flattened := flattenDocument(source)
	doc := &StoredDoc{
		InternalID: internalID,
		ID:         id,
		Version:    1,
		Source:     source,
		Fields:     flattened,
		DocLens:    make(map[string]int),
	}
	idx.indexDocLocked(doc)
	idx.docs[id] = doc
	idx.idToDoc[internalID] = doc
	return internalID
}

func (idx *Index) SampleDocs(limit int) []map[string]any {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if limit <= 0 {
		limit = 20
	}
	ids := make([]string, 0, len(idx.docs))
	for id := range idx.docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	out := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		d := idx.docs[id]
		out = append(out, map[string]any{
			"_index":   idx.name,
			"_id":      d.ID,
			"_version": d.Version,
			"_source":  deepCloneMap(d.Source),
		})
	}
	return out
}

func (idx *Index) Snapshot() indexSnapshot {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	docs := make([]docSnapshot, 0, len(idx.docs))
	for _, d := range idx.docs {
		cp := make([]byte, len(d.SourceBytes))
		copy(cp, d.SourceBytes)
		docs = append(docs, docSnapshot{
			ID:      d.ID,
			Version: d.Version,
			SeqNo:   d.SeqNo,
			Source:  json.RawMessage(cp),
		})
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })

	return indexSnapshot{
		Name:      idx.name,
		UUID:      idx.uuid,
		CreatedAt: idx.createdAt.UnixMilli(),
		SeqNo:     idx.seqNo,
		Settings:  deepCloneMap(idx.settings),
		Mapping:   idx.mapping.Clone(),
		Docs:      docs,
	}
}

func (idx *Index) indexDocLocked(doc *StoredDoc) {
	presentSet := make(map[string]struct{}, len(doc.Fields))
	kwSeen := make(map[fieldKeywordRef]struct{})

	addExists := func(f string) {
		if _, already := presentSet[f]; already {
			return
		}
		presentSet[f] = struct{}{}
		m := idx.fieldExists[f]
		if m == nil {
			m = make(map[uint32]struct{})
			idx.fieldExists[f] = m
		}
		m[doc.InternalID] = struct{}{}
	}

	addKeyword := func(f, val string) {
		ref := fieldKeywordRef{field: f, value: val}
		if _, ok := kwSeen[ref]; ok {
			return
		}
		kwSeen[ref] = struct{}{}
		doc.indexedKeywords = append(doc.indexedKeywords, ref)
		fm := idx.keywordIndex[f]
		if fm == nil {
			fm = make(map[string]map[uint32]struct{})
			idx.keywordIndex[f] = fm
		}
		set := fm[val]
		if set == nil {
			set = make(map[uint32]struct{})
			fm[val] = set
		}
		set[doc.InternalID] = struct{}{}
	}

	for field, vals := range doc.Fields {
		addExists(field)
		// Also mark parent object prefixes as existing (e.g. "user" for "user.name").
		for dot := strings.IndexByte(field, '.'); dot >= 0; {
			addExists(field[:dot])
			next := strings.IndexByte(field[dot+1:], '.')
			if next < 0 {
				break
			}
			dot = dot + 1 + next
		}

		ftype := idx.mapping.FieldType(field)
		isText := ftype == "text" || ftype == ""
		hasKeywordSub := idx.mapping.FieldType(field+".keyword") == "keyword"

		var allTokens []Token
		posOffset := 0
		fieldLen := 0

		for _, v := range vals {
			switch sv := v.(type) {
			case string:
				if isText {
					toks, tlen := AnalyzeIndex(sv)
					for _, t := range toks {
						t.Pos += posOffset
						allTokens = append(allTokens, t)
					}
					posOffset += tlen + 1
					fieldLen += tlen
					if hasKeywordSub || ftype == "" {
						if len(sv) <= 256 {
							addKeyword(field+".keyword", sv)
							addExists(field + ".keyword")
						}
					}
				} else {
					addKeyword(field, sv)
				}
			default:
				addKeyword(field, scalarToString(sv))
			}
		}

		if len(allTokens) > 0 {
			doc.DocLens[field] = fieldLen
			idx.fieldTotalLen[field] += int64(fieldLen)
			idx.fieldDocCount[field]++

			termMap := idx.inverted[field]
			if termMap == nil {
				termMap = make(map[string]*PostingList)
				idx.inverted[field] = termMap
			}

			// Group tokens by term for this doc & field.
			localPostings := make(map[string]*Posting)
			for _, tok := range allTokens {
				p := localPostings[tok.Term]
				if p == nil {
					p = &Posting{DocID: doc.InternalID}
					localPostings[tok.Term] = p
				}
				p.Freq++
				p.Positions = append(p.Positions, tok.Pos)
			}

			for term, p := range localPostings {
				pl := termMap[term]
				if pl == nil {
					pl = &PostingList{Postings: make(map[uint32]*Posting)}
					termMap[term] = pl
				}
				pl.Postings[doc.InternalID] = p
				doc.indexedTerms = append(doc.indexedTerms, fieldTermRef{field: field, term: term})
			}
		}
	}

	doc.presentFields = make([]string, 0, len(presentSet))
	for f := range presentSet {
		doc.presentFields = append(doc.presentFields, f)
	}
}

func (idx *Index) removeDocLocked(doc *StoredDoc) {
	for _, ref := range doc.indexedTerms {
		if tm := idx.inverted[ref.field]; tm != nil {
			if pl := tm[ref.term]; pl != nil {
				delete(pl.Postings, doc.InternalID)
				if len(pl.Postings) == 0 {
					delete(tm, ref.term)
				}
			}
			if len(tm) == 0 {
				delete(idx.inverted, ref.field)
			}
		}
	}

	for field, dl := range doc.DocLens {
		idx.fieldTotalLen[field] -= int64(dl)
		if idx.fieldTotalLen[field] < 0 {
			idx.fieldTotalLen[field] = 0
		}
		idx.fieldDocCount[field]--
		if idx.fieldDocCount[field] < 0 {
			idx.fieldDocCount[field] = 0
		}
	}

	for _, ref := range doc.indexedKeywords {
		if fm := idx.keywordIndex[ref.field]; fm != nil {
			if set := fm[ref.value]; set != nil {
				delete(set, doc.InternalID)
				if len(set) == 0 {
					delete(fm, ref.value)
				}
			}
			if len(fm) == 0 {
				delete(idx.keywordIndex, ref.field)
			}
		}
	}

	for _, f := range doc.presentFields {
		if m := idx.fieldExists[f]; m != nil {
			delete(m, doc.InternalID)
			if len(m) == 0 {
				delete(idx.fieldExists, f)
			}
		}
	}
}

func deepCloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = deepCloneAny(v)
	}
	return out
}

func deepCloneAny(v any) any {
	switch val := v.(type) {
	case map[string]any:
		return deepCloneMap(val)
	case []any:
		cp := make([]any, len(val))
		for i, elem := range val {
			cp[i] = deepCloneAny(elem)
		}
		return cp
	default:
		return val
	}
}

func deepMergeMap(dst, src map[string]any) {
	for k, v := range src {
		if srcSub, ok := v.(map[string]any); ok {
			if dstSub, ok2 := dst[k].(map[string]any); ok2 {
				deepMergeMap(dstSub, srcSub)
				continue
			}
		}
		dst[k] = deepCloneAny(v)
	}
}
