package es

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

func (h *httpHandler) handleIndexDoc(w http.ResponseWriter, r *http.Request, indexName, docID string, createOnly bool) {
	if r.Body == nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", "request body is required")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 32*1024*1024))
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", "request body is required")
		return
	}

	resIdx, id, ver, seq, created, err := h.engine.IndexDoc(indexName, docID, raw, createOnly)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	status := http.StatusOK
	result := "updated"
	if created {
		status = http.StatusCreated
		result = "created"
	}
	h.writeJSON(w, status, map[string]any{
		"_index":        resIdx,
		"_id":           id,
		"_version":      ver,
		"result":        result,
		"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
		"_seq_no":       seq,
		"_primary_term": 1,
	})
}

func (h *httpHandler) handleGetDoc(w http.ResponseWriter, indexName, docID string, sourceOnly bool) {
	idx, doc, found, err := h.engine.GetDoc(indexName, docID)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	if !found {
		if sourceOnly {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		resIdx := indexName
		if idx != nil {
			resIdx = idx.name
		}
		h.writeJSON(w, http.StatusNotFound, map[string]any{
			"_index": resIdx,
			"_id":    docID,
			"found":  false,
		})
		return
	}

	if sourceOnly {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(doc.SourceBytes)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"_index":        idx.name,
		"_id":           doc.ID,
		"_version":      doc.Version,
		"_seq_no":       doc.SeqNo,
		"_primary_term": 1,
		"found":         true,
		"_source":       doc.Source,
	})
}

func (h *httpHandler) handleHeadDoc(w http.ResponseWriter, indexName, docID string) {
	_, _, found, err := h.engine.GetDoc(indexName, docID)
	if err != nil || !found {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *httpHandler) handleDeleteDoc(w http.ResponseWriter, indexName, docID string) {
	resIdx, ver, seq, found, err := h.engine.DeleteDoc(indexName, docID)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	if !found {
		h.writeJSON(w, http.StatusNotFound, map[string]any{
			"_index":        resIdx,
			"_id":           docID,
			"_version":      ver,
			"result":        "not_found",
			"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
			"_seq_no":       seq,
			"_primary_term": 1,
		})
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"_index":        resIdx,
		"_id":           docID,
		"_version":      ver,
		"result":        "deleted",
		"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
		"_seq_no":       seq,
		"_primary_term": 1,
	})
}

func (h *httpHandler) handleUpdateDoc(w http.ResponseWriter, r *http.Request, indexName, docID string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	partial, ok := body["doc"].(map[string]any)
	if !ok {
		h.writeESError(w, http.StatusBadRequest, "action_request_validation_exception", "missing [doc] object in update request")
		return
	}
	docAsUpsert, _ := body["doc_as_upsert"].(bool)

	resIdx, ver, seq, result, err := h.engine.UpdateDoc(indexName, docID, partial, docAsUpsert)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	status := http.StatusOK
	if result == "created" {
		status = http.StatusCreated
	}
	h.writeJSON(w, status, map[string]any{
		"_index":        resIdx,
		"_id":           docID,
		"_version":      ver,
		"result":        result,
		"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
		"_seq_no":       seq,
		"_primary_term": 1,
	})
}

func (h *httpHandler) handleBulk(w http.ResponseWriter, r *http.Request, defaultIndex string) {
	start := time.Now()
	if r.Body == nil {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "bulk request body is required")
		return
	}
	scanner := bufio.NewScanner(io.LimitReader(r.Body, 64*1024*1024))
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)

	var items []map[string]any
	hasErrors := false

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var actionLine map[string]map[string]any
		if err := json.Unmarshal(line, &actionLine); err != nil {
			h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "malformed bulk action line: "+err.Error())
			return
		}

		for op, meta := range actionLine {
			targetIdx, _ := meta["_index"].(string)
			if targetIdx == "" {
				targetIdx = defaultIndex
			}
			docID, _ := meta["_id"].(string)

			switch op {
			case "index", "create":
				if !scanner.Scan() {
					if serr := scanner.Err(); serr != nil {
						st := http.StatusBadRequest
						if errors.Is(serr, bufio.ErrTooLong) {
							st = http.StatusRequestEntityTooLarge
						}
						h.writeESError(w, st, "illegal_argument_exception", "failed to read bulk document: "+serr.Error())
						return
					}
					h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "missing document line after bulk "+op)
					return
				}
				docBytes := bytes.TrimSpace(scanner.Bytes())
				resIdx, id, ver, seq, created, err := h.engine.IndexDoc(targetIdx, docID, docBytes, op == "create")
				if err != nil {
					hasErrors = true
					status, errType := classifyError(err)
					items = append(items, map[string]any{
						op: map[string]any{
							"_index": targetIdx,
							"_id":    docID,
							"status": status,
							"error":  map[string]any{"type": errType, "reason": err.Error()},
						},
					})
				} else {
					st := http.StatusOK
					res := "updated"
					if created {
						st = http.StatusCreated
						res = "created"
					}
					items = append(items, map[string]any{
						op: map[string]any{
							"_index":        resIdx,
							"_id":           id,
							"_version":      ver,
							"result":        res,
							"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
							"_seq_no":       seq,
							"_primary_term": 1,
							"status":        st,
						},
					})
				}

			case "update":
				if !scanner.Scan() {
					if serr := scanner.Err(); serr != nil {
						st := http.StatusBadRequest
						if errors.Is(serr, bufio.ErrTooLong) {
							st = http.StatusRequestEntityTooLarge
						}
						h.writeESError(w, st, "illegal_argument_exception", "failed to read bulk update body: "+serr.Error())
						return
					}
					h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "missing body line after bulk update")
					return
				}
				bodyBytes := bytes.TrimSpace(scanner.Bytes())
				bodyObj, err := decodeJSONObject(bodyBytes)
				if err != nil {
					hasErrors = true
					items = append(items, map[string]any{
						"update": map[string]any{
							"_index": targetIdx,
							"_id":    docID,
							"status": http.StatusBadRequest,
							"error":  map[string]any{"type": "parsing_exception", "reason": err.Error()},
						},
					})
					continue
				}
				partial, ok := bodyObj["doc"].(map[string]any)
				if !ok {
					hasErrors = true
					items = append(items, map[string]any{
						"update": map[string]any{
							"_index": targetIdx,
							"_id":    docID,
							"status": http.StatusBadRequest,
							"error":  map[string]any{"type": "action_request_validation_exception", "reason": "missing [doc] object in bulk update"},
						},
					})
					break
				}
				docAsUpsert, _ := bodyObj["doc_as_upsert"].(bool)
				resIdx, ver, seq, res, uerr := h.engine.UpdateDoc(targetIdx, docID, partial, docAsUpsert)
				if uerr != nil {
					hasErrors = true
					st, et := classifyError(uerr)
					items = append(items, map[string]any{
						"update": map[string]any{
							"_index": targetIdx,
							"_id":    docID,
							"status": st,
							"error":  map[string]any{"type": et, "reason": uerr.Error()},
						},
					})
				} else {
					st := http.StatusOK
					if res == "created" {
						st = http.StatusCreated
					}
					items = append(items, map[string]any{
						"update": map[string]any{
							"_index":        resIdx,
							"_id":           docID,
							"_version":      ver,
							"result":        res,
							"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
							"_seq_no":       seq,
							"_primary_term": 1,
							"status":        st,
						},
					})
				}

			case "delete":
				resIdx, ver, seq, found, derr := h.engine.DeleteDoc(targetIdx, docID)
				if derr != nil {
					hasErrors = true
					st, et := classifyError(derr)
					items = append(items, map[string]any{
						"delete": map[string]any{
							"_index": targetIdx,
							"_id":    docID,
							"status": st,
							"error":  map[string]any{"type": et, "reason": derr.Error()},
						},
					})
				} else {
					st := http.StatusOK
					res := "deleted"
					if !found {
						st = http.StatusNotFound
						res = "not_found"
					}
					items = append(items, map[string]any{
						"delete": map[string]any{
							"_index":        resIdx,
							"_id":           docID,
							"_version":      ver,
							"result":        res,
							"_shards":       map[string]any{"total": 1, "successful": 1, "failed": 0},
							"_seq_no":       seq,
							"_primary_term": 1,
							"status":        st,
						},
					})
				}

			default:
				h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", fmt.Sprintf("unknown bulk action [%s]", op))
				return
			}
			break
		}
	}

	if err := scanner.Err(); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, bufio.ErrTooLong) {
			status = http.StatusRequestEntityTooLarge
		}
		h.writeESError(w, status, "illegal_argument_exception", "failed to read bulk request: "+err.Error())
		return
	}

	if items == nil {
		items = []map[string]any{}
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"took":   time.Since(start).Milliseconds(),
		"errors": hasErrors,
		"items":  items,
	})
}

func (h *httpHandler) handleMGet(w http.ResponseWriter, r *http.Request, defaultIndex string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}

	type mgetTarget struct {
		index  string
		id     string
		source any
	}
	var targets []mgetTarget

	if docsRaw, ok := body["docs"].([]any); ok {
		for _, item := range docsRaw {
			if m, ok2 := item.(map[string]any); ok2 {
				idx, _ := m["_index"].(string)
				if idx == "" {
					idx = defaultIndex
				}
				id := scalarToString(m["_id"])
				targets = append(targets, mgetTarget{index: idx, id: id, source: m["_source"]})
			}
		}
	} else if idsRaw, ok := body["ids"].([]any); ok {
		for _, idv := range idsRaw {
			targets = append(targets, mgetTarget{index: defaultIndex, id: scalarToString(idv)})
		}
	}

	results := make([]map[string]any, 0, len(targets))
	for _, t := range targets {
		idx, doc, found, gerr := h.engine.GetDoc(t.index, t.id)
		if gerr != nil || !found {
			results = append(results, map[string]any{
				"_index": t.index,
				"_id":    t.id,
				"found":  false,
			})
			continue
		}
		entry := map[string]any{
			"_index":        idx.name,
			"_id":           doc.ID,
			"_version":      doc.Version,
			"_seq_no":       doc.SeqNo,
			"_primary_term": 1,
			"found":         true,
		}
		if src, inc := applySourceFilter(doc.Source, t.source); inc {
			entry["_source"] = src
		}
		results = append(results, entry)
	}

	h.writeJSON(w, http.StatusOK, map[string]any{"docs": results})
}
