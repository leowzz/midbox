package es

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (h *httpHandler) handleSearch(w http.ResponseWriter, r *http.Request, pattern string) {
	var req SearchRequest
	var raw []byte
	if r.Body != nil {
		var err error
		raw, err = io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
		if err != nil {
			h.logQueryError(pattern, http.StatusBadRequest, err.Error())
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
			return
		}
		raw = bytes.TrimSpace(raw)
	}
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&req); err != nil {
			reason := "invalid search JSON: " + err.Error()
			h.logQueryError(pattern, http.StatusBadRequest, reason)
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", reason)
			return
		}
	}

	// Merge URL query parameters (?q=, ?size=, ?from=, ?sort=, ?_source=).
	q := r.URL.Query()
	if qParam := q.Get("q"); qParam != "" && len(req.Query) == 0 {
		req.Query = map[string]any{
			"query_string": map[string]any{"query": qParam},
		}
	}
	if sizeStr := q.Get("size"); sizeStr != "" && req.Size == nil {
		if n, err := strconv.Atoi(sizeStr); err == nil {
			req.Size = &n
		}
	}
	if fromStr := q.Get("from"); fromStr != "" && req.From == 0 {
		if n, err := strconv.Atoi(fromStr); err == nil {
			req.From = n
		}
	}
	if sortStr := q.Get("sort"); sortStr != "" && req.Sort == nil {
		var sortItems []any
		for _, part := range strings.Split(sortStr, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if colon := strings.IndexByte(part, ':'); colon > 0 {
				sortItems = append(sortItems, map[string]any{part[:colon]: part[colon+1:]})
			} else {
				sortItems = append(sortItems, part)
			}
		}
		if len(sortItems) > 0 {
			req.Sort = sortItems
		}
	}
	if srcStr := q.Get("_source"); srcStr != "" && req.Source == nil {
		if srcStr == "false" {
			req.Source = false
		} else if srcStr != "true" {
			parts := strings.Split(srcStr, ",")
			arr := make([]any, len(parts))
			for i, p := range parts {
				arr[i] = strings.TrimSpace(p)
			}
			req.Source = arr
		}
	}

	if scrollParam := q.Get("scroll"); scrollParam != "" {
		ttl, err := parseESDuration(scrollParam)
		if err != nil {
			status, _ := classifyError(err)
			h.logQueryError(pattern, status, err.Error())
			h.writeEngineError(w, err)
			return
		}
		resp, err := h.engine.SearchScrollInit(pattern, req, ttl)
		if err != nil {
			status, _ := classifyError(err)
			h.logQueryError(pattern, status, err.Error())
			h.writeEngineError(w, err)
			return
		}
		h.writeJSON(w, http.StatusOK, resp)
		return
	}

	resp, err := h.engine.Search(pattern, req)
	if err != nil {
		status, _ := classifyError(err)
		h.logQueryError(pattern, status, err.Error())
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

func (h *httpHandler) handleMSearch(w http.ResponseWriter, r *http.Request, defaultIndex string) {
	start := time.Now()
	if r.Body == nil {
		h.logQueryError(defaultIndex, http.StatusBadRequest, "msearch request body is required")
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", "msearch request body is required")
		return
	}
	scanner := bufio.NewScanner(io.LimitReader(r.Body, 32*1024*1024))
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)

	responses := make([]map[string]any, 0)
	for scanner.Scan() {
		headerLine := bytes.TrimSpace(scanner.Bytes())
		if len(headerLine) == 0 {
			continue
		}
		header, err := decodeJSONObject(headerLine)
		if err != nil {
			reason := "malformed msearch header line: " + err.Error()
			h.logQueryError(defaultIndex, http.StatusBadRequest, reason)
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", reason)
			return
		}
		if !scanner.Scan() {
			if serr := scanner.Err(); serr != nil {
				reason := "failed to read msearch body: " + serr.Error()
				h.logQueryError(defaultIndex, http.StatusBadRequest, reason)
				h.writeESError(w, http.StatusBadRequest, "parsing_exception", reason)
				return
			}
			h.logQueryError(defaultIndex, http.StatusBadRequest, "missing search body line after msearch header")
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", "missing search body line after msearch header")
			return
		}
		bodyLine := bytes.TrimSpace(scanner.Bytes())

		targetIdx := defaultIndex
		if idxVal, ok := header["index"]; ok && idxVal != nil {
			switch v := idxVal.(type) {
			case string:
				if v != "" {
					targetIdx = v
				}
			case []any:
				if sl := toStringSlice(v); len(sl) > 0 {
					targetIdx = strings.Join(sl, ",")
				}
			}
		} else if idxsVal, ok := header["indices"]; ok && idxsVal != nil {
			if sl := toStringSlice(idxsVal); len(sl) > 0 {
				targetIdx = strings.Join(sl, ",")
			}
		}

		var req SearchRequest
		if len(bodyLine) > 0 {
			dec := json.NewDecoder(bytes.NewReader(bodyLine))
			dec.UseNumber()
			if err := dec.Decode(&req); err != nil {
				h.logQueryError(targetIdx, http.StatusBadRequest, err.Error())
				responses = append(responses, map[string]any{
					"error": map[string]any{
						"root_cause": []map[string]any{{"type": "parsing_exception", "reason": err.Error()}},
						"type":       "parsing_exception",
						"reason":     err.Error(),
					},
					"status": http.StatusBadRequest,
				})
				continue
			}
		}

		resp, serr := h.engine.Search(targetIdx, req)
		if serr != nil {
			st, et := classifyError(serr)
			h.logQueryError(targetIdx, st, serr.Error())
			responses = append(responses, map[string]any{
				"error": map[string]any{
					"root_cause": []map[string]any{{"type": et, "reason": serr.Error()}},
					"type":       et,
					"reason":     serr.Error(),
				},
				"status": st,
			})
			continue
		}
		resp["status"] = http.StatusOK
		responses = append(responses, resp)
	}

	if err := scanner.Err(); err != nil {
		st := http.StatusBadRequest
		if errors.Is(err, bufio.ErrTooLong) {
			st = http.StatusRequestEntityTooLarge
		}
		h.writeESError(w, st, "parsing_exception", "failed to read msearch request: "+err.Error())
		return
	}

	h.writeJSON(w, http.StatusOK, map[string]any{
		"took":      time.Since(start).Milliseconds(),
		"responses": responses,
	})
}

func (h *httpHandler) handleScrollNext(w http.ResponseWriter, r *http.Request) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	scrollID, _ := body["scroll_id"].(string)
	if scrollID == "" {
		scrollID = r.URL.Query().Get("scroll_id")
	}
	scrollParam, _ := body["scroll"].(string)
	if scrollParam == "" {
		scrollParam = r.URL.Query().Get("scroll")
	}
	var ttl time.Duration
	if scrollParam != "" {
		var derr error
		ttl, derr = parseESDuration(scrollParam)
		if derr != nil {
			h.writeEngineError(w, derr)
			return
		}
	}
	resp, err := h.engine.SearchScrollNext(scrollID, ttl)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, resp)
}

func (h *httpHandler) handleClearScroll(w http.ResponseWriter, r *http.Request, pathID string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	clearAll := false
	var ids []string
	if pathID != "" {
		if pathID == "_all" {
			clearAll = true
		} else {
			ids = append(ids, strings.Split(pathID, ",")...)
		}
	}
	if rawIDs, exists := body["scroll_id"]; exists && rawIDs != nil {
		switch v := rawIDs.(type) {
		case string:
			if v == "_all" {
				clearAll = true
			} else if v != "" {
				ids = append(ids, strings.Split(v, ",")...)
			}
		case []any:
			for _, s := range toStringSlice(v) {
				if s == "_all" {
					clearAll = true
				} else if s != "" {
					ids = append(ids, s)
				}
			}
		}
	}
	if !clearAll && len(ids) == 0 {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "missing [scroll_id] to clear")
		return
	}
	freed := h.engine.ClearScroll(ids, clearAll)
	h.writeJSON(w, http.StatusOK, map[string]any{
		"succeeded": true,
		"num_freed": freed,
	})
}

func (h *httpHandler) handleUpdateByQuery(w http.ResponseWriter, r *http.Request, pattern string) {
	start := time.Now()
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	if scriptVal, hasScript := body["script"]; hasScript && scriptVal != nil {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "scripts are not supported in _update_by_query; pass a [doc] object for partial merge updates")
		return
	}
	query, _ := body["query"].(map[string]any)
	if len(query) == 0 {
		if qParam := r.URL.Query().Get("q"); qParam != "" {
			query = map[string]any{"query_string": map[string]any{"query": qParam}}
		}
	}
	var partialDoc map[string]any
	if rawDoc, hasDoc := body["doc"]; hasDoc && rawDoc != nil {
		dm, ok := rawDoc.(map[string]any)
		if !ok {
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", "[doc] in _update_by_query must be an object")
			return
		}
		partialDoc = dm
	}
	maxDocs := 0
	if md, ok := toFloat64(body["max_docs"]); ok && md > 0 {
		maxDocs = int(md)
	} else if sz, ok := toFloat64(body["size"]); ok && sz > 0 {
		maxDocs = int(sz)
	}

	total, updated, err := h.engine.UpdateByQuery(pattern, query, partialDoc, maxDocs)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"took":              time.Since(start).Milliseconds(),
		"timed_out":         false,
		"total":             total,
		"updated":           updated,
		"deleted":           0,
		"batches":           1,
		"version_conflicts": 0,
		"noops":             0,
		"failures":          []any{},
	})
}

func (h *httpHandler) handleReindex(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	if scriptVal, hasScript := body["script"]; hasScript && scriptVal != nil {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "scripts are not supported in _reindex")
		return
	}
	source, ok := body["source"].(map[string]any)
	if !ok {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "reindex requires [source] object")
		return
	}
	dest, ok := body["dest"].(map[string]any)
	if !ok {
		h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "reindex requires [dest] object")
		return
	}

	var srcPattern string
	switch sv := source["index"].(type) {
	case string:
		srcPattern = sv
	case []any:
		srcPattern = strings.Join(toStringSlice(sv), ",")
	}
	srcQuery, _ := source["query"].(map[string]any)
	srcFilter := source["_source"]

	maxDocs := 0
	if md, ok := toFloat64(body["max_docs"]); ok && md > 0 {
		maxDocs = int(md)
	} else if sz, ok := toFloat64(body["size"]); ok && sz > 0 {
		maxDocs = int(sz)
	} else if ssz, ok := toFloat64(source["size"]); ok && ssz > 0 {
		maxDocs = int(ssz)
	}

	destIndex, _ := dest["index"].(string)
	opType, _ := dest["op_type"].(string)
	conflicts, _ := body["conflicts"].(string)

	res, err := h.engine.Reindex(srcPattern, srcQuery, srcFilter, destIndex, opType, maxDocs, conflicts)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	status := http.StatusOK
	if res.Aborted {
		status = http.StatusConflict
	}
	h.writeJSON(w, status, map[string]any{
		"took":              time.Since(start).Milliseconds(),
		"timed_out":         false,
		"total":             res.Total,
		"updated":           res.Updated,
		"created":           res.Created,
		"deleted":           0,
		"batches":           1,
		"version_conflicts": res.VersionConflicts,
		"noops":             0,
		"failures":          res.Failures,
	})
}

func (h *httpHandler) handleDeleteByQuery(w http.ResponseWriter, r *http.Request, pattern string) {
	start := time.Now()
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	query, _ := body["query"].(map[string]any)
	if len(query) == 0 {
		if qParam := r.URL.Query().Get("q"); qParam != "" {
			query = map[string]any{"query_string": map[string]any{"query": qParam}}
		}
	}

	total, deleted, err := h.engine.DeleteByQuery(pattern, query)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"took":              time.Since(start).Milliseconds(),
		"timed_out":         false,
		"total":             total,
		"deleted":           deleted,
		"batches":           1,
		"version_conflicts": 0,
		"noops":             0,
		"failures":          []any{},
	})
}
