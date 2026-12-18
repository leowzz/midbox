package es

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/leo/midbox/internal/core"
)

const (
	esVersionString = "8.14.0"
	esProductHeader = "Elasticsearch"
)

type httpHandler struct {
	engine  *Engine
	logger  *core.ServiceLogger
	onOp    func()
	onError func()
}

func newHTTPHandler(engine *Engine, onOp, onError func()) *httpHandler {
	return &httpHandler{
		engine:  engine,
		onOp:    onOp,
		onError: onError,
	}
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.onOp != nil {
		h.onOp()
	}
	w.Header().Set("X-Elastic-Product", esProductHeader)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")

	// Clean path segments while preserving URL-encoded doc IDs properly.
	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	trimmed := strings.Trim(rawPath, "/")
	if trimmed == "" {
		h.handleRoot(w, r)
		return
	}

	rawParts := strings.Split(trimmed, "/")
	parts := make([]string, len(rawParts))
	for i, p := range rawParts {
		if u, err := url.PathUnescape(p); err == nil {
			parts[i] = u
		} else {
			parts[i] = p
		}
	}

	// Global /_* endpoints
	if strings.HasPrefix(parts[0], "_") {
		h.routeGlobal(w, r, parts)
		return
	}

	// Index-scoped /{index}/... endpoints
	h.routeIndex(w, r, parts)
}

func (h *httpHandler) routeGlobal(w http.ResponseWriter, r *http.Request, parts []string) {
	switch parts[0] {
	case "_cluster":
		if len(parts) >= 2 && parts[1] == "health" {
			target := ""
			if len(parts) >= 3 {
				target = parts[2]
			}
			h.handleClusterHealth(w, r, target)
			return
		}
	case "_security":
		// MidBox dev mode enforces no authentication: accept any Authorization header
		// (Basic/ApiKey/Bearer) and return a synthetic superuser identity for _authenticate checks.
		if len(parts) >= 2 && parts[1] == "_authenticate" && r.Method == http.MethodGet {
			h.writeJSON(w, http.StatusOK, map[string]any{
				"username":  "midbox",
				"roles":     []string{"superuser"},
				"full_name": "MidBox Dev User",
				"email":     "",
				"metadata":  map[string]any{},
				"enabled":   true,
			})
			return
		}
	case "_cat":
		if len(parts) >= 2 {
			switch parts[1] {
			case "indices":
				target := ""
				if len(parts) >= 3 {
					target = parts[2]
				}
				h.handleCatIndices(w, r, target)
				return
			case "health":
				h.handleCatHealth(w, r)
				return
			}
		}
	case "_aliases", "_alias":
		switch r.Method {
		case http.MethodGet:
			h.handleGetAliases(w, "")
			return
		case http.MethodPost:
			h.handlePostAliases(w, r)
			return
		}
	case "_mapping", "_mappings":
		if r.Method == http.MethodGet {
			h.handleGetMapping(w, "")
			return
		}
	case "_settings":
		switch r.Method {
		case http.MethodGet:
			h.handleGetSettings(w, "")
			return
		case http.MethodPut:
			h.handlePutSettings(w, r, "")
			return
		}
	case "_refresh":
		h.handleRefresh(w, "")
		return
	case "_count":
		h.handleCount(w, r, "")
		return
	case "_search":
		if len(parts) >= 2 && parts[1] == "scroll" {
			switch r.Method {
			case http.MethodPost, http.MethodGet:
				if len(parts) == 2 {
					h.handleScrollNext(w, r)
					return
				}
			case http.MethodDelete:
				scrollIDParam := ""
				if len(parts) >= 3 {
					scrollIDParam = strings.Join(parts[2:], "/")
				}
				h.handleClearScroll(w, r, scrollIDParam)
				return
			}
			h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		h.handleSearch(w, r, "")
		return
	case "_msearch":
		if r.Method == http.MethodPost || r.Method == http.MethodGet {
			h.handleMSearch(w, r, "")
			return
		}
	case "_reindex":
		if r.Method == http.MethodPost {
			h.handleReindex(w, r)
			return
		}
	case "_analyze":
		if r.Method == http.MethodGet || r.Method == http.MethodPost {
			h.handleAnalyze(w, r, "")
			return
		}
	case "_bulk":
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			h.handleBulk(w, r, "")
			return
		}
	case "_mget":
		if r.Method == http.MethodPost || r.Method == http.MethodGet {
			h.handleMGet(w, r, "")
			return
		}
	}
	h.writeESError(w, http.StatusNotFound, "no_handler_found", fmt.Sprintf("no handler found for uri [%s] and method [%s]", r.URL.Path, r.Method))
}

func (h *httpHandler) routeIndex(w http.ResponseWriter, r *http.Request, parts []string) {
	index := parts[0]

	if len(parts) == 1 {
		switch r.Method {
		case http.MethodPut:
			h.handleCreateIndex(w, r, index)
		case http.MethodDelete:
			h.handleDeleteIndex(w, index)
		case http.MethodHead:
			h.handleHeadIndex(w, index)
		case http.MethodGet:
			h.handleGetIndex(w, index)
		default:
			h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", fmt.Sprintf("method [%s] not allowed on /%s", r.Method, index))
		}
		return
	}

	action := parts[1]
	switch action {
	case "_mapping", "_mappings":
		switch r.Method {
		case http.MethodGet:
			h.handleGetMapping(w, index)
		case http.MethodPut, http.MethodPost:
			h.handlePutMapping(w, r, index)
		default:
			h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		}
	case "_settings":
		switch r.Method {
		case http.MethodGet:
			h.handleGetSettings(w, index)
			return
		case http.MethodPut:
			h.handlePutSettings(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_alias", "_aliases":
		if r.Method == http.MethodGet {
			h.handleGetAliases(w, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_refresh":
		h.handleRefresh(w, index)
	case "_count":
		h.handleCount(w, r, index)
	case "_search":
		h.handleSearch(w, r, index)
	case "_msearch":
		if r.Method == http.MethodPost || r.Method == http.MethodGet {
			h.handleMSearch(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_analyze":
		if r.Method == http.MethodGet || r.Method == http.MethodPost {
			h.handleAnalyze(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_update_by_query":
		if r.Method == http.MethodPost {
			h.handleUpdateByQuery(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_delete_by_query":
		if r.Method == http.MethodPost {
			h.handleDeleteByQuery(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_bulk":
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			h.handleBulk(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_mget":
		if r.Method == http.MethodPost || r.Method == http.MethodGet {
			h.handleMGet(w, r, index)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_doc":
		if len(parts) == 2 {
			if r.Method == http.MethodPost {
				h.handleIndexDoc(w, r, index, "", false)
				return
			}
			h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required for auto-generated document ID")
			return
		}
		docID := strings.Join(parts[2:], "/")
		switch r.Method {
		case http.MethodPut, http.MethodPost:
			createOnly := r.URL.Query().Get("op_type") == "create"
			h.handleIndexDoc(w, r, index, docID, createOnly)
		case http.MethodGet:
			h.handleGetDoc(w, index, docID, false)
		case http.MethodHead:
			h.handleHeadDoc(w, index, docID)
		case http.MethodDelete:
			h.handleDeleteDoc(w, index, docID)
		default:
			h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		}
	case "_create":
		if len(parts) < 3 {
			h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "document ID required for _create")
			return
		}
		docID := strings.Join(parts[2:], "/")
		if r.Method == http.MethodPut || r.Method == http.MethodPost {
			h.handleIndexDoc(w, r, index, docID, true)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_source":
		if len(parts) < 3 {
			h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "document ID required for _source")
			return
		}
		docID := strings.Join(parts[2:], "/")
		if r.Method == http.MethodGet {
			h.handleGetDoc(w, index, docID, true)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	case "_update":
		if len(parts) < 3 {
			h.writeESError(w, http.StatusBadRequest, "illegal_argument_exception", "document ID required for _update")
			return
		}
		docID := strings.Join(parts[2:], "/")
		if r.Method == http.MethodPost {
			h.handleUpdateDoc(w, r, index, docID)
			return
		}
		h.writeESError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	default:
		h.writeESError(w, http.StatusNotFound, "no_handler_found", fmt.Sprintf("no handler found for uri [%s] and method [%s]", r.URL.Path, r.Method))
	}
}

func (h *httpHandler) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"name":         h.engine.clusterName + "-node-1",
		"cluster_name": h.engine.clusterName,
		"cluster_uuid": h.engine.clusterUUID,
		"version": map[string]any{
			"number":                              esVersionString,
			"build_flavor":                        "default",
			"build_type":                          "midbox-embedded",
			"build_hash":                          "midbox000",
			"build_date":                          "2026-01-01T00:00:00.000Z",
			"build_snapshot":                      false,
			"lucene_version":                      "9.10.0",
			"minimum_wire_compatibility_version":  "7.17.0",
			"minimum_index_compatibility_version": "7.0.0",
		},
		"tagline": "You Know, for Search",
	})
}

func (h *httpHandler) handleClusterHealth(w http.ResponseWriter, r *http.Request, target string) {
	idxCount := h.engine.IndexCount()
	if target != "" {
		indices, err := h.engine.ResolveIndices(target, false)
		if err != nil {
			h.writeEngineError(w, err)
			return
		}
		idxCount = len(indices)
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"cluster_name":                     h.engine.clusterName,
		"status":                           "green",
		"timed_out":                        false,
		"number_of_nodes":                  1,
		"number_of_data_nodes":             1,
		"active_primary_shards":            idxCount,
		"active_shards":                    idxCount,
		"relocating_shards":                0,
		"initializing_shards":              0,
		"unassigned_shards":                0,
		"delayed_unassigned_shards":        0,
		"number_of_pending_tasks":          0,
		"number_of_in_flight_fetch":        0,
		"task_max_waiting_in_queue_millis": 0,
		"active_shards_percent_as_number":  100.0,
	})
}

func (h *httpHandler) handleCatIndices(w http.ResponseWriter, r *http.Request, target string) {
	list := h.engine.ListIndices(target)
	if isJSONFormat(r) {
		rows := make([]map[string]any, 0, len(list))
		for _, item := range list {
			sz := formatCatBytes(item.SizeBytes)
			rows = append(rows, map[string]any{
				"health":         item.Health,
				"status":         item.Status,
				"index":          item.Name,
				"uuid":           item.UUID,
				"pri":            "1",
				"rep":            "0",
				"docs.count":     strconv.FormatInt(item.DocsCount, 10),
				"docs.deleted":   "0",
				"store.size":     sz,
				"pri.store.size": sz,
			})
		}
		h.writeJSON(w, http.StatusOK, rows)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	var sb strings.Builder
	if _, verbose := r.URL.Query()["v"]; verbose {
		sb.WriteString("health status index uuid pri rep docs.count docs.deleted store.size pri.store.size\n")
	}
	for _, item := range list {
		sz := formatCatBytes(item.SizeBytes)
		sb.WriteString(fmt.Sprintf("%s %s %s %s 1 0 %d 0 %s %s\n",
			item.Health, item.Status, item.Name, item.UUID, item.DocsCount, sz, sz))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, sb.String())
}

func (h *httpHandler) handleCatHealth(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	idxCount := h.engine.IndexCount()
	if isJSONFormat(r) {
		h.writeJSON(w, http.StatusOK, []map[string]any{
			{
				"epoch":                 strconv.FormatInt(now.Unix(), 10),
				"timestamp":             now.Format("15:04:05"),
				"cluster":               h.engine.clusterName,
				"status":                "green",
				"node.total":            "1",
				"node.data":             "1",
				"shards":                strconv.Itoa(idxCount),
				"pri":                   strconv.Itoa(idxCount),
				"relo":                  "0",
				"init":                  "0",
				"unassign":              "0",
				"pending_tasks":         "0",
				"max_task_wait_time":    "-",
				"active_shards_percent": "100.0%",
			},
		})
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	var sb strings.Builder
	if _, verbose := r.URL.Query()["v"]; verbose {
		sb.WriteString("epoch timestamp cluster status node.total node.data shards pri relo init unassign pending_tasks max_task_wait_time active_shards_percent\n")
	}
	sb.WriteString(fmt.Sprintf("%d %s %s green 1 1 %d %d 0 0 0 0 - 100.0%%\n",
		now.Unix(), now.Format("15:04:05"), h.engine.clusterName, idxCount, idxCount))
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, sb.String())
}

func (h *httpHandler) handleCreateIndex(w http.ResponseWriter, r *http.Request, name string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "mapper_parsing_exception", err.Error())
		return
	}
	settings, _ := body["settings"].(map[string]any)
	mappings, _ := body["mappings"].(map[string]any)
	aliases, _ := body["aliases"].(map[string]any)

	idx, err := h.engine.CreateIndex(name, settings, mappings, aliases)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"acknowledged":        true,
		"shards_acknowledged": true,
		"index":               idx.name,
	})
}

func (h *httpHandler) handleDeleteIndex(w http.ResponseWriter, pattern string) {
	if _, err := h.engine.DeleteIndex(pattern); err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"acknowledged": true,
	})
}

func (h *httpHandler) handleHeadIndex(w http.ResponseWriter, name string) {
	if h.engine.IndexExists(name) {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

func (h *httpHandler) handleGetIndex(w http.ResponseWriter, pattern string) {
	indices, err := h.engine.ResolveIndices(pattern, false)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	out := make(map[string]any, len(indices))
	for _, idx := range indices {
		aliasMap := make(map[string]any)
		for _, a := range h.engine.IndexAliases(idx.name) {
			aliasMap[a] = map[string]any{}
		}
		out[idx.name] = map[string]any{
			"aliases":  aliasMap,
			"mappings": idx.GetMapping(),
			"settings": idx.GetSettings(),
		}
	}
	h.writeJSON(w, http.StatusOK, out)
}

func (h *httpHandler) handleGetMapping(w http.ResponseWriter, pattern string) {
	indices, err := h.engine.ResolveIndices(pattern, pattern == "")
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	out := make(map[string]any, len(indices))
	for _, idx := range indices {
		out[idx.name] = map[string]any{
			"mappings": idx.GetMapping(),
		}
	}
	h.writeJSON(w, http.StatusOK, out)
}

func (h *httpHandler) handlePutMapping(w http.ResponseWriter, r *http.Request, pattern string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "mapper_parsing_exception", err.Error())
		return
	}
	if err := h.engine.PutMapping(pattern, body); err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"acknowledged": true,
	})
}

func (h *httpHandler) handleGetSettings(w http.ResponseWriter, pattern string) {
	indices, err := h.engine.ResolveIndices(pattern, pattern == "")
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	out := make(map[string]any, len(indices))
	for _, idx := range indices {
		out[idx.name] = map[string]any{
			"settings": idx.GetSettings(),
		}
	}
	h.writeJSON(w, http.StatusOK, out)
}

func (h *httpHandler) handlePutSettings(w http.ResponseWriter, r *http.Request, pattern string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	if err := h.engine.PutSettings(pattern, body); err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"acknowledged": true,
	})
}

func (h *httpHandler) handleGetAliases(w http.ResponseWriter, pattern string) {
	res, err := h.engine.GetAliases(pattern)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, res)
}

func (h *httpHandler) handlePostAliases(w http.ResponseWriter, r *http.Request) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	rawActions, ok := body["actions"].([]any)
	if !ok {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", "missing [actions] array")
		return
	}
	actions := make([]map[string]any, 0, len(rawActions))
	for _, ra := range rawActions {
		if m, ok2 := ra.(map[string]any); ok2 {
			actions = append(actions, m)
		}
	}
	if err := h.engine.UpdateAliases(actions); err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"acknowledged": true,
	})
}

func (h *httpHandler) handleRefresh(w http.ResponseWriter, pattern string) {
	indices, err := h.engine.ResolveIndices(pattern, pattern == "")
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	n := max(1, len(indices))
	h.writeJSON(w, http.StatusOK, map[string]any{
		"_shards": map[string]any{
			"total":      n,
			"successful": n,
			"failed":     0,
		},
	})
}

func (h *httpHandler) handleCount(w http.ResponseWriter, r *http.Request, pattern string) {
	var query map[string]any
	if qParam := r.URL.Query().Get("q"); qParam != "" {
		query = map[string]any{"query_string": map[string]any{"query": qParam}}
	} else {
		body, err := readOptionalJSONBody(r)
		if err != nil {
			h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
			return
		}
		if q, ok := body["query"].(map[string]any); ok {
			query = q
		}
	}

	cnt, shards, err := h.engine.Count(pattern, query)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"count": cnt,
		"_shards": map[string]any{
			"total":      shards,
			"successful": shards,
			"skipped":    0,
			"failed":     0,
		},
	})
}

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

func (h *httpHandler) handleAnalyze(w http.ResponseWriter, r *http.Request, pattern string) {
	body, err := readOptionalJSONBody(r)
	if err != nil {
		h.writeESError(w, http.StatusBadRequest, "parsing_exception", err.Error())
		return
	}
	var texts []string
	if rawText, exists := body["text"]; exists && rawText != nil {
		switch tv := rawText.(type) {
		case string:
			texts = []string{tv}
		case []any:
			texts = toStringSlice(tv)
		default:
			texts = []string{scalarToString(tv)}
		}
	} else if qText := r.URL.Query().Get("text"); qText != "" {
		texts = []string{qText}
	}

	analyzerName, _ := body["analyzer"].(string)
	if analyzerName == "" {
		analyzerName = r.URL.Query().Get("analyzer")
	}

	tokens, err := h.engine.Analyze(pattern, texts, analyzerName)
	if err != nil {
		h.writeEngineError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]any{
		"tokens": tokens,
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

func readOptionalJSONBody(r *http.Request) (map[string]any, error) {
	if r.Body == nil {
		return map[string]any{}, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
	if err != nil {
		return nil, err
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return map[string]any{}, nil
	}
	return decodeJSONObject(raw)
}

func isJSONFormat(r *http.Request) bool {
	if strings.EqualFold(r.URL.Query().Get("format"), "json") {
		return true
	}
	accept := strings.ToLower(r.Header.Get("Accept"))
	return strings.Contains(accept, "application/json") ||
		strings.Contains(accept, "application/vnd.elasticsearch+json")
}

func formatCatBytes(b int64) string {
	switch {
	case b >= 1024*1024*1024:
		return fmt.Sprintf("%.1fgb", float64(b)/(1024*1024*1024))
	case b >= 1024*1024:
		return fmt.Sprintf("%.1fmb", float64(b)/(1024*1024))
	case b >= 1024:
		return fmt.Sprintf("%.1fkb", float64(b)/1024)
	default:
		return fmt.Sprintf("%db", b)
	}
}

func classifyError(err error) (int, string) {
	switch {
	case errors.Is(err, ErrIndexNotFound):
		return http.StatusNotFound, "index_not_found_exception"
	case errors.Is(err, ErrIndexExists):
		return http.StatusBadRequest, "resource_already_exists_exception"
	case errors.Is(err, ErrDocAlreadyExists):
		return http.StatusConflict, "version_conflict_engine_exception"
	case errors.Is(err, ErrDocNotFound):
		return http.StatusNotFound, "document_missing_exception"
	case errors.Is(err, ErrScrollNotFound):
		return http.StatusNotFound, "search_context_missing_exception"
	default:
		msg := err.Error()
		if strings.HasPrefix(msg, "invalid_index_name_exception") {
			return http.StatusBadRequest, "invalid_index_name_exception"
		}
		if strings.HasPrefix(msg, "parsing_exception") {
			return http.StatusBadRequest, "parsing_exception"
		}
		return http.StatusBadRequest, "illegal_argument_exception"
	}
}

func (h *httpHandler) logQueryError(index string, status int, reason string) {
	h.logger.WarnLimited("query.error", reason, map[string]any{
		"index":  index,
		"status": status,
		"err":    reason,
	})
}

func (h *httpHandler) writeEngineError(w http.ResponseWriter, err error) {
	status, errType := classifyError(err)
	h.writeESError(w, status, errType, err.Error())
}

func (h *httpHandler) writeESError(w http.ResponseWriter, status int, errType, reason string) {
	if h.onError != nil {
		h.onError()
	}
	h.writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"root_cause": []map[string]any{
				{
					"type":   errType,
					"reason": reason,
				},
			},
			"type":   errType,
			"reason": reason,
		},
		"status": status,
	})
}

func (h *httpHandler) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(payload)
}

// inProcessRecorder captures an HTTP response in memory for Inspector "request" proxy calls.
type inProcessRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newInProcessRecorder() *inProcessRecorder {
	return &inProcessRecorder{
		header: make(http.Header),
		status: http.StatusOK,
	}
}

func (r *inProcessRecorder) Header() http.Header         { return r.header }
func (r *inProcessRecorder) WriteHeader(code int)        { r.status = code }
func (r *inProcessRecorder) Write(b []byte) (int, error) { return r.body.Write(b) }
