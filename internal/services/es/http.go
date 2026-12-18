package es

import (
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
