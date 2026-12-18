package es

import (
	"net/http"
)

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
