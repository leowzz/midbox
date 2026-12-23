package nacos

import (
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/leo/midbox/internal/core"
)

type httpHandler struct {
	store           *Store
	logger          *core.ServiceLogger
	onOp            func()
	onErr           func()
	activeLongPolls atomic.Int64
}

func newHTTPHandler(store *Store, logger *core.ServiceLogger, onOp, onErr func()) *httpHandler {
	return &httpHandler{
		store:  store,
		logger: logger,
		onOp:   onOp,
		onErr:  onErr,
	}
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.onOp != nil {
		h.onOp()
	}

	// Support both standard /nacos/v1/... and context-less /v1/... paths.
	p := r.URL.Path
	if strings.HasPrefix(p, "/nacos/") {
		p = strings.TrimPrefix(p, "/nacos")
	} else if p == "/nacos" {
		p = "/"
	}

	if strings.HasPrefix(p, "/v3/") {
		if h.routeV3(w, r, p) {
			return
		}
	}

	switch p {
	case "/", "/v1/console/server/state":
		h.handleServerState(w, r)
	case "/v1/console/health/readiness", "/v1/console/health/liveness", "/v1/ns/health/check":
		writePlain(w, http.StatusOK, "OK")
	case "/v1/ns/operator/metrics":
		h.handleOperatorMetrics(w, r)

	// Auth (permissive zero-auth dev mode)
	case "/v1/auth/login", "/v1/auth/users/login", "/v3/auth/user/login":
		h.handleAuthLogin(w, r)

	// Namespaces v1 & v2
	case "/v1/console/namespaces":
		h.handleNamespacesV1(w, r)
	case "/v2/console/namespace/list":
		h.handleNamespaceListV2(w, r)
	case "/v2/console/namespace":
		h.handleNamespaceV2(w, r)

	// Config Service v1 & v2
	case "/v1/cs/configs":
		h.handleConfigsV1(w, r)
	case "/v1/cs/configs/listener":
		h.handleConfigListenerV1(w, r)
	case "/v1/cs/history":
		h.handleConfigHistoryV1(w, r)
	case "/v1/cs/history/previous":
		h.handleConfigHistoryPreviousV1(w, r)
	case "/v2/cs/config":
		h.handleConfigsV2(w, r)
	case "/v2/cs/history":
		h.handleConfigHistoryV2(w, r)
	case "/v2/cs/history/list":
		h.handleConfigHistoryListV2(w, r)

	// Naming Service v1 & v2
	case "/v1/ns/instance":
		h.handleInstanceV1(w, r)
	case "/v1/ns/instance/list":
		h.handleInstanceListV1(w, r)
	case "/v1/ns/instance/beat":
		h.handleInstanceBeatV1(w, r)
	case "/v1/ns/service":
		h.handleServiceV1(w, r)
	case "/v1/ns/service/list":
		h.handleServiceListV1(w, r)
	case "/v1/ns/catalog/services":
		h.handleCatalogServicesV1(w, r)
	case "/v1/ns/catalog/instances":
		h.handleCatalogInstancesV1(w, r)
	case "/v1/ns/health/instance":
		h.handleHealthInstanceV1(w, r)
	case "/v2/ns/instance":
		h.handleInstanceV2(w, r)
	case "/v2/ns/instance/list":
		h.handleInstanceListV2(w, r)
	case "/v2/ns/service":
		h.handleServiceV2(w, r)
	case "/v2/ns/service/list":
		h.handleServiceListV2(w, r)
	case "/v2/ns/health/instance":
		h.handleHealthInstanceV2(w, r)

	default:
		if h.onErr != nil {
			h.onErr()
		}
		writeJSON(w, http.StatusNotFound, map[string]any{
			"status":  http.StatusNotFound,
			"error":   "Not Found",
			"message": "unsupported Nacos endpoint: " + r.URL.Path,
			"path":    r.URL.Path,
		})
	}
}

func (h *httpHandler) handleServerState(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"standalone_mode":    "standalone",
		"function_mode":      nil,
		"login_page_enabled": "false",
		"version":            "3.0.0-midbox",
		"auth_enabled":       "false",
		"startup_mode":       "standalone",
	})
}

func (h *httpHandler) handleOperatorMetrics(w http.ResponseWriter, _ *http.Request) {
	_, cfgCount, svcCount, instCount, healthyCount, _ := h.store.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                   "UP",
		"serviceCount":             svcCount,
		"instanceCount":            instCount,
		"healthyInstanceCount":     healthyCount,
		"configCount":              cfgCount,
		"responsibleServiceCount":  svcCount,
		"responsibleInstanceCount": instCount,
		"load":                     0.1,
		"cpu":                      0.05,
		"mem":                      0.1,
	})
}

func (h *httpHandler) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	user := paramFirst(r, "username", "user")
	if user == "" {
		user = "nacos"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"accessToken": "midbox-dev-nacos-token",
		"tokenTtl":    18000,
		"globalAdmin": true,
		"username":    user,
	})
}

// --- Namespaces v1 & v2 ---

func (h *httpHandler) handleNamespacesV1(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodGet:
		list, cfgCounts, _ := h.store.ListNamespaces()
		items := make([]map[string]any, 0, len(list))
		for _, ns := range list {
			items = append(items, map[string]any{
				"namespace":         ns.ID,
				"namespaceShowName": ns.ShowName,
				"namespaceDesc":     ns.Desc,
				"quota":             ns.Quota,
				"configCount":       cfgCounts[ns.ID],
				"type":              ns.Type,
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"code":    200,
			"message": nil,
			"data":    items,
		})
	case http.MethodPost:
		id := paramFirst(r, "customNamespaceId", "namespaceId")
		name := paramFirst(r, "namespaceName", "namespaceShowName")
		desc := paramFirst(r, "namespaceDesc")
		if _, err := h.store.CreateNamespace(id, name, desc); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "true")
	case http.MethodPut:
		id := paramFirst(r, "namespace", "namespaceId")
		name := paramFirst(r, "namespaceShowName", "namespaceName")
		desc := paramFirst(r, "namespaceDesc")
		if _, err := h.store.UpdateNamespace(id, name, desc); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "true")
	case http.MethodDelete:
		id := paramFirst(r, "namespaceId", "namespace")
		if err := h.store.DeleteNamespace(id); err != nil {
			h.recordErr()
			writePlain(w, http.StatusBadRequest, err.Error())
			return
		}
		writePlain(w, http.StatusOK, "true")
	default:
		writePlain(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *httpHandler) handleNamespaceListV2(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "method not allowed")
		return
	}
	list, cfgCounts, _ := h.store.ListNamespaces()
	items := make([]map[string]any, 0, len(list))
	for _, ns := range list {
		items = append(items, map[string]any{
			"namespace":         ns.ID,
			"namespaceShowName": ns.ShowName,
			"namespaceDesc":     ns.Desc,
			"quota":             ns.Quota,
			"configCount":       cfgCounts[ns.ID],
			"type":              ns.Type,
		})
	}
	writeV2OK(w, items)
}

func (h *httpHandler) handleNamespaceV2(w http.ResponseWriter, r *http.Request) {
	_ = parseRequestForm(r)
	switch r.Method {
	case http.MethodGet:
		id := normalizeConfigTenant(paramFirst(r, "namespaceId", "namespace"))
		list, cfgCounts, _ := h.store.ListNamespaces()
		for _, ns := range list {
			if ns.ID == id {
				writeV2OK(w, map[string]any{
					"namespace":         ns.ID,
					"namespaceShowName": ns.ShowName,
					"namespaceDesc":     ns.Desc,
					"quota":             ns.Quota,
					"configCount":       cfgCounts[ns.ID],
					"type":              ns.Type,
				})
				return
			}
		}
		writeV2Error(w, http.StatusNotFound, 20004, "namespace not found")
	case http.MethodPost:
		id := paramFirst(r, "namespaceId", "customNamespaceId")
		name := paramFirst(r, "namespaceName", "namespaceShowName")
		desc := paramFirst(r, "namespaceDesc")
		if _, err := h.store.CreateNamespace(id, name, desc); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, true)
	case http.MethodPut:
		id := paramFirst(r, "namespaceId", "namespace")
		name := paramFirst(r, "namespaceName", "namespaceShowName")
		desc := paramFirst(r, "namespaceDesc")
		if _, err := h.store.UpdateNamespace(id, name, desc); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, true)
	case http.MethodDelete:
		id := paramFirst(r, "namespaceId", "namespace")
		if err := h.store.DeleteNamespace(id); err != nil {
			h.recordErr()
			writeV2Error(w, http.StatusBadRequest, 20001, err.Error())
			return
		}
		writeV2OK(w, true)
	default:
		writeV2Error(w, http.StatusMethodNotAllowed, 20001, "method not allowed")
	}
}

// --- Shared HTTP helpers ---

func (h *httpHandler) recordErr() {
	if h.onErr != nil {
		h.onErr()
	}
}

func parseRequestForm(r *http.Request) error {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if strings.HasPrefix(ct, "multipart/form-data") {
		return r.ParseMultipartForm(MaxConfigBodyBytes + 1024*1024)
	}
	return r.ParseForm()
}

func paramFirst(r *http.Request, keys ...string) string {
	for _, k := range keys {
		if vals, ok := r.Form[k]; ok && len(vals) > 0 {
			return vals[0]
		}
		if vals, ok := r.URL.Query()[k]; ok && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func paramPresent(r *http.Request, keys ...string) (string, bool) {
	for _, k := range keys {
		if vals, ok := r.Form[k]; ok && len(vals) > 0 {
			return vals[0], true
		}
		if vals, ok := r.URL.Query()[k]; ok && len(vals) > 0 {
			return vals[0], true
		}
	}
	return "", false
}

func paramInt(r *http.Request, def int, keys ...string) int {
	raw := strings.TrimSpace(paramFirst(r, keys...))
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return n
}

func paramFloat(r *http.Request, def float64, keys ...string) (float64, bool) {
	raw, ok := paramPresent(r, keys...)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, false
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return def, false
	}
	return f, true
}

func paramBool(r *http.Request, def bool, keys ...string) (bool, bool) {
	raw, ok := paramPresent(r, keys...)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, false
	}
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return def, false
	}
	return b, true
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

func writePlain(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeV2OK(w http.ResponseWriter, data any) {
	writeJSON(w, http.StatusOK, map[string]any{
		"code":    0,
		"message": "success",
		"data":    data,
	})
}

func writeV2Error(w http.ResponseWriter, httpStatus, code int, msg string) {
	writeJSON(w, httpStatus, map[string]any{
		"code":    code,
		"message": msg,
		"data":    nil,
	})
}
